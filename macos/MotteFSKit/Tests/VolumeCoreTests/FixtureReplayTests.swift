import FSKitWire
import Foundation
import Testing

@testable import VolumeCore

/// What a core call gave back, in a form that the fixture answer can be compared with.
private enum Observed: Equatable {
    case hello(boot: String, maxFrame: Int)
    case item(ItemAttributes)
    case attributes(ItemAttributes)
    case changed(ItemAttributes, Set<AttributeName>)
    case page(DirectoryPage)
    case data(Data)
    case count(Int)
    case names([Data])
    case none
}

private let wireErrors: [String: VolumeError] = [
    "ENOENT": .noEntry, "EEXIST": .exists, "ENOTDIR": .notDirectory, "EISDIR": .isDirectory,
    "ENOTEMPTY": .notEmpty, "EINVAL": .invalid, "EACCES": .accessDenied, "EPERM": .notPermitted,
    "EROFS": .readOnly, "EFBIG": .fileTooLarge, "ENOSPC": .noSpace, "ENAMETOOLONG": .nameTooLong,
    "ENOTSUP": .notSupported, "ENODATA": .noAttribute, "EIO": .io, "EBUSY": .busy, "ESTALE": .stale,
    "EBADCOOKIE": .badCookie,
]

private func time(_ json: JSONValue?) -> Timestamp? {
    guard case .array(let pair) = json, pair.count == 2, let s = pair[0].integer, let n = pair[1].integer else {
        return nil
    }
    return Timestamp(seconds: s, nanoseconds: n)
}

private func unsigned(_ json: JSONValue?) -> UInt64? { json?.integer.map(UInt64.init) }
private func unsigned32(_ json: JSONValue?) -> UInt32? { json?.integer.map(UInt32.init) }

private func attributes(_ json: JSONValue?) -> ItemAttributes {
    var a = ItemAttributes()
    guard let json else { return a }
    a.fileID = unsigned(json["ino"])
    a.kind = switch json["type"]?.string {
    case "file": .file
    case "dir": .directory
    case "symlink": .symlink
    case "socket": .socket
    default: nil
    }
    a.mode = unsigned32(json["mode"])
    a.linkCount = unsigned32(json["nlink"])
    a.uid = unsigned32(json["uid"])
    a.gid = unsigned32(json["gid"])
    a.size = unsigned(json["size"])
    a.allocatedSize = unsigned(json["alloc"])
    a.accessTime = time(json["atime"])
    a.modifyTime = time(json["mtime"])
    a.changeTime = time(json["ctime"])
    a.birthTime = time(json["btime"])
    a.flags = unsigned32(json["flags"])
    a.parentID = unsigned(json["parent"])
    return a
}

private func bytes(_ json: JSONValue?) -> Data {
    json?.string.flatMap { Data(base64Encoded: $0) } ?? Data()
}

private func expected(_ step: FixtureStep, op: Op) -> Observed {
    let answer = step.concreteAnswer
    switch op {
    case .hello:
        return .hello(boot: answer["boot"]?.string ?? "", maxFrame: Int(answer["max_frame"]?.integer ?? 0))
    case .activate, .lookup, .create, .symlink:
        return .item(attributes(answer["attr"]))
    case .getattr:
        return .attributes(attributes(answer["attr"]))
    case .setattr:
        guard case .array(let consumed) = answer["consumed"] else { return .none }
        return .changed(
            attributes(answer["attr"]), Set(consumed.compactMap { $0.string.flatMap(AttributeName.init(rawValue:)) }))
    case .readdir:
        guard case .array(let entries) = answer["entries"] else { return .none }
        return .page(DirectoryPage(
            verifier: unsigned(answer["verifier"]) ?? 0,
            entries: entries.map { entry in
                let a = attributes(entry["attr"])
                return DirectoryEntry(
                    name: bytes(entry["name"]), kind: attributes(entry).kind ?? .file,
                    fileID: unsigned(entry["ino"]) ?? 0, cookie: unsigned(entry["cookie"]) ?? 0,
                    attributes: entry["attr"] == nil ? nil : a)
            },
            isLast: answer["eof"] == .bool(true)))
    case .readlink:
        return .data(bytes(answer["target"]))
    case .read, .xattrGet:
        return .data(step.answerBodyBytes)
    case .write:
        return .count(Int(answer["n"]?.integer ?? -1))
    case .xattrList:
        guard case .array(let names) = answer["names"] else { return .none }
        return .names(names.map { bytes($0) })
    case .rename, .remove, .xattrSet, .open, .close, .sync, .forget, .mounted, .unmounted, .deactivate:
        return .none
    }
}

private func kind(_ entry: JSONValue) -> ItemKind? {
    attributes(.object(["type": entry["type"] ?? .null])).kind
}

/// The core calls of one step, made with the items known at that point.
private struct Driver: Sendable {
    let core: VolumeCore
    let items: [UInt64: ItemID]
    let body: Data

    private func item(_ handle: UInt64) -> ItemID {
        items[handle] ?? ItemID(rawValue: .max)
    }

    func call(_ r: Request) async throws(VolumeError) -> (Observed, Item?) {
        let wanted = Set(r.want.compactMap(AttributeName.init(rawValue:)))
        switch r.op {
        case .hello:
            throw .invalid
        case .activate:
            let found = try await core.activate()
            return (.item(found.attributes), found)
        case .lookup:
            let found = try await core.lookup(name: r.name, in: item(r.dir))
            return (.item(found.attributes), found)
        case .create:
            let kind: CreateKind = r.type == "dir" ? .directory : r.type == "socket" ? .socket : .file
            let found = try await core.create(name: r.name, kind: kind, mode: r.mode, in: item(r.dir))
            return (.item(found.attributes), found)
        case .symlink:
            let found = try await core.createSymbolicLink(name: r.name, target: r.target, in: item(r.dir))
            return (.item(found.attributes), found)
        case .getattr:
            return (.attributes(try await core.attributes(of: item(r.node), wanted: wanted)), nil)
        case .setattr:
            var change = AttributeChange()
            change.mode = r.mode
            change.size = r.size
            change.accessTime = r.atime.map { Timestamp(seconds: $0.seconds, nanoseconds: $0.nanoseconds) }
            change.modifyTime = r.mtime.map { Timestamp(seconds: $0.seconds, nanoseconds: $0.nanoseconds) }
            change.uid = r.uid
            change.gid = r.gid
            change.flags = r.flags
            let result = try await core.setAttributes(change, on: item(r.node))
            return (.changed(result.attributes, result.consumed), nil)
        case .readdir:
            let page = try await core.readDirectory(
                item(r.node), cookie: r.cookie, verifier: r.verifier, budget: r.budget, wanted: wanted)
            return (.page(page), nil)
        case .readlink:
            return (.data(try await core.readSymbolicLink(item(r.node))), nil)
        case .rename:
            try await core.rename(name: r.name, in: item(r.dir), to: r.toName, in: item(r.toDir))
        case .remove:
            try await core.remove(name: r.name, kind: r.type == "dir" ? .directory : .file, from: item(r.dir))
        case .open:
            try await core.open(item(r.node), flags: r.flags ?? 0)
        case .close:
            try await core.close(item(r.node))
        case .read:
            return (.data(try await core.read(from: item(r.node), offset: r.offset, length: r.length)), nil)
        case .write:
            return (.count(try await core.write(body, to: item(r.node), offset: r.offset)), nil)
        case .xattrGet:
            return (.data(try await core.extendedAttribute(named: r.name, of: item(r.node))), nil)
        case .xattrSet:
            if r.delete {
                try await core.removeExtendedAttribute(named: r.name, from: item(r.node))
            } else {
                try await core.setExtendedAttribute(named: r.name, to: body, on: item(r.node), requiring: .none)
            }
        case .xattrList:
            return (.names(try await core.extendedAttributeNames(of: item(r.node))), nil)
        case .sync:
            try await core.sync()
        case .forget:
            await core.reclaim(item(r.node))
        case .mounted:
            try await core.mounted()
        case .unmounted:
            try await core.unmounted()
        case .deactivate:
            try await core.deactivate()
        }
        return (.none, nil)
    }
}

/// Plays one fixture group against the core. The core sends the requests and the test answers them like the
/// daemon of the fixture does.
private final class Replay {
    let daemon: FakeDaemon
    let clientTransport: any Transport
    var core: VolumeCore?
    var root: ItemID?
    var items: [UInt64: ItemID] = [:]
    /// The handles of files that the core already held. The core forgets them on its own.
    var duplicates: Set<UInt64> = []
    private var files: [String: Int64] = [:]
    var driven = 0
    var codecOnly: [String] = []

    init() {
        let (client, server) = MemoryTransport.pair()
        clientTransport = client
        daemon = FakeDaemon(server)
    }

    /// A lookup of one name in one directory finds one file, and every other op that makes a node makes a new one.
    private func file(of request: Request) -> Int64 {
        let key = request.op == .lookup ? "\(request.dir)/\(request.name.base64EncodedString())" : "\(files.count)"
        if let known = files[key] { return known }
        let made = Int64(100 + files.count)
        files[key] = made
        return made
    }

    func run(_ step: FixtureStep) async throws {
        var step = step
        guard let wanted = step.request else { return }
        guard let request = try? JSONDecoder().decode(Request.self, from: wanted.data()) else {
            codecOnly.append(step.name)
            return
        }
        if request.op == .hello {
            guard core == nil, request.proto == 1, ["v1", "v2", "v3"].contains(request.api) else {
                codecOnly.append(step.name)
                return
            }
            driven += 1
            try await connect(request, step: step, wanted: wanted)
            return
        }
        if core == nil
            || (request.op == .create && !["file", "dir", "socket"].contains(request.type))
            || (request.op == .remove && !["file", "dir"].contains(request.type))
        {
            codecOnly.append(step.name)
            return
        }
        driven += 1
        step.ino = file(of: request)
        try await exchange(request, step: step, wanted: wanted)
    }

    private func connect(_ request: Request, step: FixtureStep, wanted: JSONValue) async throws {
        let transport = clientTransport
        let pending = start {
            try await VolumeCore.connect(
                transport: transport, clock: ManualClock(),
                configuration: .init(os: request.os, api: APILevel(rawValue: request.api) ?? .v2))
        }
        try await answer(step, wanted: wanted)
        guard let answerFields = step.concreteAnswer["err"] == nil ? step.concreteAnswer : nil else {
            #expect(await pending.failure == wireErrors[step.concreteAnswer["err"]?.string ?? ""], "\(step.name)")
            return
        }
        let connected = try await pending.value
        core = connected
        root = await connected.root
        items[UInt64(answerFields["root"]?.integer ?? 0)] = root
        #expect(await connected.boot == answerFields["boot"]?.string, "\(step.name)")
        #expect(await connected.maxFrame == Int(answerFields["max_frame"]?.integer ?? 0), "\(step.name)")
    }

    private func exchange(_ request: Request, step: FixtureStep, wanted: JSONValue) async throws {
        guard let core else { return }
        if request.op == .forget, duplicates.remove(request.node) != nil {
            try await answer(step, wanted: wanted)
            return
        }
        let driver = Driver(core: core, items: items, body: step.requestBody)
        let call = start { try await driver.call(request) }
        if !refusedLocally(request, step: step) { try await answer(step, wanted: wanted) }
        let outcome = await call.task.value
        if request.op == .forget, items[request.node] != root { items[request.node] = nil }
        if let name = step.concreteAnswer["err"]?.string {
            if case .failure(let error) = outcome {
                #expect(error == wireErrors[name], "\(step.name): the error")
            } else {
                Issue.record("\(step.name): the call succeeded, and the daemon answered \(name)")
            }
            return
        }
        guard case .success(let (observed, found)) = outcome else {
            Issue.record("\(step.name): the call failed, and the daemon answered with success: \(outcome)")
            return
        }
        #expect(observed == expected(step, op: request.op), "\(step.name): the result")
        if let found, let node = unsigned(step.concreteAnswer["node"]) {
            if found.isNew { items[node] = found.id } else { duplicates.insert(node) }
        }
    }

    /// The core never sends a request for an item it does not hold, or a body over the limit, or a forget of
    /// the root.
    private func refusedLocally(_ request: Request, step: FixtureStep) -> Bool {
        let handles = [request.node, request.dir, request.toDir].filter { $0 != 0 }
        if request.op == .forget { return items[request.node] == nil || items[request.node] == root }
        return handles.contains { items[$0] == nil } || step.requestBody.count > WireLimits.maxBody
    }

    private func answer(_ step: FixtureStep, wanted: JSONValue) async throws {
        guard let received = await daemon.receive() else {
            Issue.record("\(step.name): the core sent nothing")
            return
        }
        let sent = try JSONValue(parsing: received.header)
        #expect(sent.removing("id") == wanted.removing("id"), "\(step.name): the request on the wire")
        #expect(received.body == step.requestBody, "\(step.name): the request body")
        let reply = step.concreteAnswer.setting("id", to: sent["id"] ?? .integer(0))
        try await daemon.reply(String(decoding: reply.data(), as: UTF8.self), body: step.answerBodyBytes)
    }
}

@Suite struct FixtureReplayTests {
    private static let groups = (try? Fixtures.all()) ?? []

    @Test func theFixtureGroupsAreFound() {
        #expect(Self.groups.count == 13)
    }

    @Test(arguments: Self.groups.map(\.group))
    fileprivate func theCoreSendsEveryRequestOfTheFixtureAndReadsEveryAnswer(group: String) async throws {
        let fixture = try #require(Self.groups.first { $0.group == group })
        let replay = Replay()
        for step in fixture.steps { try await replay.run(step) }
        #expect(replay.driven > 0)
        #expect(replay.codecOnly == Self.codecOnly[group] ?? [])
    }

    /// Steps that the core cannot be made to send, because the core has no way to write them. The codec
    /// tests cover them.
    private static let codecOnly: [String: [String]] = [
        "frame": ["an op that does not exist"],
        "hello": ["a request before hello", "an unknown proto", "an unknown api", "still no hello", "hello"],
        "create": ["create of a fifo"],
        "rename": ["remove of a type that does not exist"],
    ]
}
