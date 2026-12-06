import FSKitWire
import Foundation
import Synchronization

/// The volume operations over one daemon connection. Every method is one request.
public actor VolumeCore {
    public struct Configuration: Sendable {
        public var os: String
        public var api: APILevel
        public var deadline: Duration

        public init(os: String, api: APILevel, deadline: Duration = .seconds(60)) {
            self.os = os
            self.api = api
            self.deadline = deadline
        }
    }

    public let boot: String
    public let maxFrame: Int
    /// The root item, known from `hello`, before `activate`.
    public let root: ItemID

    private let connection: DaemonConnection
    private let table = Mutex(HandleTable())
    /// Xattr writes run one at a time, so no write lands between a precondition check and the set it guards.
    private var xattrWriteHeld = false
    private var xattrWriters: [CheckedContinuation<Void, Never>] = []

    private init(connection: DaemonConnection, hello: HelloReply) {
        self.connection = connection
        boot = hello.boot
        maxFrame = hello.maxFrame
        root = table.withLock { $0.insertRoot(hello.root) }
    }

    /// Sends `hello` and returns only when the daemon accepted the protocol. A volume that fails here is not
    /// loaded.
    public static func connect(
        transport: any Transport,
        clock: any Clock<Duration>,
        configuration: Configuration
    ) async throws(VolumeError) -> VolumeCore {
        let connection = DaemonConnection(transport: transport, clock: clock, deadline: configuration.deadline)
        await connection.start()
        do throws(VolumeError) {
            var request = Request(op: .hello)
            request.proto = WireLimits.protocolVersion
            request.os = configuration.os
            request.api = configuration.api.rawValue
            let (hello, _) = try await Self.exchange(connection, request, body: Data(), as: HelloReply.self)
            guard hello.proto == WireLimits.protocolVersion else { throw VolumeError.notSupported }
            await connection.markReady()
            return VolumeCore(connection: connection, hello: hello)
        } catch {
            await connection.close()
            throw error
        }
    }

    public func close() async {
        await connection.close()
    }

    // MARK: Volume lifecycle

    public func activate() async throws(VolumeError) -> Item {
        let (reply, _) = try await call(Request(op: .activate), as: NodeReply.self)
        return Item(id: table.withLock { $0.insertRoot(reply.node) }, attributes: ItemAttributes(reply.attr))
    }

    public func mounted() async throws(VolumeError) {
        _ = try await call(Request(op: .mounted), as: EmptyReply.self)
    }

    public func unmounted() async throws(VolumeError) {
        _ = try await call(Request(op: .unmounted), as: EmptyReply.self)
    }

    public func deactivate() async throws(VolumeError) {
        _ = try await call(Request(op: .deactivate), as: EmptyReply.self)
    }

    public func sync() async throws(VolumeError) {
        _ = try await call(Request(op: .sync), as: EmptyReply.self)
    }

    // MARK: Items

    public func lookup(name: Data, in directory: ItemID) async throws(VolumeError) -> Item {
        var request = Request(op: .lookup)
        request.dir = try await handle(of: directory)
        request.name = name
        let (reply, _) = try await call(request, as: NodeReply.self)
        return adopt(reply)
    }

    public func attributes(of item: ItemID, wanted: Set<AttributeName>) async throws(VolumeError) -> ItemAttributes {
        var request = Request(op: .getattr)
        request.node = try await handle(of: item)
        request.want = Self.names(wanted)
        let (reply, _) = try await call(request, as: AttrReply.self)
        return ItemAttributes(reply.attr)
    }

    public func setAttributes(
        _ change: AttributeChange,
        on item: ItemID
    ) async throws(VolumeError) -> AttributeChangeResult {
        var request = Request(op: .setattr)
        request.node = try await handle(of: item)
        request.mode = change.mode
        request.size = change.size
        request.atime = change.accessTime?.wire
        request.mtime = change.modifyTime?.wire
        request.uid = change.uid
        request.gid = change.gid
        request.flags = change.flags
        let (reply, _) = try await call(request, as: SetAttrReply.self)
        return AttributeChangeResult(
            attributes: ItemAttributes(reply.attr),
            consumed: Set(reply.consumed.compactMap(AttributeName.init(rawValue:)))
        )
    }

    public func readDirectory(
        _ directory: ItemID,
        cookie: UInt64,
        verifier: UInt64,
        budget: Int,
        wanted: Set<AttributeName>
    ) async throws(VolumeError) -> DirectoryPage {
        var request = Request(op: .readdir)
        request.node = try await handle(of: directory)
        request.cookie = cookie
        request.verifier = verifier
        request.budget = budget
        request.want = Self.names(wanted)
        let (reply, _) = try await call(request, as: ReadDirReply.self)
        return DirectoryPage(
            verifier: reply.verifier,
            entries: reply.entries.map {
                DirectoryEntry(
                    name: $0.name, kind: ItemKind($0.type), fileID: $0.ino, cookie: $0.cookie,
                    attributes: $0.attr.map(ItemAttributes.init)
                )
            },
            isLast: reply.eof
        )
    }

    /// Lists a directory from `cookie` and gives each entry to `consume` until it returns false or the listing
    /// ends, reading further pages with the cookie and verifier of the page before. It returns the verifier.
    public nonisolated func enumerateDirectory(
        _ directory: ItemID,
        cookie: UInt64,
        verifier: UInt64,
        budget: Int,
        wanted: Set<AttributeName>,
        consume: (DirectoryEntry) -> Bool
    ) async throws(VolumeError) -> UInt64 {
        var cookie = cookie
        var verifier = verifier
        while true {
            let page = try await readDirectory(
                directory, cookie: cookie, verifier: verifier, budget: budget, wanted: wanted)
            verifier = page.verifier
            for entry in page.entries where !consume(entry) { return verifier }
            guard !page.isLast else { return verifier }
            guard let last = page.entries.last else { throw .io }
            cookie = last.cookie
        }
    }

    public func create(
        name: Data,
        kind: CreateKind,
        mode: UInt32?,
        in directory: ItemID
    ) async throws(VolumeError) -> Item {
        var request = Request(op: .create)
        request.dir = try await handle(of: directory)
        request.name = name
        switch kind {
        case .file: request.type = WireItemType.file.rawValue
        case .directory: request.type = WireItemType.dir.rawValue
        case .socket: request.type = WireItemType.socket.rawValue
        }
        request.mode = mode
        let (reply, _) = try await call(request, as: NodeReply.self)
        return adopt(reply)
    }

    public func createSymbolicLink(
        name: Data,
        target: Data,
        in directory: ItemID
    ) async throws(VolumeError) -> Item {
        var request = Request(op: .symlink)
        request.dir = try await handle(of: directory)
        request.name = name
        request.target = target
        let (reply, _) = try await call(request, as: NodeReply.self)
        return adopt(reply)
    }

    public func readSymbolicLink(_ item: ItemID) async throws(VolumeError) -> Data {
        var request = Request(op: .readlink)
        request.node = try await handle(of: item)
        let (reply, _) = try await call(request, as: TargetReply.self)
        return reply.target
    }

    public func rename(
        name: Data,
        in directory: ItemID,
        to newName: Data,
        in newDirectory: ItemID
    ) async throws(VolumeError) {
        var request = Request(op: .rename)
        request.dir = try await handle(of: directory)
        request.name = name
        request.toDir = try await handle(of: newDirectory)
        request.toName = newName
        _ = try await call(request, as: EmptyReply.self)
    }

    public func remove(name: Data, kind: RemoveKind, from directory: ItemID) async throws(VolumeError) {
        var request = Request(op: .remove)
        request.dir = try await handle(of: directory)
        request.name = name
        request.type = (kind == .file ? WireItemType.file : WireItemType.dir).rawValue
        _ = try await call(request, as: EmptyReply.self)
    }

    /// The daemon handle of an item that the kernel dropped, taken out of the table.
    public struct RetiredHandle: Sendable {
        let rawValue: UInt64
    }

    /// Takes the item out of the table at once, so that a lookup of the same file makes a new item. It is
    /// synchronous, so that an adapter runs it inside the critical section that FSKit asks for. The root has
    /// no handle to retire.
    public nonisolated func retire(_ item: ItemID) -> RetiredHandle? {
        table.withLock { $0.remove(item) }.map(RetiredHandle.init)
    }

    /// Tells the daemon to forget a retired handle. The daemon keeps the node and its data. A forget that fails
    /// leaves the handle with the daemon until the connection ends.
    public func forget(_ retired: RetiredHandle) async {
        await forget(handle: retired.rawValue)
    }

    public func reclaim(_ item: ItemID) async {
        if let retired = retire(item) { await forget(retired) }
    }

    // MARK: Data

    public func open(_ item: ItemID, flags: UInt32) async throws(VolumeError) {
        var request = Request(op: .open)
        request.node = try await handle(of: item)
        request.flags = flags == 0 ? nil : flags
        _ = try await call(request, as: EmptyReply.self)
    }

    public func close(_ item: ItemID) async throws(VolumeError) {
        var request = Request(op: .close)
        request.node = try await handle(of: item)
        _ = try await call(request, as: EmptyReply.self)
    }

    public func read(from item: ItemID, offset: Int64, length: Int) async throws(VolumeError) -> Data {
        var request = Request(op: .read)
        request.node = try await handle(of: item)
        request.offset = offset
        request.length = length
        let (_, body) = try await call(request, as: EmptyReply.self)
        return body
    }

    public func write(_ data: Data, to item: ItemID, offset: Int64) async throws(VolumeError) -> Int {
        guard data.count <= WireLimits.maxBody else { throw .invalid }
        var request = Request(op: .write)
        request.node = try await handle(of: item)
        request.offset = offset
        let (reply, _) = try await call(request, body: data, as: WriteReply.self)
        return reply.n
    }

    // MARK: Extended attributes

    public func extendedAttribute(named name: Data, of item: ItemID) async throws(VolumeError) -> Data {
        var request = Request(op: .xattrGet)
        request.node = try await handle(of: item)
        request.name = name
        let (_, body) = try await call(request, as: EmptyReply.self)
        return body
    }

    public func setExtendedAttribute(
        named name: Data, to value: Data, on item: ItemID, requiring precondition: XattrPrecondition
    ) async throws(VolumeError) {
        await holdXattrWrites()
        defer { releaseXattrWrites() }
        if precondition != .none {
            let present: Bool
            do {
                _ = try await extendedAttribute(named: name, of: item)
                present = true
            } catch .noAttribute {
                present = false
            }
            if precondition == .mustCreate, present { throw .exists }
            if precondition == .mustReplace, !present { throw .noAttribute }
        }
        var request = Request(op: .xattrSet)
        request.node = try await handle(of: item)
        request.name = name
        _ = try await call(request, body: value, as: EmptyReply.self)
    }

    public func removeExtendedAttribute(named name: Data, from item: ItemID) async throws(VolumeError) {
        await holdXattrWrites()
        defer { releaseXattrWrites() }
        var request = Request(op: .xattrSet)
        request.node = try await handle(of: item)
        request.name = name
        request.delete = true
        _ = try await call(request, as: EmptyReply.self)
    }

    public func extendedAttributeNames(of item: ItemID) async throws(VolumeError) -> [Data] {
        var request = Request(op: .xattrList)
        request.node = try await handle(of: item)
        let (reply, _) = try await call(request, as: NamesReply.self)
        return reply.names
    }

    // MARK: Plumbing

    /// A second handle for a file that the table holds is forgotten at once, so the daemon keeps one handle for
    /// each id.
    private func adopt(_ reply: NodeReply) -> Item {
        let attributes = ItemAttributes(reply.attr)
        let (id, isNew, held) = table.withLock { table in
            let (id, isNew) = table.insert(reply.node, fileID: attributes.fileID)
            return (id, isNew, table.held(id))
        }
        if !isNew, held != reply.node {
            Task { await forget(handle: reply.node) }
        }
        return Item(id: id, attributes: attributes, isNew: isNew)
    }

    private func forget(handle: UInt64) async {
        var request = Request(op: .forget)
        request.node = handle
        _ = try? await call(request, as: EmptyReply.self)
    }

    private func holdXattrWrites() async {
        if xattrWriteHeld {
            await withCheckedContinuation { xattrWriters.append($0) }
        } else {
            xattrWriteHeld = true
        }
    }

    private func releaseXattrWrites() {
        if xattrWriters.isEmpty {
            xattrWriteHeld = false
        } else {
            xattrWriters.removeFirst().resume()
        }
    }

    private func handle(of item: ItemID) async throws(VolumeError) -> UInt64 {
        if await connection.isLost { table.withLock { $0.removeAll() } }
        return try table.withLock { table throws(VolumeError) in try table.handle(for: item) }
    }

    private func call<Reply: Decodable & Sendable>(
        _ request: Request,
        body: Data = Data(),
        as reply: Reply.Type
    ) async throws(VolumeError) -> (Reply, Data) {
        try await Self.exchange(connection, request, body: body, as: reply)
    }

    private static func exchange<Reply: Decodable & Sendable>(
        _ connection: DaemonConnection,
        _ request: Request,
        body: Data,
        as reply: Reply.Type
    ) async throws(VolumeError) -> (Reply, Data) {
        let frame = try await connection.send(request, body: body)
        let decoder = JSONDecoder()
        do {
            let envelope = try decoder.decode(ReplyEnvelope.self, from: frame.header)
            if let name = envelope.err {
                throw WireError(rawValue: name).map(VolumeError.init) ?? .io
            }
            return (try decoder.decode(Reply.self, from: frame.header), frame.body)
        } catch let error as VolumeError {
            throw error
        } catch {
            throw .io
        }
    }

    private static func names(_ wanted: Set<AttributeName>) -> [String] {
        AttributeName.allCases.filter(wanted.contains).map(\.rawValue)
    }
}
