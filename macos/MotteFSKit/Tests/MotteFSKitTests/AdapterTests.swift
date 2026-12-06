import FSKit
import Foundation
import ObjectiveC
import Synchronization
import Testing
import VolumeCore

@testable import MotteFSKit
@testable import VolumeCore

@Suite struct AdapterTests {
    @Test func theSocketNameIsTheOneThatTheDaemonDerivesFromTheWorkspace() {
        #expect(MotteFS.socketName("ws") == "50a66195d31a5bb6.sock")
        #expect(MotteFS.socketName("my-workspace") == "513d0aea38d5c2ab.sock")
    }

    @Test func aMissingAttributeIsENOATTRAndABadCookieIsFSKitsInvalidDirectoryCookie() {
        let missing = platformError(.noAttribute) as NSError
        #expect(missing.domain == NSPOSIXErrorDomain)
        #expect(missing.code == Int(ENOATTR))
        let cookie = platformError(.badCookie) as NSError
        #expect(cookie.domain == FSKitErrorDomain)
        #expect(cookie.code == FSError.Code.invalidDirectoryCookie.rawValue)
    }

    @Test(arguments: VolumeError.allCases)
    func everyCoreErrorMapsToAPlatformError(_ error: VolumeError) {
        let mapped = platformError(error) as NSError
        #expect([NSPOSIXErrorDomain, FSKitErrorDomain].contains(mapped.domain))
    }

    @Test func theVolumeReportsTheCapabilitiesAndLimitsOfTheSpec() async throws {
        let volume = try await makeVolume().volume
        let capabilities = volume.supportedVolumeCapabilities
        #expect(capabilities.supportsSymbolicLinks && capabilities.supports64BitObjectIDs)
        #expect(capabilities.supportsHiddenFiles && capabilities.doesNotSupportVolumeSizes)
        #expect(capabilities.caseFormat == .sensitive)
        #expect(!capabilities.supportsHardLinks)
        #expect(volume.maximumNameLength == 255 && volume.maximumLinkCount == 1)
        #expect(volume.maximumFileSize == 256 << 20 && volume.maximumXattrSize == 65536)
        #expect(!volume.truncatesLongNames)
    }

    @Test func theVolumeSupportsEveryXattrNameSoTheKernelWritesNoAppleDoubleFile() async throws {
        let volume = try await makeVolume().volume
        #expect(!volume.responds(to: NSSelectorFromString("supportedXattrNamesForItem:")))
        #expect(!volume.responds(to: NSSelectorFromString("enableOpenUnlinkEmulation")))
        #expect(!fsAttributes(ItemAttributes()).supportsLimitedXAttrs)
    }

    @Test func everyAttributeAnAnswerHoldsIsSetIncludingFlagsOfZero() {
        var attributes = ItemAttributes()
        attributes.flags = 0
        attributes.size = 5
        let converted = fsAttributes(attributes)
        #expect(converted.isValid(.flags) && converted.flags == 0)
        #expect(converted.isValid(.size) && converted.size == 5)
    }

    @Test(arguments: [("read", UInt32(0)), ("write", 1), ("read write", 2), ("none", 0)])
    func anOpenSendsThePOSIXAccessModeNotTheFSKitModes(access: String, flags: UInt32) {
        var modes = FSVolume.OpenModes()
        if access.contains("read") { modes.insert(.read) }
        if access.contains("write") { modes.insert(.write) }
        #expect(posixAccessMode(modes) == flags)
    }

    @Test(arguments: [
        (FSVolume.DataCacheMode.none, FSVolume.KernelCacheCoherencyType.noCache),
        (.readWithCache, .readCache),
        (.readWriteWithCache, .writeThrough),
    ])
    func aWritableOpenIsWrittenThroughSoABarrierSeesTheWrite(
        mode: FSVolume.DataCacheMode, granted: FSVolume.KernelCacheCoherencyType
    ) {
        #expect(coherency(for: mode) == granted)
    }

    @Test func aDirectoryOpensAndClosesWithoutARequestBecauseTheDaemonOpensFilesOnly() async throws {
        let (volume, core, transport) = try await makeVolume()
        let directory = MotteItem(Item(id: await core.root, attributes: attributes(of: .directory)))
        _ = try await volume.open(directory, modes: .read, cacheMode: .none, context: makeContext())
        await volume.close(directory, context: makeContext())
        #expect(transport.ops.withLock { $0 } == ["hello"])
    }

    @Test func aFileHasOneObjectAndAnIdThatAReclaimRetiredIsNotDelivered() async throws {
        let registry = ItemRegistry()
        let found = Item(id: ItemID(rawValue: 9), attributes: attributes(of: .file), isNew: true)
        var delivered: [MotteItem] = []
        #expect(registry.deliver(found) { delivered.append($0) })
        var again = found
        again.isNew = false
        #expect(registry.deliver(again) { delivered.append($0) })
        #expect(delivered.count == 2 && delivered[0] === delivered[1])

        var unknown = again
        unknown.id = ItemID(rawValue: 10)
        #expect(!registry.deliver(unknown) { delivered.append($0) })
        #expect(delivered.count == 2)
    }
}

private func attributes(of kind: ItemKind) -> ItemAttributes {
    var attributes = ItemAttributes()
    attributes.kind = kind
    return attributes
}

private func makeVolume() async throws -> (volume: MotteVolume, core: VolumeCore, transport: SilentTransport) {
    let (core, transport) = try await FakeCore.make()
    let volume = MotteVolume(core: core, volumeID: FSVolume.Identifier(uuid: UUID()), name: FSFileName(string: "w"))
    return (volume, core, transport)
}

/// FSKit makes the context itself. The tests never read it.
private func makeContext() -> FSContext {
    unsafeDowncast(class_createInstance(FSContext.self, 0)! as AnyObject, to: FSContext.self)
}

private final class CreateDaemon: Transport {
    let incoming: AsyncStream<Data>
    let ops = Mutex<[String]>([])
    private let inbox: AsyncStream<Data>.Continuation

    init() { (incoming, inbox) = AsyncStream.makeStream() }

    func send(_ bytes: Data) async throws(TransportError) {
        let text = String(decoding: bytes.dropFirst(8), as: UTF8.self)
        func field(_ pattern: String) -> String {
            text.range(of: pattern, options: .regularExpression).map { String(text[$0]) } ?? ""
        }
        let op = String(field(#""op":"[a-z_]+""#).dropFirst(6).dropLast())
        let id = field(#""id":\d+"#).dropFirst(5)
        let seen = ops.withLock { ops -> Int in
            ops.append(op)
            return ops.filter { $0 == op }.count
        }
        let attr = #""attr":{"ino":10,"type":"file","mode":420,"nlink":1,"uid":1,"gid":1,"size":0,"alloc":0,"atime":[0,0],"mtime":[0,0],"ctime":[0,0],"btime":[0,0],"flags":0,"parent":2}"#
        let reply: String
        switch op {
        case "hello": reply = #"{"id":\#(id),"proto":1,"boot":"b","max_frame":9437184,"root":2}"#
        case "create" where seen > 1: reply = #"{"id":\#(id),"err":"EEXIST","msg":"x"}"#
        case "create": reply = #"{"id":\#(id),"node":3,\#(attr)}"#
        case "lookup": reply = #"{"id":\#(id),"node":\#(4 + seen),\#(attr)}"#
        default: reply = #"{"id":\#(id)}"#
        }
        var frame = Data()
        let header = Data(reply.utf8)
        for value in [UInt32(4 + header.count), UInt32(header.count)] {
            frame.append(contentsOf: withUnsafeBytes(of: value.bigEndian, Array.init))
        }
        inbox.yield(frame + header)
    }

    func close() async { inbox.finish() }
}

extension AdapterTests {
    @Test func aCreateWhoseItemAConcurrentLookupAdoptedFirstAnswersWithTheItemAndSendsOneCreate() async throws {
        let daemon = CreateDaemon()
        let core = try await VolumeCore.connect(
            transport: daemon, clock: ContinuousClock(), configuration: .init(os: "27.0.0", api: .v3))
        let volume = MotteVolume(core: core, volumeID: FSVolume.Identifier(uuid: UUID()), name: FSFileName(string: "w"))
        let root = await core.root
        let adopted = try await core.lookup(name: Data("n".utf8), in: root)
        let made = try await core.create(name: Data("n".utf8), kind: .file, mode: 420, in: root)
        #expect(made.id == adopted.id && !made.isNew)

        let registry = volume.registry
        let delivered = Mutex<[ItemID]>([])
        let finishing = Task {
            try? await Task.sleep(for: .milliseconds(20))
            _ = registry.deliver(adopted) { _ in }
        }
        try await volume.deliverCreated(made, name: Data("n".utf8), in: root) { object, _ in
            delivered.withLock { $0.append(object.id) }
        }
        _ = await finishing.result
        #expect(delivered.withLock { $0 } == [made.id])
        #expect(daemon.ops.withLock { $0.filter { $0 == "create" }.count } == 1)
    }
}
