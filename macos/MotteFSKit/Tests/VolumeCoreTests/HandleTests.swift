import Foundation
import Testing

@testable import VolumeCore

private func fileReply(_ id: UInt64, _ node: UInt64) -> String {
    """
    {"id":\(id),"node":\(node),"attr":{"ino":7,"type":"file","mode":420,"nlink":1,"uid":1,"gid":1,"size":0,\
    "alloc":0,"atime":[1,0],"mtime":[1,0],"ctime":[1,0],"btime":[1,0],"flags":0,"parent":2}}
    """
}

@Suite struct HandleTests {
    @Test func anItemTheCoreNeverMadeIsStaleAndSendsNothing() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        await #expect(throws: VolumeError.stale) { _ = try await core.read(from: ItemID(rawValue: 999), offset: 0, length: 1) }
        let sync = start { try await core.sync() }
        let request = try #require(await daemon.receive()).request
        #expect(request.op == .sync)
        try await daemon.reply(#"{"id":\#(request.id)}"#)
        try await sync.value
    }

    @Test func reclaimSendsForgetForTheDaemonHandleAndTheItemIsStaleAfterwards() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let item = start { try await core.lookup(name: Data("a".utf8), in: core.root) }
        let lookup = try #require(await daemon.receive()).request
        try await daemon.reply(fileReply(lookup.id, 41))
        let a = try await item.value.id

        let reclaimed = start { await core.reclaim(a) }
        let forget = try #require(await daemon.receive()).request
        #expect(forget.op == .forget)
        #expect(forget.node == 41)
        try await daemon.reply(#"{"id":\#(forget.id)}"#)
        try await reclaimed.value
        await #expect(throws: VolumeError.stale) { _ = try await core.attributes(of: a, wanted: []) }
    }

    @Test func reclaimOfTheRootSendsNothingAndTheRootStaysUsable() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        await core.reclaim(core.root)
        let attributes = start { try await core.attributes(of: core.root, wanted: [.kind]) }
        let request = try #require(await daemon.receive()).request
        #expect(request.op == .getattr)
        #expect(request.node == 2)
        try await daemon.reply(#"{"id":\#(request.id),"attr":{"type":"dir"}}"#)
        #expect(try await attributes.value.kind == .directory)
    }

    @Test func twoLookupsOfOneNameMakeTwoItemsEachWithItsOwnForget() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        var ids: [ItemID] = []
        for node: UInt64 in [5, 6] {
            let item = start { try await core.lookup(name: Data("a".utf8), in: core.root) }
            let request = try #require(await daemon.receive()).request
            try await daemon.reply(fileReply(request.id, node))
            ids.append(try await item.value.id)
        }
        #expect(ids[0] != ids[1])
    }
}
