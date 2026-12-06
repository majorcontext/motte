import FSKitWire
import Foundation
import Testing

@testable import VolumeCore

private func lookupReply(id: UInt64, node: UInt64) -> String {
    """
    {"id":\(id),"node":\(node),"attr":{"ino":\(node),"type":"file","mode":420,"nlink":1,"uid":1,"gid":1,\
    "size":0,"alloc":0,"atime":[1,0],"mtime":[1,0],"ctime":[1,0],"btime":[1,0],"flags":0,"parent":2}}
    """
}

private func names(_ received: FakeDaemon.Received) throws -> String {
    String(decoding: try received.request.name, as: UTF8.self)
}

@Suite struct ConnectionTests {
    @Test func answersInTheOtherOrderStillReachTheirOwnCallers() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let a = start { try await core.lookup(name: Data("a".utf8), in: core.root) }
        let b = start { try await core.lookup(name: Data("b".utf8), in: core.root) }
        let first = try #require(await daemon.receive())
        let second = try #require(await daemon.receive())
        for received in [second, first] {
            let request = try received.request
            try await daemon.reply(lookupReply(id: request.id, node: UInt64(100 + (try names(received) == "a" ? 1 : 2))))
        }
        let itemA = try await a.value
        let itemB = try await b.value
        #expect(itemA.attributes.fileID == 101)
        #expect(itemB.attributes.fileID == 102)
    }

    @Test func anAnswerSplitIntoPiecesIsPutTogether() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let item = start { try await core.lookup(name: Data("a".utf8), in: core.root) }
        let request = try #require(await daemon.receive()).request
        let bytes = try Frame(header: Data(lookupReply(id: request.id, node: 9).utf8)).encoded()
        for start in stride(from: 0, to: bytes.count, by: 7) {
            try await daemon.sendRaw(bytes[start..<min(start + 7, bytes.count)])
        }
        #expect(try await item.value.attributes.fileID == 9)
    }

    @Test func anAnswerThatNeverComesFailsWithEIOAtTheDeadlineAndALateAnswerIsIgnored() async throws {
        let clock = ManualClock()
        let (core, daemon) = try await FakeDaemon.connectedCore(clock: clock, deadline: .seconds(30))
        let stuck = start { try await core.sync() }
        let stuckRequest = try #require(await daemon.receive()).request
        await clock.waitForSleepers(1)
        clock.advance(by: .seconds(29))
        clock.advance(by: .seconds(1))
        await #expect(throws: VolumeError.io) { try await stuck.value }

        try await daemon.reply(#"{"id":\#(stuckRequest.id)}"#)
        let next = start { try await core.sync() }
        let nextRequest = try #require(await daemon.receive()).request
        try await daemon.reply(#"{"id":\#(nextRequest.id)}"#)
        try await next.value
    }

    @Test func aRequestThatAnswersBeforeItsDeadlineLeavesNoTimerBehind() async throws {
        let clock = ManualClock()
        let (core, daemon) = try await FakeDaemon.connectedCore(clock: clock)
        let done = start { try await core.sync() }
        let request = try #require(await daemon.receive()).request
        try await daemon.reply(#"{"id":\#(request.id)}"#)
        try await done.value
        clock.advance(by: .seconds(3600))
        let again = start { try await core.sync() }
        let second = try #require(await daemon.receive()).request
        try await daemon.reply(#"{"id":\#(second.id)}"#)
        try await again.value
    }

    @Test func aConnectionThatDropsFailsEveryPendingRequestWithEIO() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let a = start { try await core.sync() }
        let b = start { try await core.mounted() }
        let c = start { try await core.deactivate() }
        _ = await daemon.receive()
        _ = await daemon.receive()
        _ = await daemon.receive()
        await daemon.hangUp()
        for call in [a, b, c] {
            #expect(await call.failure == .io)
        }
        await #expect(throws: VolumeError.io) { try await core.sync() }
    }

    @Test func anItemFromBeforeTheConnectionWasLostIsStaleAfterwards() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        await daemon.hangUp()
        await #expect(throws: VolumeError.io) { try await core.sync() }
        await #expect(throws: VolumeError.stale) { _ = try await core.attributes(of: core.root, wanted: []) }
    }

    @Test func aWriteBodyOverEightMiBIsRefusedAndNothingReachesTheDaemon() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        await #expect(throws: VolumeError.invalid) {
            _ = try await core.write(Data(count: WireLimits.maxBody + 1), to: core.root, offset: 0)
        }
        let sync = start { try await core.sync() }
        let first = try #require(await daemon.receive()).request
        #expect(first.op == .sync)
        try await daemon.reply(#"{"id":\#(first.id)}"#)
        try await sync.value
    }

    @Test func anAnswerBodyOverEightMiBFailsOnlyItsOwnRequestAndKeepsTheStreamInStep() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let big = start { try await core.read(from: core.root, offset: 0, length: 1) }
        let request = try #require(await daemon.receive()).request
        let header = Data(#"{"id":\#(request.id)}"#.utf8)
        var oversized = Data()
        let total = UInt32(4 + header.count + WireLimits.maxBody + 1)
        oversized.append(contentsOf: withUnsafeBytes(of: total.bigEndian, Array.init))
        oversized.append(contentsOf: withUnsafeBytes(of: UInt32(header.count).bigEndian, Array.init))
        oversized.append(header)
        oversized.append(Data(count: WireLimits.maxBody + 1))
        try await daemon.sendRaw(oversized)
        await #expect(throws: VolumeError.io) { _ = try await big.value }

        let sync = start { try await core.sync() }
        let next = try #require(await daemon.receive()).request
        try await daemon.reply(#"{"id":\#(next.id)}"#)
        try await sync.value
    }

    @Test func anAnswerAfterAnOversizedBodyInTheSameChunkStillReachesItsRequest() async throws {
        let clock = ManualClock()
        let (core, daemon) = try await FakeDaemon.connectedCore(clock: clock)
        let big = start { try await core.read(from: core.root, offset: 0, length: 1) }
        let first = try #require(await daemon.receive()).request
        let sync = start { try await core.sync() }
        let second = try #require(await daemon.receive()).request
        let header = Data(#"{"id":\#(first.id)}"#.utf8)
        var chunk = Data()
        let total = UInt32(4 + header.count + WireLimits.maxBody + 1)
        chunk.append(contentsOf: withUnsafeBytes(of: total.bigEndian, Array.init))
        chunk.append(contentsOf: withUnsafeBytes(of: UInt32(header.count).bigEndian, Array.init))
        chunk.append(header)
        chunk.append(Data(count: WireLimits.maxBody + 1))
        chunk.append(try Frame(header: Data(#"{"id":\#(second.id)}"#.utf8), body: Data()).encoded())
        await clock.waitForSleepers(2)
        try await daemon.sendRaw(chunk)
        await #expect(throws: VolumeError.io) { _ = try await big.value }
        clock.advance(by: .seconds(61))
        try await sync.value
    }

    @Test func aFrameOverNineMiBFromTheDaemonFailsPendingRequestsAndEndsTheConnection() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let pending = start { try await core.sync() }
        _ = await daemon.receive()
        try await daemon.sendRaw(Data([0x00, 0x90, 0x00, 0x01]))
        await #expect(throws: VolumeError.io) { try await pending.value }
        await #expect(throws: VolumeError.io) { try await core.sync() }
    }

    @Test func aReplyWithAnUnknownErrorNameIsEIOAndNotACrash() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let sync = start { try await core.sync() }
        let request = try #require(await daemon.receive()).request
        try await daemon.reply(#"{"id":\#(request.id),"err":"EWHATEVER","msg":"x"}"#)
        await #expect(throws: VolumeError.io) { try await sync.value }
    }
}
