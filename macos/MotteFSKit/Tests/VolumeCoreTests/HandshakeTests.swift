import FSKitWire
import Foundation
import Testing

@testable import VolumeCore

@Suite struct HandshakeTests {
    private func connect(
        clock: ManualClock = ManualClock()
    ) -> (core: Task<VolumeCore, any Error>, daemon: FakeDaemon) {
        let (client, server) = MemoryTransport.pair()
        let core = Task {
            try await VolumeCore.connect(
                transport: client, clock: clock, configuration: .init(os: "26.7.3", api: .v2, deadline: .seconds(10)))
        }
        return (core, FakeDaemon(server))
    }

    @Test func helloIsTheFirstFrameAndCarriesTheProtocolOSAndAPI() async throws {
        let (core, daemon) = connect()
        let first = try #require(await daemon.receive())
        let request = try first.request
        #expect(request.op == .hello)
        #expect(request.proto == 1)
        #expect(request.os == "26.7.3")
        #expect(request.api == "v2")
        try await daemon.reply(FakeDaemon.helloReply)
        let volume = try await core.value
        #expect(await volume.boot == "b1")
        #expect(await volume.maxFrame == 9_437_184)
    }

    @Test func aDaemonThatRefusesTheProtocolFailsTheLoadAndClosesTheConnection() async throws {
        let (core, daemon) = connect()
        let request = try #require(await daemon.receive()).request
        try await daemon.reply(#"{"id":\#(request.id),"err":"ENOTSUP","msg":"proto"}"#)
        await #expect(throws: VolumeError.notSupported) { try await core.value }
        #expect(await daemon.receive() == nil)
    }

    @Test func aDaemonThatAnswersAnotherProtocolVersionFailsTheLoad() async throws {
        let (core, daemon) = connect()
        let request = try #require(await daemon.receive()).request
        try await daemon.reply(#"{"id":\#(request.id),"proto":2,"boot":"b","max_frame":9437184,"root":2}"#)
        await #expect(throws: VolumeError.notSupported) { try await core.value }
    }

    @Test func aDaemonThatIsNotThereFailsTheLoadInsteadOfReportingAHealthyVolume() async throws {
        let (core, daemon) = connect()
        _ = await daemon.receive()
        await daemon.hangUp()
        await #expect(throws: VolumeError.io) { try await core.value }
    }

    @Test func aDaemonThatNeverAnswersHelloFailsTheLoadAtTheDeadline() async throws {
        let clock = ManualClock()
        let (core, daemon) = connect(clock: clock)
        _ = await daemon.receive()
        await clock.waitForSleepers(1)
        clock.advance(by: .seconds(10))
        await #expect(throws: VolumeError.io) { try await core.value }
    }

    @Test func noRequestExceptHelloGoesOutBeforeTheHandshakeEnds() async throws {
        let (client, server) = MemoryTransport.pair()
        let daemon = FakeDaemon(server)
        let connection = DaemonConnection(transport: client, clock: ManualClock(), deadline: .seconds(10))
        await connection.start()
        await #expect(throws: VolumeError.invalid) { _ = try await connection.send(Request(op: .lookup)) }
        await connection.markReady()
        let sent = start { try await connection.send(Request(op: .sync)) }
        let first = try #require(await daemon.receive()).request
        #expect(first.op == .sync)
        try await daemon.reply(#"{"id":\#(first.id)}"#)
        _ = try await sent.value
    }
}
