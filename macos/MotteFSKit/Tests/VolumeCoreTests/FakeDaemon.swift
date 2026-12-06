import FSKitWire
import Foundation
import Testing
import VolumeCore

/// The daemon side of a test connection: it reads whole request frames and writes what the test says.
actor FakeDaemon {
    struct Received {
        let header: Data
        let body: Data

        var request: Request {
            get throws { try JSONDecoder().decode(Request.self, from: header) }
        }
    }

    private let transport: any Transport
    private let frames: AsyncStream<Received>

    init(_ transport: any Transport) {
        self.transport = transport
        let (frames, continuation) = AsyncStream<Received>.makeStream()
        self.frames = frames
        Task {
            var decoder = FrameDecoder()
            for await chunk in transport.incoming {
                decoder.append(chunk)
                while let frame = try? decoder.next() {
                    continuation.yield(Received(header: frame.header, body: frame.body))
                }
            }
            continuation.finish()
        }
    }

    /// The next request frame, or nil when the client closed the connection.
    func receive() async -> Received? {
        for await received in frames { return received }
        return nil
    }

    func reply(_ header: String, body: Data = Data()) async throws {
        try await sendFrame(Frame(header: Data(header.utf8), body: body))
    }

    func sendFrame(_ frame: Frame) async throws {
        try await sendRaw(try frame.encoded())
    }

    func sendRaw(_ bytes: Data) async throws {
        try await transport.send(bytes)
    }

    func hangUp() async {
        await transport.close()
    }
}

extension FakeDaemon {
    static let helloReply = #"{"id":1,"proto":1,"boot":"b1","max_frame":9437184,"root":2}"#

    /// Connects a core to a fake daemon that answers `hello`.
    static func connectedCore(
        clock: ManualClock = ManualClock(),
        deadline: Duration = .seconds(60)
    ) async throws -> (core: VolumeCore, daemon: FakeDaemon) {
        let (client, server) = MemoryTransport.pair()
        let daemon = FakeDaemon(server)
        async let core = VolumeCore.connect(
            transport: client, clock: clock,
            configuration: .init(os: "26.7.3", api: .v2, deadline: deadline)
        )
        _ = await daemon.receive()
        try await daemon.reply(helloReply)
        return (try await core, daemon)
    }
}

/// A core call that runs in its own task, so the test can read the request before the call ends.
struct PendingCall<T: Sendable>: Sendable {
    let task: Task<Result<T, VolumeError>, Never>

    var failure: VolumeError? {
        get async {
            if case .failure(let error) = await task.value { error } else { nil }
        }
    }

    var value: T {
        get async throws(VolumeError) { try await task.value.get() }
    }
}

func start<T: Sendable>(_ body: @escaping @Sendable () async throws -> T) -> PendingCall<T> {
    PendingCall(task: Task {
        do {
            return .success(try await body())
        } catch let error as VolumeError {
            return .failure(error)
        } catch {
            Issue.record("a core call threw \(error), which is no VolumeError")
            return .failure(.io)
        }
    })
}
