import FSKitWire
import Foundation

/// The one connection of a mount: framed requests with ids, one reader loop that resumes the waiting
/// callers, and a deadline on every request.
actor DaemonConnection {
    private typealias Waiter = CheckedContinuation<Result<Frame, VolumeError>, Never>

    private let transport: any Transport
    private let clock: any Clock<Duration>
    private let deadline: Duration
    private let outbox: AsyncStream<Data>
    private let outboxContinuation: AsyncStream<Data>.Continuation

    private var nextID: UInt64 = 1
    private var waiters: [UInt64: Waiter] = [:]
    private var timers: [UInt64: Task<Void, Never>] = [:]
    private var tasks: [Task<Void, Never>] = []
    private var ready = false
    private(set) var isLost = false

    init(transport: any Transport, clock: any Clock<Duration>, deadline: Duration) {
        self.transport = transport
        self.clock = clock
        self.deadline = deadline
        (outbox, outboxContinuation) = AsyncStream.makeStream()
    }

    func start() {
        tasks = [
            Task { await self.readLoop() },
            Task { await self.writeLoop() },
        ]
    }

    /// Lets requests other than `hello` through.
    func markReady() {
        ready = true
    }

    func close() async {
        lose()
        await transport.close()
    }

    func send(_ request: Request, body: Data = Data()) async throws(VolumeError) -> Frame {
        guard !isLost else { throw .io }
        guard ready || request.op == .hello else { throw .invalid }
        let id = nextID
        nextID += 1
        var stamped = request
        stamped.id = id
        let bytes: Data
        do {
            let header = try JSONEncoder().encode(stamped)
            bytes = try Frame(header: header, body: body).encoded()
        } catch {
            throw .invalid
        }
        let result: Result<Frame, VolumeError> = await withCheckedContinuation { waiter in
            waiters[id] = waiter
            timers[id] = Task { await self.expireAfterDeadline(id) }
            outboxContinuation.yield(bytes)
        }
        return try result.get()
    }

    private func expireAfterDeadline(_ id: UInt64) async {
        do {
            try await clock.sleep(for: deadline)
        } catch {
            return
        }
        finish(id, with: .failure(.io))
    }

    private func finish(_ id: UInt64, with result: Result<Frame, VolumeError>) {
        timers.removeValue(forKey: id)?.cancel()
        waiters.removeValue(forKey: id)?.resume(returning: result)
    }

    private func readLoop() async {
        var decoder = FrameDecoder()
        reading: for await chunk in transport.incoming {
            decoder.append(chunk)
            while true {
                do {
                    guard let frame = try decoder.next() else { break }
                    deliver(frame)
                } catch FrameError.bodyTooLarge(let header) {
                    if let header, let id = Self.id(of: header) { finish(id, with: .failure(.io)) }
                } catch {
                    break reading
                }
            }
        }
        lose()
        await transport.close()
    }

    private func writeLoop() async {
        for await bytes in outbox {
            do {
                try await transport.send(bytes)
            } catch {
                break
            }
        }
        lose()
        await transport.close()
    }

    private func deliver(_ frame: Frame) {
        guard let id = Self.id(of: frame.header) else { return }
        finish(id, with: .success(frame))
    }

    private static func id(of header: Data) -> UInt64? {
        try? JSONDecoder().decode(ReplyEnvelope.self, from: header).id
    }

    private func lose() {
        guard !isLost else { return }
        isLost = true
        outboxContinuation.finish()
        for id in Array(waiters.keys) { finish(id, with: .failure(.io)) }
        for task in tasks { task.cancel() }
    }
}
