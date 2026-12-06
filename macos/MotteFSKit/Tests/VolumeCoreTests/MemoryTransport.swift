import Foundation
import Synchronization
import VolumeCore

/// One end of an in-memory byte stream. Bytes sent on one end arrive on the other.
final class MemoryTransport: Transport, Sendable {
    let incoming: AsyncStream<Data>
    private let inbox: AsyncStream<Data>.Continuation
    private let peer = Mutex<MemoryTransport?>(nil)

    private init() {
        (incoming, inbox) = AsyncStream.makeStream()
    }

    static func pair() -> (client: MemoryTransport, daemon: MemoryTransport) {
        let client = MemoryTransport()
        let daemon = MemoryTransport()
        client.peer.withLock { $0 = daemon }
        daemon.peer.withLock { $0 = client }
        return (client, daemon)
    }

    func send(_ bytes: Data) async throws(TransportError) {
        guard let peer = peer.withLock({ $0 }) else { throw .closed }
        peer.inbox.yield(bytes)
    }

    func close() async {
        inbox.finish()
        let other = peer.withLock { peer -> MemoryTransport? in
            defer { peer = nil }
            return peer
        }
        other?.inbox.finish()
        other?.peer.withLock { $0 = nil }
    }
}
