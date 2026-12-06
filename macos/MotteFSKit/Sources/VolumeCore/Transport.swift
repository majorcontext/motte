import Foundation

public enum TransportError: Error, Sendable, Equatable {
    case closed
    case failed(errno: Int32)
    case pathTooLong
    case untrustedPeer
}

/// A byte stream to the daemon. The core owns the protocol, and a socket and a fake implement it.
public protocol Transport: Sendable {
    /// The bytes of the peer in order, cut anywhere. The stream finishes when the connection ends or fails.
    /// One task consumes it.
    var incoming: AsyncStream<Data> { get }

    /// Writes all of `bytes`, or fails.
    func send(_ bytes: Data) async throws(TransportError)

    /// Ends both directions. Pending reads finish.
    func close() async
}
