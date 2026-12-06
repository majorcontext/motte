import Darwin
import Dispatch
import Foundation

/// A connected unix stream socket. `DispatchIO` delivers the reads and writes, so no thread blocks on the
/// socket.
public final class UnixSocketTransport: Transport {
    /// `sun_path` holds 104 bytes on Darwin, and the last one is the terminator.
    public static let maxPathLength = 103

    public let incoming: AsyncStream<Data>
    private let io: DispatchIO
    private let queue = DispatchQueue(label: "motte.volumecore.socket")

    /// Takes ownership of `descriptor`, which must be a connected stream socket.
    public init(connectedDescriptor descriptor: Int32) {
        var noSigPipe: Int32 = 1
        setsockopt(descriptor, SOL_SOCKET, SO_NOSIGPIPE, &noSigPipe, socklen_t(MemoryLayout<Int32>.size))
        let (stream, continuation) = AsyncStream<Data>.makeStream()
        incoming = stream
        io = DispatchIO(type: .stream, fileDescriptor: descriptor, queue: queue) { _ in
            Darwin.close(descriptor)
        }
        io.setLimit(lowWater: 1)
        io.read(offset: 0, length: Int.max, queue: queue) { done, data, _ in
            if let data, !data.isEmpty { continuation.yield(Data(data)) }
            if done { continuation.finish() }
        }
    }

    /// Connects to the daemon socket and accepts only a peer that runs as `peerUID`.
    public static func connect(
        path: String,
        peerUID: uid_t = geteuid()
    ) throws(TransportError) -> UnixSocketTransport {
        let bytes = Array(path.utf8)
        guard bytes.count <= maxPathLength else { throw .pathTooLong }
        let descriptor = socket(AF_UNIX, SOCK_STREAM, 0)
        guard descriptor >= 0 else { throw .failed(errno: errno) }
        var address = sockaddr_un()
        address.sun_len = UInt8(MemoryLayout<sockaddr_un>.size)
        address.sun_family = sa_family_t(AF_UNIX)
        withUnsafeMutableBytes(of: &address.sun_path) { $0.copyBytes(from: bytes) }
        let connected = withUnsafePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.connect(descriptor, $0, socklen_t(MemoryLayout<sockaddr_un>.size))
            }
        }
        guard connected == 0 else {
            let failure = errno
            Darwin.close(descriptor)
            throw .failed(errno: failure)
        }
        var uid: uid_t = 0
        var gid: gid_t = 0
        guard getpeereid(descriptor, &uid, &gid) == 0, uid == peerUID else {
            Darwin.close(descriptor)
            throw .untrustedPeer
        }
        return UnixSocketTransport(connectedDescriptor: descriptor)
    }

    public func send(_ bytes: Data) async throws(TransportError) {
        let dispatchData = bytes.withUnsafeBytes { DispatchData(bytes: $0) }
        let result: Result<Void, TransportError> = await withCheckedContinuation { continuation in
            io.write(offset: 0, data: dispatchData, queue: queue) { done, _, error in
                guard done else { return }
                continuation.resume(returning: error == 0 ? .success(()) : .failure(.failed(errno: error)))
            }
        }
        try result.get()
    }

    public func close() async {
        io.close(flags: .stop)
    }
}
