import Foundation
import Synchronization
import VolumeCore

final class SilentTransport: Transport {
    let incoming: AsyncStream<Data>
    let ops = Mutex<[String]>([])
    private let inbox: AsyncStream<Data>.Continuation

    init() {
        (incoming, inbox) = AsyncStream.makeStream()
    }

    func send(_ bytes: Data) async throws(TransportError) {
        let text = String(decoding: bytes.dropFirst(8), as: UTF8.self)
        if let op = text.range(of: #""op":"[a-z_]+""#, options: .regularExpression) {
            ops.withLock { $0.append(String(text[op].dropFirst(6).dropLast())) }
        }
        guard let id = text.range(of: #""id":\d+"#, options: .regularExpression).map({ text[$0].dropFirst(5) }) else { return }
        let reply = #"{"id":\#(id),"proto":1,"boot":"b","max_frame":9437184,"root":2}"#
        var frame = Data()
        let header = Data(reply.utf8)
        for value in [UInt32(4 + header.count), UInt32(header.count)] {
            frame.append(contentsOf: withUnsafeBytes(of: value.bigEndian, Array.init))
        }
        inbox.yield(frame + header)
    }

    func close() async {
        inbox.finish()
    }
}

enum FakeCore {
    /// A core whose daemon answers `hello` and nothing else.
    static func make() async throws -> (VolumeCore, SilentTransport) {
        let transport = SilentTransport()
        let core = try await VolumeCore.connect(
            transport: transport, clock: ContinuousClock(), configuration: .init(os: "26.0.0", api: .v2))
        return (core, transport)
    }
}
