import Foundation

public enum WireLimits {
    public static let protocolVersion = 1
    /// Size of a whole frame, the four bytes of `total` included.
    public static let maxFrame = 9 << 20
    public static let maxBody = 8 << 20
}

public struct Frame: Sendable, Equatable {
    public var header: Data
    public var body: Data

    public init(header: Data, body: Data = Data()) {
        self.header = header
        self.body = body
    }
}

public enum FrameError: Error, Sendable, Equatable {
    /// The stream is out of step after this error.
    case frameTooLarge
    /// A reader that meets it has consumed the whole frame, so the stream stays in step.
    case bodyTooLarge(header: Data?)
    case malformed
}

extension Frame {
    /// Total (u32 BE), header length (u32 BE), header, body.
    public func encoded() throws(FrameError) -> Data {
        guard body.count <= WireLimits.maxBody else { throw .bodyTooLarge(header: nil) }
        guard 8 + header.count + body.count <= WireLimits.maxFrame else { throw .frameTooLarge }
        var out = Data(capacity: 8 + header.count + body.count)
        out.appendBigEndian(UInt32(4 + header.count + body.count))
        out.appendBigEndian(UInt32(header.count))
        out.append(header)
        out.append(body)
        return out
    }
}

/// Splits a byte stream into frames. Chunks may end anywhere.
public struct FrameDecoder: Sendable {
    private var buffer = Data()
    private var failure: FrameError?

    public init() {}

    public mutating func append(_ chunk: Data) {
        buffer.append(chunk)
    }

    /// Returns the next whole frame, or nil when more bytes are needed.
    public mutating func next() throws(FrameError) -> Frame? {
        if let failure { throw failure }
        guard buffer.count >= 4 else { return nil }
        let total = Int(buffer.bigEndianUInt32(at: 0))
        guard total + 4 <= WireLimits.maxFrame else { throw poison(.frameTooLarge) }
        guard total >= 4 else { throw poison(.malformed) }
        guard buffer.count >= 4 + total else { return nil }
        let headerLength = Int(buffer.bigEndianUInt32(at: 4))
        guard headerLength <= total - 4 else { throw poison(.malformed) }
        let start = buffer.startIndex + 8
        let header = Data(buffer[start..<start + headerLength])
        let body = Data(buffer[start + headerLength..<buffer.startIndex + 4 + total])
        buffer.removeFirst(4 + total)
        guard body.count <= WireLimits.maxBody else { throw .bodyTooLarge(header: header) }
        return Frame(header: header, body: body)
    }

    private mutating func poison(_ error: FrameError) -> FrameError {
        failure = error
        return error
    }
}

extension Data {
    fileprivate mutating func appendBigEndian(_ value: UInt32) {
        append(contentsOf: [UInt8(value >> 24), UInt8(truncatingIfNeeded: value >> 16),
                            UInt8(truncatingIfNeeded: value >> 8), UInt8(truncatingIfNeeded: value)])
    }

    fileprivate func bigEndianUInt32(at offset: Int) -> UInt32 {
        let i = startIndex + offset
        return UInt32(self[i]) << 24 | UInt32(self[i + 1]) << 16 | UInt32(self[i + 2]) << 8 | UInt32(self[i + 3])
    }
}
