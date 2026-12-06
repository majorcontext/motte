import Foundation

public enum WireItemType: String, Codable, Sendable {
    case file, dir, symlink, socket
}

/// The attribute object. An answer holds exactly the fields that the request's `want` names.
public struct WireAttr: Codable, Sendable, Equatable {
    public var ino: UInt64?
    public var type: WireItemType?
    public var mode: UInt32?
    public var nlink: UInt32?
    public var uid: UInt32?
    public var gid: UInt32?
    public var size: UInt64?
    public var alloc: UInt64?
    public var atime: WireTime?
    public var mtime: WireTime?
    public var ctime: WireTime?
    public var btime: WireTime?
    public var flags: UInt32?
    public var parent: UInt64?

    public init() {}
}

/// The part of every answer header that tells success from failure.
public struct ReplyEnvelope: Decodable, Sendable {
    public var id: UInt64
    public var err: String?
    public var msg: String?
}

public struct EmptyReply: Codable, Sendable, Equatable {
    public var id: UInt64
}

public struct HelloReply: Codable, Sendable, Equatable {
    public var id: UInt64
    public var proto: Int
    public var boot: String
    public var maxFrame: Int
    public var root: UInt64

    private enum CodingKeys: String, CodingKey {
        case id, proto, boot, root
        case maxFrame = "max_frame"
    }
}

public struct NodeReply: Codable, Sendable, Equatable {
    public var id: UInt64
    public var node: UInt64
    public var attr: WireAttr
}

public struct AttrReply: Codable, Sendable, Equatable {
    public var id: UInt64
    public var attr: WireAttr
}

public struct SetAttrReply: Codable, Sendable, Equatable {
    public var id: UInt64
    public var attr: WireAttr
    public var consumed: [String]
}

public struct WireDirEntry: Codable, Sendable, Equatable {
    public var name: Data
    public var type: WireItemType
    public var ino: UInt64
    public var cookie: UInt64
    public var attr: WireAttr?
}

public struct ReadDirReply: Codable, Sendable, Equatable {
    public var id: UInt64
    public var verifier: UInt64
    public var entries: [WireDirEntry]
    public var eof: Bool
}

public struct TargetReply: Codable, Sendable, Equatable {
    public var id: UInt64
    public var target: Data
}

public struct WriteReply: Codable, Sendable, Equatable {
    public var id: UInt64
    public var n: Int
}

public struct NamesReply: Codable, Sendable, Equatable {
    public var id: UInt64
    public var names: [Data]
}
