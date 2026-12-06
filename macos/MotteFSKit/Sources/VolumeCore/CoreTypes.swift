import FSKitWire
import Foundation

/// A local name for one daemon handle. The adapter keeps it in its item object.
public struct ItemID: Hashable, Sendable {
    let rawValue: UInt64
}

public enum ItemKind: Sendable, Equatable {
    case file, directory, symlink, socket
}

public struct Timestamp: Sendable, Equatable {
    public var seconds: Int64
    public var nanoseconds: Int64

    public init(seconds: Int64, nanoseconds: Int64) {
        self.seconds = seconds
        self.nanoseconds = nanoseconds
    }
}

/// An attribute that a request can ask for. The raw value is the wire name.
public enum AttributeName: String, Sendable, CaseIterable {
    case fileID = "ino"
    case kind = "type"
    case mode
    case linkCount = "nlink"
    case uid, gid, size
    case allocatedSize = "alloc"
    case accessTime = "atime"
    case modifyTime = "mtime"
    case changeTime = "ctime"
    case birthTime = "btime"
    case flags
    case parentID = "parent"
}

/// The attributes that an answer carried. An attribute that the request did not name is nil.
public struct ItemAttributes: Sendable, Equatable {
    public var fileID: UInt64?
    public var kind: ItemKind?
    public var mode: UInt32?
    public var linkCount: UInt32?
    public var uid: UInt32?
    public var gid: UInt32?
    public var size: UInt64?
    public var allocatedSize: UInt64?
    public var accessTime: Timestamp?
    public var modifyTime: Timestamp?
    public var changeTime: Timestamp?
    public var birthTime: Timestamp?
    public var flags: UInt32?
    public var parentID: UInt64?

    public init() {}
}

public struct Item: Sendable, Equatable {
    public var id: ItemID
    public var attributes: ItemAttributes
    /// False when the daemon answered a file that the table already holds under `id`.
    public var isNew: Bool = true
}

public struct AttributeChange: Sendable, Equatable {
    public var mode: UInt32?
    public var size: Int64?
    public var accessTime: Timestamp?
    public var modifyTime: Timestamp?
    public var uid: UInt32?
    public var gid: UInt32?
    public var flags: UInt32?

    public init() {}
}

public struct AttributeChangeResult: Sendable, Equatable {
    public var attributes: ItemAttributes
    /// The attributes that the daemon applied.
    public var consumed: Set<AttributeName>
}

public enum CreateKind: Sendable, Equatable {
    case file, directory, socket
}

public enum RemoveKind: Sendable, Equatable {
    case file, directory
}

public struct DirectoryEntry: Sendable, Equatable {
    public var name: Data
    public var kind: ItemKind
    public var fileID: UInt64
    public var cookie: UInt64
    public var attributes: ItemAttributes?
}

public struct DirectoryPage: Sendable, Equatable {
    public var verifier: UInt64
    public var entries: [DirectoryEntry]
    public var isLast: Bool
}

public enum APILevel: String, Sendable {
    case v1, v2, v3
}
