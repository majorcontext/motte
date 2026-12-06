import Foundation

public enum Op: String, Codable, Sendable, CaseIterable {
    case hello, activate, lookup, getattr, setattr, readdir, create, symlink, readlink
    case rename, remove, read, write
    case xattrGet = "xattr_get"
    case xattrSet = "xattr_set"
    case xattrList = "xattr_list"
    case open, close, sync, forget, mounted, unmounted, deactivate
}

public struct WireTime: Codable, Sendable, Equatable {
    public var seconds: Int64
    public var nanoseconds: Int64

    public init(seconds: Int64, nanoseconds: Int64) {
        self.seconds = seconds
        self.nanoseconds = nanoseconds
    }

    public init(from decoder: any Decoder) throws {
        var c = try decoder.unkeyedContainer()
        seconds = try c.decode(Int64.self)
        nanoseconds = try c.decode(Int64.self)
        guard c.isAtEnd else {
            throw DecodingError.dataCorruptedError(in: c, debugDescription: "time has more than two numbers")
        }
    }

    public func encode(to encoder: any Encoder) throws {
        var c = encoder.unkeyedContainer()
        try c.encode(seconds)
        try c.encode(nanoseconds)
    }
}

/// The header of a request. A field that is zero, false or empty is absent on the wire.
public struct Request: Sendable, Equatable {
    public var id: UInt64 = 0
    public var op: Op

    public var proto = 0
    public var os = ""
    public var api = ""

    public var node: UInt64 = 0
    public var dir: UInt64 = 0
    public var toDir: UInt64 = 0
    public var name = Data()
    public var toName = Data()
    public var target = Data()
    public var type = ""

    public var mode: UInt32?
    public var size: Int64?
    public var atime: WireTime?
    public var mtime: WireTime?
    public var uid: UInt32?
    public var gid: UInt32?
    public var flags: UInt32?

    public var delete = false
    public var offset: Int64 = 0
    public var length = 0

    public var want: [String] = []
    public var cookie: UInt64 = 0
    public var verifier: UInt64 = 0
    public var budget = 0

    public init(op: Op) {
        self.op = op
    }
}

extension Request: Codable {
    private enum Key: String, CodingKey {
        case id, op, proto, os, api, node, dir, name, target, type, mode, size, atime, mtime, uid, gid, flags
        case delete, offset, length, want, cookie, verifier, budget
        case toDir = "to_dir"
        case toName = "to_name"
    }

    public init(from decoder: any Decoder) throws {
        let c = try decoder.container(keyedBy: Key.self)
        id = try c.decode(UInt64.self, forKey: .id)
        op = try c.decode(Op.self, forKey: .op)
        proto = try c.decodeIfPresent(Int.self, forKey: .proto) ?? 0
        os = try c.decodeIfPresent(String.self, forKey: .os) ?? ""
        api = try c.decodeIfPresent(String.self, forKey: .api) ?? ""
        node = try c.decodeIfPresent(UInt64.self, forKey: .node) ?? 0
        dir = try c.decodeIfPresent(UInt64.self, forKey: .dir) ?? 0
        toDir = try c.decodeIfPresent(UInt64.self, forKey: .toDir) ?? 0
        name = try c.decodeIfPresent(Data.self, forKey: .name) ?? Data()
        toName = try c.decodeIfPresent(Data.self, forKey: .toName) ?? Data()
        target = try c.decodeIfPresent(Data.self, forKey: .target) ?? Data()
        type = try c.decodeIfPresent(String.self, forKey: .type) ?? ""
        mode = try c.decodeIfPresent(UInt32.self, forKey: .mode)
        size = try c.decodeIfPresent(Int64.self, forKey: .size)
        atime = try c.decodeIfPresent(WireTime.self, forKey: .atime)
        mtime = try c.decodeIfPresent(WireTime.self, forKey: .mtime)
        uid = try c.decodeIfPresent(UInt32.self, forKey: .uid)
        gid = try c.decodeIfPresent(UInt32.self, forKey: .gid)
        flags = try c.decodeIfPresent(UInt32.self, forKey: .flags)
        delete = try c.decodeIfPresent(Bool.self, forKey: .delete) ?? false
        offset = try c.decodeIfPresent(Int64.self, forKey: .offset) ?? 0
        length = try c.decodeIfPresent(Int.self, forKey: .length) ?? 0
        want = try c.decodeIfPresent([String].self, forKey: .want) ?? []
        cookie = try c.decodeIfPresent(UInt64.self, forKey: .cookie) ?? 0
        verifier = try c.decodeIfPresent(UInt64.self, forKey: .verifier) ?? 0
        budget = try c.decodeIfPresent(Int.self, forKey: .budget) ?? 0
    }

    public func encode(to encoder: any Encoder) throws {
        var c = encoder.container(keyedBy: Key.self)
        try c.encode(id, forKey: .id)
        try c.encode(op, forKey: .op)
        try c.encodeUnlessZero(proto, forKey: .proto)
        try c.encodeUnlessEmpty(os, forKey: .os)
        try c.encodeUnlessEmpty(api, forKey: .api)
        try c.encodeUnlessZero(node, forKey: .node)
        try c.encodeUnlessZero(dir, forKey: .dir)
        try c.encodeUnlessZero(toDir, forKey: .toDir)
        try c.encodeUnlessEmpty(name, forKey: .name)
        try c.encodeUnlessEmpty(toName, forKey: .toName)
        try c.encodeUnlessEmpty(target, forKey: .target)
        try c.encodeUnlessEmpty(type, forKey: .type)
        try c.encodeIfPresent(mode, forKey: .mode)
        try c.encodeIfPresent(size, forKey: .size)
        try c.encodeIfPresent(atime, forKey: .atime)
        try c.encodeIfPresent(mtime, forKey: .mtime)
        try c.encodeIfPresent(uid, forKey: .uid)
        try c.encodeIfPresent(gid, forKey: .gid)
        try c.encodeIfPresent(flags, forKey: .flags)
        if delete { try c.encode(true, forKey: .delete) }
        try c.encodeUnlessZero(offset, forKey: .offset)
        try c.encodeUnlessZero(length, forKey: .length)
        if !want.isEmpty { try c.encode(want, forKey: .want) }
        try c.encodeUnlessZero(cookie, forKey: .cookie)
        try c.encodeUnlessZero(verifier, forKey: .verifier)
        try c.encodeUnlessZero(budget, forKey: .budget)
    }
}

extension KeyedEncodingContainer {
    fileprivate mutating func encodeUnlessZero<T: BinaryInteger & Encodable>(_ value: T, forKey key: Key) throws {
        if value != 0 { try encode(value, forKey: key) }
    }

    fileprivate mutating func encodeUnlessEmpty(_ value: String, forKey key: Key) throws {
        if !value.isEmpty { try encode(value, forKey: key) }
    }

    fileprivate mutating func encodeUnlessEmpty(_ value: Data, forKey key: Key) throws {
        if !value.isEmpty { try encode(value, forKey: key) }
    }
}
