import FSKitWire

extension Timestamp {
    init(_ wire: WireTime) {
        self.init(seconds: wire.seconds, nanoseconds: wire.nanoseconds)
    }

    var wire: WireTime {
        WireTime(seconds: seconds, nanoseconds: nanoseconds)
    }
}

extension ItemKind {
    init(_ wire: WireItemType) {
        switch wire {
        case .file: self = .file
        case .dir: self = .directory
        case .symlink: self = .symlink
        case .socket: self = .socket
        }
    }
}

extension ItemAttributes {
    init(_ wire: WireAttr) {
        self.init()
        fileID = wire.ino
        kind = wire.type.map(ItemKind.init)
        mode = wire.mode
        linkCount = wire.nlink
        uid = wire.uid
        gid = wire.gid
        size = wire.size
        allocatedSize = wire.alloc
        accessTime = wire.atime.map(Timestamp.init)
        modifyTime = wire.mtime.map(Timestamp.init)
        changeTime = wire.ctime.map(Timestamp.init)
        birthTime = wire.btime.map(Timestamp.init)
        flags = wire.flags
        parentID = wire.parent
    }
}
