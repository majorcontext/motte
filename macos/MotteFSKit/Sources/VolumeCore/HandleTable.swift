/// Maps the item ids that the adapter holds to daemon handles. A handle that the table does not hold is stale.
struct HandleTable {
    private var handles: [ItemID: UInt64] = [:]
    private var nextID: UInt64 = 1
    private(set) var root: ItemID?
    private var rootHandle: UInt64?

    mutating func insert(_ handle: UInt64) -> ItemID {
        let id = ItemID(rawValue: nextID)
        nextID += 1
        handles[id] = handle
        return id
    }

    /// The root keeps one id for the life of the connection, because the daemon holds it.
    mutating func insertRoot(_ handle: UInt64) -> ItemID {
        if let root, rootHandle == handle { return root }
        let id = insert(handle)
        root = id
        rootHandle = handle
        return id
    }

    func handle(for id: ItemID) throws(VolumeError) -> UInt64 {
        guard let handle = handles[id] else { throw .stale }
        return handle
    }

    /// Returns the handle to forget, or nil when the id is unknown or is the root.
    mutating func remove(_ id: ItemID) -> UInt64? {
        guard id != root, let handle = handles.removeValue(forKey: id) else { return nil }
        return handle
    }

    mutating func removeAll() {
        handles.removeAll()
        root = nil
        rootHandle = nil
    }
}
