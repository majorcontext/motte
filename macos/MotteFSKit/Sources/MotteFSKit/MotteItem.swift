import FSKit
import Synchronization
import VolumeCore

/// The platform object for one daemon handle. Every property is immutable, so the object is safe to share.
final class MotteItem: FSItem, @unchecked Sendable {
    let id: ItemID
    let kind: ItemKind

    init(_ item: Item) {
        id = item.id
        kind = item.attributes.kind ?? .file
        super.init()
    }
}

/// The item that FSKit handed back, as one of ours. Any other object is a stale or foreign handle.
func ours(_ item: FSItem) throws -> MotteItem {
    guard let item = item as? MotteItem else { throw platformError(.stale) }
    return item
}

/// The one item object of each id. FSKit counts the times that it gets an item, so a lookup of a known file
/// must hand back the same object.
final class ItemRegistry: Sendable {
    private let objects = Mutex<[ItemID: MotteItem]>([:])

    /// The object of the root, made once.
    func root(_ item: Item) -> MotteItem {
        objects.withLock { objects in
            if let known = objects[item.id] { return known }
            let made = MotteItem(item)
            objects[item.id] = made
            return made
        }
    }

    /// Runs `send` with the object of `found` while the lock of `reclaim` is held, so that no reclaim runs
    /// between the choice of the object and its arrival in FSKit. Returns false when a reclaim retired the
    /// id first; the caller then looks the file up again.
    func deliver(_ found: Item, send: (MotteItem) -> Void) -> Bool {
        objects.withLock { objects in
            if let known = objects[found.id] {
                send(known)
                return true
            }
            guard found.isNew else { return false }
            let made = MotteItem(found)
            objects[found.id] = made
            send(made)
            return true
        }
    }

    /// Retires the item when FSKit allows it, and returns the handle that the daemon must forget.
    func reclaim(_ item: MotteItem, in core: VolumeCore) -> VolumeCore.RetiredHandle? {
        objects.withLock { objects in
            guard objects[item.id] === item else { return nil }
            var retired: VolumeCore.RetiredHandle?
            if item.tryReclaim({ retired = core.retire(item.id) }) { objects[item.id] = nil }
            return retired
        }
    }
}
