import FSKit
import VolumeCore

/// The platform object for one daemon handle. It holds the item id and the item's type, which a node keeps for
/// its life.
final class MotteItem: FSItem {
    let id: ItemID
    let kind: ItemKind

    init(_ item: Item) {
        id = item.id
        kind = item.attributes.kind ?? .file
        super.init()
    }

    init(id: ItemID, kind: ItemKind) {
        self.id = id
        self.kind = kind
        super.init()
    }
}

/// The item that FSKit handed back, as one of ours. Any other object is a stale or foreign handle.
func ours(_ item: FSItem) throws -> MotteItem {
    guard let item = item as? MotteItem else { throw platformError(.stale) }
    return item
}
