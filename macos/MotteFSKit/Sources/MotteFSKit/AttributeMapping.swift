import FSKit
import Foundation
import VolumeCore

private let attributeNames: [(FSItem.Attribute, AttributeName)] = [
    (.type, .kind), (.mode, .mode), (.linkCount, .linkCount), (.uid, .uid), (.gid, .gid), (.flags, .flags),
    (.size, .size), (.allocSize, .allocatedSize), (.fileID, .fileID), (.parentID, .parentID),
    (.accessTime, .accessTime), (.modifyTime, .modifyTime), (.changeTime, .changeTime), (.birthTime, .birthTime),
]

/// The attributes that FSKit asks for, as core names.
func wanted(_ request: FSItem.GetAttributesRequest?) -> Set<AttributeName> {
    guard let request else { return [] }
    return Set(attributeNames.filter { request.isAttributeWanted($0.0) }.map(\.1))
}

let everyAttribute = Set(AttributeName.allCases)

func fsAttributes(_ consumed: Set<AttributeName>) -> FSItem.Attribute {
    attributeNames.filter { consumed.contains($0.1) }.reduce(into: []) { $0.insert($1.0) }
}

func itemType(_ kind: ItemKind) -> FSItem.ItemType {
    switch kind {
    case .file: .file
    case .directory: .directory
    case .symlink: .symlink
    case .socket: .socket
    }
}

private func timespec(_ time: Timestamp) -> timespec {
    Darwin.timespec(tv_sec: Int(time.seconds), tv_nsec: Int(time.nanoseconds))
}

private func timestamp(_ spec: timespec) -> Timestamp {
    Timestamp(seconds: Int64(spec.tv_sec), nanoseconds: Int64(spec.tv_nsec))
}

/// Every attribute that the daemon answered is set. The volume supports every xattr name, so limited support is off.
func fsAttributes(_ attributes: ItemAttributes) -> FSItem.Attributes {
    let out = FSItem.Attributes()
    if let kind = attributes.kind { out.type = itemType(kind) }
    if let mode = attributes.mode { out.mode = mode }
    if let linkCount = attributes.linkCount { out.linkCount = linkCount }
    if let uid = attributes.uid { out.uid = uid }
    if let gid = attributes.gid { out.gid = gid }
    if let flags = attributes.flags { out.flags = flags }
    if let size = attributes.size { out.size = size }
    if let allocated = attributes.allocatedSize { out.allocSize = allocated }
    if let fileID = attributes.fileID, let id = FSItem.Identifier(rawValue: fileID) { out.fileID = id }
    if let parent = attributes.parentID, let id = FSItem.Identifier(rawValue: parent) { out.parentID = id }
    if let time = attributes.accessTime { out.accessTime = timespec(time) }
    if let time = attributes.modifyTime { out.modifyTime = timespec(time) }
    if let time = attributes.changeTime { out.changeTime = timespec(time) }
    if let time = attributes.birthTime { out.birthTime = timespec(time) }
    out.supportsLimitedXAttrs = false
    return out
}

/// The attributes of a set request that the caller marked valid.
func change(_ request: FSItem.SetAttributesRequest) -> AttributeChange {
    var change = AttributeChange()
    if request.isValid(.mode) { change.mode = request.mode & 0o7777 }
    if request.isValid(.size) { change.size = Int64(clamping: request.size) }
    if request.isValid(.accessTime) { change.accessTime = timestamp(request.accessTime) }
    if request.isValid(.modifyTime) { change.modifyTime = timestamp(request.modifyTime) }
    if request.isValid(.uid) { change.uid = request.uid }
    if request.isValid(.gid) { change.gid = request.gid }
    if request.isValid(.flags) { change.flags = request.flags }
    return change
}
