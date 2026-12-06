import FSKit
import Foundation
import VolumeCore

extension MotteVolume {
    /// Gives `made` to FSKit. A reclaim can retire the item between the core call and the delivery, so the
    /// recovery looks the name up, and never repeats the mutation that produced `made`.
    func deliverCreated(
        _ made: Item, name: Data, in directory: ItemID, send: (MotteItem, ItemAttributes) -> Void
    ) async throws(VolumeError) {
        var item = made
        while !registry.deliver(item, send: { send($0, item.attributes) }) {
            await Task.yield()
            item = try await core.lookup(name: name, in: directory)
        }
    }

    private func replyWithItem<Extra: Sendable, Result>(
        _ reply: @escaping @Sendable (Result?, (any Error)?) -> Void,
        name: Data,
        in directory: ItemID,
        fetch: @escaping @Sendable (VolumeCore) async throws(VolumeError) -> (item: Item, extra: Extra),
        make: @escaping @Sendable (MotteItem, ItemAttributes, Extra) -> Result?
    ) {
        Task {
            do throws(VolumeError) {
                let produced = try await fetch(core)
                try await deliverCreated(produced.item, name: name, in: directory) { object, attributes in
                    if let result = make(object, attributes, produced.extra) {
                        reply(result, nil)
                    } else {
                        reply(nil, platformError(.io))
                    }
                }
            } catch {
                reply(nil, platformError(error))
            }
        }
    }

    func lookupItem(
        named name: FSFileName,
        in directory: FSItem,
        context: FSContext,
        replyHandler reply: @escaping @Sendable (FSLookupItemResult?, (any Error)?) -> Void
    ) {
        guard let directory = try? ours(directory) else { return reply(nil, platformError(.stale)) }
        let bytes = name.data
        replyWithItem(
            reply, name: bytes, in: directory.id,
            fetch: { core throws(VolumeError) in (try await core.lookup(name: bytes, in: directory.id), ()) },
            make: { object, attributes, _ in
                FSLookupItemResult(
                    foundItem: object, itemName: FSFileName(data: bytes), itemAttributes: fsAttributes(attributes))
            })
    }

    func createItem(
        named name: FSFileName,
        type: FSItem.ItemType,
        in directory: FSItem,
        attributes newAttributes: FSItem.SetAttributesRequest,
        context: FSContext,
        replyHandler reply: @escaping @Sendable (FSCreateItemResult?, (any Error)?) -> Void
    ) {
        let kind: CreateKind
        switch type {
        case .file: kind = .file
        case .directory: kind = .directory
        case .socket: kind = .socket
        default: return reply(nil, platformError(.notSupported))
        }
        guard let directory = try? ours(directory) else { return reply(nil, platformError(.stale)) }
        do { try requireWritable() } catch { return reply(nil, error) }
        let bytes = name.data
        let mode = change(newAttributes).mode
        replyWithItem(
            reply, name: bytes, in: directory.id,
            fetch: { core throws(VolumeError) in
                let made = try await core.create(name: bytes, kind: kind, mode: mode, in: directory.id)
                return (made, try await core.attributes(of: directory.id, wanted: everyAttribute))
            },
            make: { object, attributes, parent in
                FSCreateItemResult(
                    newItem: object, newItemName: FSFileName(data: bytes), newItemAttributes: fsAttributes(attributes),
                    directoryAttributes: fsAttributes(parent), freeSpace: nil)
            })
    }

    func createSymbolicLink(
        named name: FSFileName,
        in directory: FSItem,
        attributes newAttributes: FSItem.SetAttributesRequest,
        linkContents contents: FSFileName,
        context: FSContext,
        replyHandler reply: @escaping @Sendable (FSCreateSymlinkResult?, (any Error)?) -> Void
    ) {
        guard let directory = try? ours(directory) else { return reply(nil, platformError(.stale)) }
        do { try requireWritable() } catch { return reply(nil, error) }
        let bytes = name.data
        let target = contents.data
        replyWithItem(
            reply, name: bytes, in: directory.id,
            fetch: { core throws(VolumeError) in
                let made = try await core.createSymbolicLink(name: bytes, target: target, in: directory.id)
                return (made, try await core.attributes(of: directory.id, wanted: everyAttribute))
            },
            make: { object, attributes, parent in
                FSCreateSymlinkResult(
                    newItem: object, newItemName: FSFileName(data: bytes), newItemAttributes: fsAttributes(attributes),
                    directoryAttributes: fsAttributes(parent), freeSpace: nil)
            })
    }

    func createLink(
        to item: FSItem, named name: FSFileName, in directory: FSItem, context: FSContext
    ) async throws -> FSCreateLinkResult {
        throw platformError(.notSupported)
    }

    func renameItem(
        _ item: FSItem,
        inDirectory sourceDirectory: FSItem,
        named sourceName: FSFileName,
        to destinationName: FSFileName,
        inDirectory destinationDirectory: FSItem,
        overItem: FSItem?,
        context: FSContext
    ) async throws -> FSRenameItemResult {
        try requireWritable()
        let moved = try ours(item)
        let source = try ours(sourceDirectory)
        let destination = try ours(destinationDirectory)
        let replaced = overItem.flatMap { $0 as? MotteItem }
        try await platform {
            try await core.rename(
                name: sourceName.data, in: source.id, to: destinationName.data, in: destination.id)
        }
        let sourceAttributes = try await attributes(of: source.id)
        let destinationAttributes = source.id == destination.id ? sourceAttributes : try await attributes(of: destination.id)
        var replacedAttributes: FSItem.Attributes?
        if let replaced { replacedAttributes = try? await attributes(of: replaced.id) }
        guard let result = FSRenameItemResult(
            newName: destinationName, renamedItemAttributes: try await attributes(of: moved.id),
            sourceDirectoryAttributes: sourceAttributes, destinationDirectoryAttributes: destinationAttributes,
            overItemAttributes: replacedAttributes, freeSpace: nil)
        else { throw platformError(.io) }
        return result
    }

    func removeItem(
        _ item: FSItem, named name: FSFileName, from directory: FSItem, context: FSContext
    ) async throws -> FSRemoveItemResult {
        try requireWritable()
        let item = try ours(item)
        let directory = try ours(directory)
        let kind: RemoveKind = item.kind == .directory ? .directory : .file
        try await platform { try await core.remove(name: name.data, kind: kind, from: directory.id) }
        let removed = (try? await attributes(of: item.id)) ?? FSItem.Attributes()
        guard let result = FSRemoveItemResult(
            itemAttributes: removed, directoryAttributes: try await attributes(of: directory.id), freeSpace: nil)
        else { throw platformError(.io) }
        return result
    }
}
