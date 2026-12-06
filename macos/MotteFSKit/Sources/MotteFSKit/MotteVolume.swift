import FSKit
import Foundation
import Synchronization
import VolumeCore

/// The volume of one mount. It maps each FSKit callback to one core call.
final class MotteVolume: FSVolume, @unchecked Sendable {
    /// A page of a directory listing asks the daemon for this many bytes of entries.
    static let directoryBudget = 64 * 1024

    let core: VolumeCore
    let registry = ItemRegistry()
    let readOnly = Mutex(false)

    init(core: VolumeCore, volumeID: FSVolume.Identifier, name: FSFileName) {
        self.core = core
        super.init(volumeID: volumeID, volumeName: name)
    }

    func requireWritable() throws {
        if readOnly.withLock({ $0 }) { throw platformError(.readOnly) }
    }

    /// Every attribute of an item, as the result classes of FSKit ask.
    func attributes(of item: ItemID) async throws -> FSItem.Attributes {
        fsAttributes(try await platform { try await core.attributes(of: item, wanted: everyAttribute) })
    }
}

extension MotteVolume: FSVolume.PathConfOperations {
    var maximumLinkCount: Int { 1 }
    var maximumNameLength: Int { 255 }
    var restrictsOwnershipChanges: Bool { false }
    var truncatesLongNames: Bool { false }
    var maximumXattrSize: Int { 65536 }
    var maximumFileSize: UInt64 { 256 << 20 }
}

extension MotteVolume: FSVolume.Handler {
    var supportedVolumeCapabilities: FSVolume.SupportedCapabilities {
        let capabilities = FSVolume.SupportedCapabilities()
        capabilities.supportsSymbolicLinks = true
        capabilities.supports64BitObjectIDs = true
        capabilities.supportsHiddenFiles = true
        capabilities.doesNotSupportVolumeSizes = true
        capabilities.caseFormat = .sensitive
        return capabilities
    }

    var volumeStatistics: FSStatFSResult {
        FSStatFSResult(fileSystemTypeName: "motte")
    }

    func mount(options: FSTaskOptions) async throws {
        try await platform { try await core.mounted() }
    }

    func unmount() async {
        try? await core.unmounted()
    }

    func synchronize(flags: FSSyncFlags) async throws {
        try await platform { try await core.sync() }
    }

    func reclaimItem(_ item: FSItem) async throws {
        guard let item = item as? MotteItem, let retired = registry.reclaim(item, in: core) else { return }
        await core.forget(retired)
    }

    func activateVolume(options: FSTaskOptions) async throws -> FSActivateResult {
        readOnly.withLock { $0 = options.taskOptions.contains("--rdonly") }
        let found = try await platform { try await core.activate() }
        guard let result = FSActivateResult(rootItem: registry.root(found)) else { throw platformError(.io) }
        return result
    }

    func deactivateVolume(options: FSDeactivateOptions) async throws {
        try await platform { try await core.deactivate() }
    }

    func attributes(
        _ desired: FSItem.GetAttributesRequest, of item: FSItem, context: FSContext
    ) async throws -> FSGetAttributesResult {
        let item = try ours(item)
        let names = wanted(desired)
        let attributes = fsAttributes(try await platform { try await core.attributes(of: item.id, wanted: names) })
        guard let result = FSGetAttributesResult(attributes: attributes) else { throw platformError(.io) }
        return result
    }

    func setAttributes(
        _ newAttributes: FSItem.SetAttributesRequest, on item: FSItem, context: FSContext
    ) async throws -> FSSetAttributesResult {
        try requireWritable()
        let item = try ours(item)
        let requested = change(newAttributes)
        let changed = try await platform { try await core.setAttributes(requested, on: item.id) }
        newAttributes.consumedAttributes = fsAttributes(changed.consumed)
        guard let result = FSSetAttributesResult(attributes: fsAttributes(changed.attributes), freeSpace: nil) else {
            throw platformError(.io)
        }
        return result
    }

    func enumerateDirectory(
        _ directory: FSItem,
        startingAt cookie: FSDirectoryCookie,
        verifier: FSDirectoryVerifier,
        attributes: FSItem.GetAttributesRequest?,
        packer: FSDirectoryEntryPacker,
        context: FSContext
    ) async throws -> FSEnumerateDirectoryResult {
        let directory = try ours(directory)
        let names = wanted(attributes)
        let current = try await platform {
            try await core.enumerateDirectory(
                directory.id, cookie: cookie.rawValue, verifier: verifier.rawValue,
                budget: Self.directoryBudget, wanted: names
            ) { entry in
                packer.packEntry(
                    name: FSFileName(data: entry.name), itemType: itemType(entry.kind),
                    itemID: FSItem.Identifier(rawValue: entry.fileID) ?? .invalid,
                    nextCookie: FSDirectoryCookie(rawValue: entry.cookie),
                    attributes: entry.attributes.map(fsAttributes))
            }
        }
        guard let result = FSEnumerateDirectoryResult(verifier: current) else {
            throw platformError(.io)
        }
        return result
    }

    func readSymbolicLink(_ item: FSItem, context: FSContext) async throws -> FSReadSymlinkResult {
        let item = try ours(item)
        let target = try await platform { try await core.readSymbolicLink(item.id) }
        guard let result = FSReadSymlinkResult(
            contents: FSFileName(data: target), symlinkAttributes: try await attributes(of: item.id))
        else { throw platformError(.io) }
        return result
    }
}
