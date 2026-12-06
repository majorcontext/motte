import FSKit
import Foundation
import Synchronization
import VolumeCore

/// The volume of one mount. It maps each FSKit callback to one core call.
final class MotteVolume: FSVolume {
    /// A page of a directory listing asks the daemon for this many bytes of entries.
    static let directoryBudget = 64 * 1024

    let core: VolumeCore
    let readOnly = Mutex(false)

    init(core: VolumeCore, volumeID: FSVolume.Identifier, name: FSFileName) {
        self.core = core
        super.init(volumeID: volumeID, volumeName: name)
    }

    func requireWritable() throws {
        if readOnly.withLock({ $0 }) { throw platformError(.readOnly) }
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

extension MotteVolume: FSVolume.Operations {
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

    var enableOpenUnlinkEmulation: Bool { true }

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
        await core.reclaim(try ours(item).id)
    }

    func activate(options: FSTaskOptions) async throws -> FSItem {
        readOnly.withLock { $0 = options.taskOptions.contains("--rdonly") }
        let found = try await platform { try await core.activate() }
        return MotteItem(found)
    }

    func deactivate(options: FSDeactivateOptions) async throws {
        try await platform { try await core.deactivate() }
    }

    func lookupItem(named name: FSFileName, inDirectory directory: FSItem) async throws -> (FSItem, FSFileName) {
        let directory = try ours(directory)
        let found = try await platform { try await core.lookup(name: name.data, in: directory.id) }
        return (MotteItem(found), name)
    }

    func createItem(
        named name: FSFileName,
        type: FSItem.ItemType,
        inDirectory directory: FSItem,
        attributes newAttributes: FSItem.SetAttributesRequest
    ) async throws -> (FSItem, FSFileName) {
        try requireWritable()
        let kind: CreateKind
        switch type {
        case .file: kind = .file
        case .directory: kind = .directory
        case .socket: kind = .socket
        default: throw platformError(.notSupported)
        }
        let directory = try ours(directory)
        let mode = change(newAttributes).mode
        let found = try await platform { try await core.create(name: name.data, kind: kind, mode: mode, in: directory.id) }
        return (MotteItem(found), name)
    }

    func createSymbolicLink(
        named name: FSFileName,
        inDirectory directory: FSItem,
        attributes newAttributes: FSItem.SetAttributesRequest,
        linkContents contents: FSFileName
    ) async throws -> (FSItem, FSFileName) {
        try requireWritable()
        let directory = try ours(directory)
        let found = try await platform {
            try await core.createSymbolicLink(name: name.data, target: contents.data, in: directory.id)
        }
        return (MotteItem(found), name)
    }

    func createLink(to item: FSItem, named name: FSFileName, inDirectory directory: FSItem) async throws -> FSFileName {
        throw platformError(.notSupported)
    }

    func renameItem(
        _ item: FSItem,
        inDirectory sourceDirectory: FSItem,
        named sourceName: FSFileName,
        to destinationName: FSFileName,
        inDirectory destinationDirectory: FSItem,
        overItem: FSItem?
    ) async throws -> FSFileName {
        try requireWritable()
        let source = try ours(sourceDirectory)
        let destination = try ours(destinationDirectory)
        try await platform {
            try await core.rename(name: sourceName.data, in: source.id, to: destinationName.data, in: destination.id)
        }
        return destinationName
    }

    func removeItem(_ item: FSItem, named name: FSFileName, fromDirectory directory: FSItem) async throws {
        try requireWritable()
        let item = try ours(item)
        let directory = try ours(directory)
        let kind: RemoveKind = item.kind == .directory ? .directory : .file
        try await platform { try await core.remove(name: name.data, kind: kind, from: directory.id) }
    }

    func attributes(_ desired: FSItem.GetAttributesRequest, of item: FSItem) async throws -> FSItem.Attributes {
        let item = try ours(item)
        let names = wanted(desired)
        return fsAttributes(try await platform { try await core.attributes(of: item.id, wanted: names) })
    }

    func setAttributes(_ newAttributes: FSItem.SetAttributesRequest, on item: FSItem) async throws -> FSItem.Attributes {
        try requireWritable()
        let item = try ours(item)
        let requested = change(newAttributes)
        let result = try await platform { try await core.setAttributes(requested, on: item.id) }
        newAttributes.consumedAttributes = fsAttributes(result.consumed)
        return fsAttributes(result.attributes)
    }

    func enumerateDirectory(
        _ directory: FSItem,
        startingAt cookie: FSDirectoryCookie,
        verifier: FSDirectoryVerifier,
        attributes: FSItem.GetAttributesRequest?,
        packer: FSDirectoryEntryPacker
    ) async throws -> FSDirectoryVerifier {
        let directory = try ours(directory)
        let names = wanted(attributes)
        let verifier = try await platform {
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
        return FSDirectoryVerifier(rawValue: verifier)
    }

    func readSymbolicLink(_ item: FSItem) async throws -> FSFileName {
        let item = try ours(item)
        return FSFileName(data: try await platform { try await core.readSymbolicLink(item.id) })
    }
}

extension MotteVolume: FSVolume.OpenCloseOperations {
    func openItem(_ item: FSItem, modes: FSVolume.OpenModes) async throws {
        if modes.contains(.write) { try requireWritable() }
        let item = try ours(item)
        guard item.kind != .directory else { return }
        try await platform { try await core.open(item.id, flags: posixAccessMode(modes)) }
    }

    func closeItem(_ item: FSItem, modes: FSVolume.OpenModes) async throws {
        let item = try ours(item)
        guard item.kind != .directory else { return }
        try await platform { try await core.close(item.id) }
    }
}

extension MotteVolume: FSVolume.ReadWriteOperations {
    func read(from item: FSItem, at offset: off_t, length: Int, into buffer: FSMutableFileDataBuffer) async throws -> Int {
        let item = try ours(item)
        let wanted = min(length, buffer.length)
        let data = try await platform { try await core.read(from: item.id, offset: Int64(offset), length: wanted) }
        return buffer.withUnsafeMutableBytes { destination in
            data.copyBytes(to: destination, count: min(data.count, destination.count))
        }
    }

    func write(contents: Data, to item: FSItem, at offset: off_t) async throws -> Int {
        try requireWritable()
        let item = try ours(item)
        return try await platform { try await core.write(contents, to: item.id, offset: Int64(offset)) }
    }
}

extension MotteVolume: FSVolume.XattrOperations {
    func supportedXattrNames(for item: FSItem) -> [FSFileName] {
        Self.xattrNames.map { FSFileName(string: $0) }
    }

    func xattr(named name: FSFileName, of item: FSItem) async throws -> Data {
        let item = try ours(item)
        return try await platform { try await core.extendedAttribute(named: name.data, of: item.id) }
    }

    func setXattr(named name: FSFileName, to value: Data?, on item: FSItem, policy: FSVolume.SetXattrPolicy) async throws {
        try requireWritable()
        let item = try ours(item)
        try await platform {
            switch (policy, value) {
            case (.delete, _), (_, nil):
                try await core.removeExtendedAttribute(named: name.data, from: item.id)
            case (.mustCreate, let value?):
                try await core.setExtendedAttribute(named: name.data, to: value, on: item.id, requiring: .mustCreate)
            case (.mustReplace, let value?):
                try await core.setExtendedAttribute(named: name.data, to: value, on: item.id, requiring: .mustReplace)
            case (_, let value?):
                try await core.setExtendedAttribute(named: name.data, to: value, on: item.id, requiring: .none)
            }
        }
    }

    func xattrs(of item: FSItem) async throws -> [FSFileName] {
        let item = try ours(item)
        return try await platform { try await core.extendedAttributeNames(of: item.id) }.map { FSFileName(data: $0) }
    }

    private static let xattrNames = [
        "com.apple.provenance", "com.apple.quarantine", "com.apple.FinderInfo", "com.apple.ResourceFork",
        "com.apple.lastuseddate#PS", "com.apple.macl", "com.apple.TextEncoding",
        "com.apple.metadata:kMDItemWhereFroms", "com.apple.metadata:_kMDItemUserTags",
        "com.apple.metadata:kMDItemDownloadedDate", "com.apple.metadata:kMDItemFinderComment",
        "com.apple.metadata:kMDItemIsScreenCapture", "com.apple.metadata:kMDItemScreenCaptureType",
        "com.apple.metadata:kMDItemScreenCaptureGlobalRect", "com.apple.metadata:kMDItemOMUserTags",
        "com.apple.diskimages.fsck", "com.apple.diskimages.recentcksum", "user.xdg.origin.url",
        "user.xdg.referrer.url", "user.mime_type", "user.comment",
    ]
}
