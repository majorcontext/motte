import FSKit
import Foundation
import VolumeCore

extension MotteVolume: FSVolume.DataCacheHandler {
    func open(
        _ item: FSItem, modes: FSVolume.OpenModes, cacheMode: FSVolume.DataCacheMode, context: FSContext
    ) async throws -> FSOpenItemResult {
        if modes.contains(.write) { try requireWritable() }
        let item = try ours(item)
        if item.kind != .directory {
            try await platform { try await core.open(item.id, flags: posixAccessMode(modes)) }
        }
        return FSOpenItemResult(grantedCoherency: item.kind == .directory ? .noCache : coherency(for: cacheMode))
    }

    func close(_ item: FSItem, context: FSContext) async {
        guard let item = item as? MotteItem, item.kind != .directory else { return }
        try? await core.close(item.id)
    }

    func upgrade(_ item: FSItem, cacheMode: FSVolume.DataCacheMode, context: FSContext) async throws -> FSUpgradeItemResult {
        FSUpgradeItemResult(grantedCoherency: coherency(for: cacheMode))
    }
}

extension MotteVolume: FSVolume.ReadWriteHandler {
    func read(
        from item: FSItem, at offset: off_t, length: Int, into buffer: FSMutableFileDataBuffer
    ) async throws -> FSReadFileResult {
        let item = try ours(item)
        let wanted = min(length, buffer.length)
        let data = try await platform { try await core.read(from: item.id, offset: Int64(offset), length: wanted) }
        let count = buffer.withUnsafeMutableBytes { destination in
            data.copyBytes(to: destination, count: min(data.count, destination.count))
        }
        guard let result = FSReadFileResult(bytesRead: count, itemAttributes: try await attributes(of: item.id)) else {
            throw platformError(.io)
        }
        return result
    }

    func write(contents: Data, to item: FSItem, at offset: off_t) async throws -> FSWriteFileResult {
        try requireWritable()
        let item = try ours(item)
        let written = try await platform { try await core.write(contents, to: item.id, offset: Int64(offset)) }
        guard let result = FSWriteFileResult(
            bytesWritten: written, itemAttributes: try await attributes(of: item.id), freeSpace: nil)
        else { throw platformError(.io) }
        return result
    }
}

extension MotteVolume: FSVolume.XattrHandler {
    func xattr(named name: FSFileName, of item: FSItem, context: FSContext) async throws -> FSGetXattrResult {
        let item = try ours(item)
        let value = try await platform { try await core.extendedAttribute(named: name.data, of: item.id) }
        guard let result = FSGetXattrResult(xattrValue: value) else { throw platformError(.io) }
        return result
    }

    func setXattr(
        named name: FSFileName, to value: Data?, on item: FSItem, policy: FSVolume.SetXattrPolicy, context: FSContext
    ) async throws -> FSSetXattrResult {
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
        guard let result = FSSetXattrResult(freeSpace: nil) else { throw platformError(.io) }
        return result
    }

    func xattrs(of item: FSItem, context: FSContext) async throws -> FSListXattrsResult {
        let item = try ours(item)
        let names = try await platform { try await core.extendedAttributeNames(of: item.id) }
        guard let result = FSListXattrsResult(xattrNames: names.map { FSFileName(data: $0) }) else {
            throw platformError(.io)
        }
        return result
    }
}
