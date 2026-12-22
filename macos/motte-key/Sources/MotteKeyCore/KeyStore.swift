import Foundation

/// The directory of the key blob and config.json.
public struct KeyStore: Sendable {
    public let directory: URL

    public init(directory: URL) { self.directory = directory }

    public var keyFile: URL { directory.appendingPathComponent("key") }
    public var configFile: URL { directory.appendingPathComponent("config.json") }

    public func loadKey() throws -> Data {
        // lstat, not fileExists, which also reports a file in an unreadable directory as absent.
        var info = stat()
        if lstat(keyFile.path, &info) != 0, errno == ENOENT {
            throw MotteKeyError.noKey("no key at \(keyFile.path): run `motte-key init`")
        }
        guard let data = FileManager.default.contents(atPath: keyFile.path), !data.isEmpty else {
            throw MotteKeyError.invalid("the key at \(keyFile.path) is unreadable or empty")
        }
        return data
    }

    public func loadConfig() throws -> HelperConfig {
        guard let data = FileManager.default.contents(atPath: configFile.path) else { return .empty }
        return try HelperConfig.parse(data)
    }

    /// Writes the key as a new file of mode 0600 in a directory of mode 0700. The write is atomic: a reader sees the old
    /// key or the whole new key. Without `replace`, an existing key stays and the call fails.
    public func saveKey(_ blob: Data, replace: Bool) throws {
        var isDirectory: ObjCBool = false
        if !FileManager.default.fileExists(atPath: directory.path, isDirectory: &isDirectory) {
            try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true, attributes: [.posixPermissions: 0o700])
        } else if !isDirectory.boolValue {
            throw MotteKeyError.invalid("\(directory.path) is not a directory")
        }
        let temp = directory.appendingPathComponent(".key.\(UUID().uuidString)")
        let fd = open(temp.path, O_WRONLY | O_CREAT | O_EXCL, 0o600)
        guard fd >= 0 else { throw MotteKeyError.invalid("cannot write \(temp.path)") }
        defer { unlink(temp.path) }
        let handle = FileHandle(fileDescriptor: fd, closeOnDealloc: true)
        try handle.write(contentsOf: blob)
        try handle.synchronize()
        try handle.close()
        let done = replace ? rename(temp.path, keyFile.path) : link(temp.path, keyFile.path)
        guard done == 0 else {
            let reason = errno
            if !replace, reason == EEXIST { throw MotteKeyError.invalid("\(keyFile.path) exists: use --force to replace it") }
            throw MotteKeyError.invalid("cannot write \(keyFile.path): \(String(cString: strerror(reason)))")
        }
    }
}
