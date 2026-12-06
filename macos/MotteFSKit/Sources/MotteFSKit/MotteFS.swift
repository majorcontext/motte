import CryptoKit
import FSKit
import Foundation
import Synchronization
import VolumeCore

/// The file system of the extension. It gives one volume for each `motte://<workspace>` resource.
public final class MotteFS: FSUnaryFileSystem, FSUnaryFileSystemOperations {
    /// The Info.plist key that holds the app group identifier. A local build setting fills it.
    static let groupInfoKey = "MotteAppGroup"

    private let loaded = Mutex<VolumeCore?>(nil)

    public func probeResource(resource: FSResource) async throws -> FSProbeResult {
        guard let url = (resource as? FSGenericURLResource)?.url, url.scheme == "motte", let workspace = url.host
        else {
            return .notRecognized
        }
        return .usable(name: workspace, containerID: FSContainerIdentifier(uuid: Self.identity(of: workspace)))
    }

    public func loadResource(resource: FSResource, options: FSTaskOptions) async throws -> FSVolume {
        guard let url = (resource as? FSGenericURLResource)?.url, url.scheme == "motte", let workspace = url.host
        else {
            throw platformError(.invalid)
        }
        let transport = try Self.connect(workspace: workspace)
        let core = try await platform {
            try await VolumeCore.connect(
                transport: transport, clock: ContinuousClock(),
                configuration: .init(os: Self.productVersion, api: .v3))
        }
        loaded.withLock { $0 = core }
        containerStatus = .ready
        return MotteVolume(
            core: core, volumeID: FSVolume.Identifier(uuid: Self.identity(of: workspace)),
            name: FSFileName(string: workspace))
    }

    public func unloadResource(resource: FSResource, options: FSTaskOptions) async throws {
        let core = loaded.withLock { core -> VolumeCore? in
            defer { core = nil }
            return core
        }
        await core?.close()
    }

    private static func connect(workspace: String) throws -> UnixSocketTransport {
        guard let group = Bundle.main.object(forInfoDictionaryKey: groupInfoKey) as? String,
            let directory = FileManager.default.containerURL(forSecurityApplicationGroupIdentifier: group)
        else {
            throw platformError(.io)
        }
        let path = directory.appendingPathComponent(socketName(workspace)).path
        do {
            return try UnixSocketTransport.connect(path: path)
        } catch {
            throw platformError(.io)
        }
    }

    /// The first 8 bytes of the SHA-256 of the workspace name, as 16 lowercase hex digits.
    static func socketName(_ workspace: String) -> String {
        SHA256.hash(data: Data(workspace.utf8)).prefix(8).map { String(format: "%02x", $0) }.joined() + ".sock"
    }

    private static func identity(of workspace: String) -> UUID {
        let digest = Array(SHA256.hash(data: Data(workspace.utf8)).prefix(16))
        return UUID(uuid: (
            digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
            digest[8], digest[9], digest[10], digest[11], digest[12], digest[13], digest[14], digest[15]))
    }

    private static var productVersion: String {
        let v = ProcessInfo.processInfo.operatingSystemVersion
        return "\(v.majorVersion).\(v.minorVersion).\(v.patchVersion)"
    }
}
