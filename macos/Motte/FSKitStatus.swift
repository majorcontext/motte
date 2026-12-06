import FSKit
import os

struct FSKitStatusSource: ExtensionStatusSource {
    func isEnabled(bundleID: String) async throws -> Bool? {
        let modules = try await FSClient.shared.installedExtensions
        return modules.first { $0.bundleIdentifier == bundleID }?.isEnabled
    }
}

enum ExtensionSettings {
    @MainActor
    static func open() -> Bool {
        FSClient.shared.openFileSystemExtensionsSettings()
    }
}

enum GroupContainer {
    @discardableResult
    static func create() -> Bool {
        guard let group = Bundle.main.object(forInfoDictionaryKey: "MotteAppGroup") as? String,
              FileManager.default.containerURL(forSecurityApplicationGroupIdentifier: group) != nil
        else {
            Logger(subsystem: "com.majorcontext.motte", category: "setup").error("app group container is unavailable")
            return false
        }
        return true
    }
}
