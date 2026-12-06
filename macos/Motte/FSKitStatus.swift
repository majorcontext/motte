import AppKit
import FSKit

struct FSKitStatusSource: ExtensionStatusSource {
    func isEnabled(bundleID: String) async throws -> Bool? {
        let modules = try await FSClient.shared.installedExtensions
        return modules.first { $0.bundleIdentifier == bundleID }?.isEnabled
    }
}

enum ExtensionSettings {
    static let loginItemsURL = URL(string: "x-apple.systempreferences:com.apple.LoginItems-Settings.extension")!

    static var needsInfoButtonHint: Bool {
        if #available(macOS 27.0, *) { false } else { true }
    }

    @MainActor
    static func open() -> Bool {
        if #available(macOS 27.0, *) {
            return FSClient.shared.openFileSystemExtensionsSettings()
        }
        return NSWorkspace.shared.open(loginItemsURL)
    }
}
