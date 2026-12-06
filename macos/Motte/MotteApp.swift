import SwiftUI

@main
struct MotteApp: App {
    @State private var model = SetupModel(
        source: FSKitStatusSource(),
        guide: GuidePanelController(),
        bundleID: Self.extensionBundleID,
        openSettings: ExtensionSettings.open,
        hasGroupContainer: GroupContainer.create()
    )

    var body: some Scene {
        Window("Motte", id: "setup") {
            SetupView(model: model)
        }
        .windowResizability(.contentSize)
    }

    private static var extensionBundleID: String {
        let appex = Bundle.main.bundleURL.appending(path: "Contents/Extensions/MotteFS.appex")
        return Bundle(url: appex)?.bundleIdentifier ?? (Bundle.main.bundleIdentifier ?? "") + ".fs"
    }
}
