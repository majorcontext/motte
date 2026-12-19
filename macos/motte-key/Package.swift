// swift-tools-version: 6.0
import PackageDescription

let strict: [SwiftSetting] = [
    .swiftLanguageMode(.v6),
    .enableUpcomingFeature("ExistentialAny"),
    .enableUpcomingFeature("NonisolatedNonsendingByDefault"),
    .unsafeFlags(["-warnings-as-errors"]),
]

let package = Package(
    name: "motte-key",
    platforms: [.macOS("26.0")],
    products: [.executable(name: "motte-key", targets: ["motte-key"])],
    targets: [
        .target(name: "MotteKeyCore", swiftSettings: strict),
        .executableTarget(name: "motte-key", dependencies: ["MotteKeyCore"], swiftSettings: strict),
        .testTarget(name: "MotteKeyCoreTests", dependencies: ["MotteKeyCore"], swiftSettings: strict),
    ]
)
