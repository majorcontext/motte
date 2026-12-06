// swift-tools-version: 6.2
import PackageDescription

let strict: [SwiftSetting] = [
    .swiftLanguageMode(.v6),
    .enableUpcomingFeature("ExistentialAny"),
    .enableUpcomingFeature("NonisolatedNonsendingByDefault"),
    .treatAllWarnings(as: .error),
]

let package = Package(
    name: "MotteFSKit",
    platforms: [.macOS("27.0")],
    products: [
        .library(name: "FSKitWire", targets: ["FSKitWire"]),
        .library(name: "VolumeCore", targets: ["VolumeCore"]),
        .library(name: "MotteFSKit", targets: ["MotteFSKit"]),
    ],
    targets: [
        .target(name: "FSKitWire", swiftSettings: strict),
        .target(name: "VolumeCore", dependencies: ["FSKitWire"], swiftSettings: strict),
        .target(name: "MotteFSKit", dependencies: ["VolumeCore", "FSKitWire"], swiftSettings: strict),
        .testTarget(name: "FSKitWireTests", dependencies: ["FSKitWire"], swiftSettings: strict),
        .testTarget(name: "MotteFSKitTests", dependencies: ["MotteFSKit", "VolumeCore"], swiftSettings: strict),
        .testTarget(name: "VolumeCoreTests", dependencies: ["VolumeCore", "FSKitWire"], swiftSettings: strict),
    ]
)
