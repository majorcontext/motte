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
    platforms: [.macOS(.v26)],
    products: [
        .library(name: "FSKitWire", targets: ["FSKitWire"]),
        .library(name: "VolumeCore", targets: ["VolumeCore"]),
        .library(name: "MotteFSKitV1", targets: ["MotteFSKitV1"]),
    ],
    targets: [
        .target(name: "FSKitWire", swiftSettings: strict),
        .target(name: "VolumeCore", dependencies: ["FSKitWire"], swiftSettings: strict),
        .target(
            name: "MotteFSKitV1",
            dependencies: ["VolumeCore", "FSKitWire"],
            swiftSettings: [
                .swiftLanguageMode(.v6),
                .enableUpcomingFeature("ExistentialAny"),
                .enableUpcomingFeature("NonisolatedNonsendingByDefault"),
            ]
        ),
        .testTarget(name: "FSKitWireTests", dependencies: ["FSKitWire"], swiftSettings: strict),
        .testTarget(name: "MotteFSKitV1Tests", dependencies: ["MotteFSKitV1", "VolumeCore"]),
        .testTarget(name: "VolumeCoreTests", dependencies: ["VolumeCore", "FSKitWire"], swiftSettings: strict),
    ]
)
