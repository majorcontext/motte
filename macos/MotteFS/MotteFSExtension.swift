import FSKit
import MotteFSKitV1

@main
struct MotteFSExtension: UnaryFileSystemExtension {
    let fileSystem = MotteFS()
}
