import FSKit
import MotteFSKit

@main
struct MotteFSExtension: UnaryFileSystemExtension {
    let fileSystem = MotteFS()
}
