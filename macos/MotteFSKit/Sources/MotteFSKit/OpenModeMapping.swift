import Darwin
import FSKit

func posixAccessMode(_ modes: FSVolume.OpenModes) -> UInt32 {
    switch (modes.contains(.read), modes.contains(.write)) {
    case (true, true): UInt32(O_RDWR)
    case (false, true): UInt32(O_WRONLY)
    default: UInt32(O_RDONLY)
    }
}

/// What the kernel may cache for an open, at most. A writable open is written through, so that every write
/// reaches the daemon with the call.
func coherency(for mode: FSVolume.DataCacheMode) -> FSVolume.KernelCacheCoherencyType {
    switch mode {
    case .none: .noCache
    case .readWithCache: .readCache
    case .readWriteWithCache: .writeThrough
    @unknown default: .noCache
    }
}
