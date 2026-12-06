import Darwin
import FSKit

func posixAccessMode(_ modes: FSVolume.OpenModes) -> UInt32 {
    switch (modes.contains(.read), modes.contains(.write)) {
    case (true, true): UInt32(O_RDWR)
    case (false, true): UInt32(O_WRONLY)
    default: UInt32(O_RDONLY)
    }
}
