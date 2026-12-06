import FSKitWire

/// The closed set of failures of a volume operation. Each case has one wire name.
public enum VolumeError: Error, Sendable, Equatable, CaseIterable {
    case noEntry, exists, notDirectory, isDirectory, notEmpty, invalid, accessDenied, notPermitted
    case readOnly, fileTooLarge, noSpace, nameTooLong, notSupported, noAttribute
    /// Also the failure of a lost connection, a missed deadline and an answer the core cannot read.
    case io
    case busy, stale, badCookie

    init(_ wire: WireError) {
        switch wire {
        case .ENOENT: self = .noEntry
        case .EEXIST: self = .exists
        case .ENOTDIR: self = .notDirectory
        case .EISDIR: self = .isDirectory
        case .ENOTEMPTY: self = .notEmpty
        case .EINVAL: self = .invalid
        case .EACCES: self = .accessDenied
        case .EPERM: self = .notPermitted
        case .EROFS: self = .readOnly
        case .EFBIG: self = .fileTooLarge
        case .ENOSPC: self = .noSpace
        case .ENAMETOOLONG: self = .nameTooLong
        case .ENOTSUP: self = .notSupported
        case .ENODATA: self = .noAttribute
        case .EIO: self = .io
        case .EBUSY: self = .busy
        case .ESTALE: self = .stale
        case .EBADCOOKIE: self = .badCookie
        }
    }
}
