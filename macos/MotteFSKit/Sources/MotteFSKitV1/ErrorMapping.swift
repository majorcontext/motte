import FSKit
import Foundation
import VolumeCore

/// The one place where a core error becomes a platform error.
func platformError(_ error: VolumeError) -> any Error {
    switch error {
    case .badCookie: return FSError(.invalidDirectoryCookie)
    case .noEntry: return posix(.ENOENT)
    case .exists: return posix(.EEXIST)
    case .notDirectory: return posix(.ENOTDIR)
    case .isDirectory: return posix(.EISDIR)
    case .notEmpty: return posix(.ENOTEMPTY)
    case .invalid: return posix(.EINVAL)
    case .accessDenied: return posix(.EACCES)
    case .notPermitted: return posix(.EPERM)
    case .readOnly: return posix(.EROFS)
    case .fileTooLarge: return posix(.EFBIG)
    case .noSpace: return posix(.ENOSPC)
    case .nameTooLong: return posix(.ENAMETOOLONG)
    case .notSupported: return posix(.ENOTSUP)
    case .noAttribute: return posix(.ENOATTR)
    case .io: return posix(.EIO)
    case .busy: return posix(.EBUSY)
    case .stale: return posix(.ESTALE)
    }
}

private func posix(_ code: POSIXErrorCode) -> any Error {
    NSError(domain: NSPOSIXErrorDomain, code: Int(code.rawValue))
}

/// Runs a core call and throws its failure as a platform error. A closure that calls the core throws only
/// `VolumeError`, but Swift types the closure as `any Error`.
func platform<T>(_ body: () async throws -> T) async throws -> T {
    do {
        return try await body()
    } catch let error as VolumeError {
        throw platformError(error)
    }
}
