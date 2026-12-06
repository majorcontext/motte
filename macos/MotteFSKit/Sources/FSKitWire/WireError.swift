/// The `err` names of an answer. The list is closed.
public enum WireError: String, Codable, Sendable, CaseIterable {
    case ENOENT, EEXIST, ENOTDIR, EISDIR, ENOTEMPTY, EINVAL, EACCES, EPERM, EROFS, EFBIG, ENOSPC
    case ENAMETOOLONG, ENOTSUP, ENODATA, EIO, EBUSY, ESTALE, EBADCOOKIE
}
