public enum MotteKeyError: Error, Equatable, CustomStringConvertible {
    case usage(String)
    case invalid(String)
    case noKey(String)

    public var description: String {
        switch self {
        case .usage(let m), .invalid(let m), .noKey(let m): return m
        }
    }

    /// 3 tells a caller that the machine has no key, so that it may use another credential. Any other error is 2.
    public var exitCode: Int32 {
        if case .noKey = self { return 3 }
        return 2
    }
}
