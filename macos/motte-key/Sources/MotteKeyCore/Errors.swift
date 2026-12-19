public enum MotteKeyError: Error, Equatable, CustomStringConvertible {
    case usage(String)
    case invalid(String)

    public var description: String {
        switch self {
        case .usage(let m), .invalid(let m): return m
        }
    }
}
