/// What an extended attribute must be before a set replaces it.
public enum XattrPrecondition: Sendable, Equatable {
    case none, mustCreate, mustReplace
}
