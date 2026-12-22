import Foundation

public struct DelegateArguments: Equatable, Sendable {
    public var agentKey: String
    public var repos: [String]
    public var scopes: [String]
    public var ttl: Int64
    public var label: String
    public var principal: String
}

public enum Command: Equatable, Sendable {
    case initKey(force: Bool)
    case publicKey
    case sign(context: String)
    case delegate(DelegateArguments)
    case credentialGet
    case credentialIgnored

    public static let usage = """
        usage:
          motte-key init [--force]
          motte-key pub
          motte-key sign --context C
          motte-key delegate --agent-key FILE|- --repo R... --scope S... --ttl D --label L --principal P
          motte-key git-credential get|store|erase
        """

    public static func parse(_ args: [String]) throws -> Command {
        guard let name = args.first else { throw MotteKeyError.usage(usage) }
        var flags = Flags(Array(args.dropFirst()))
        switch name {
        case "init":
            let force = flags.switch("--force")
            try flags.finish()
            return .initKey(force: force)
        case "pub":
            try flags.finish()
            return .publicKey
        case "sign":
            let context = try flags.value("--context")
            try flags.finish()
            return .sign(context: context)
        case "delegate":
            let command = DelegateArguments(
                agentKey: try flags.value("--agent-key"), repos: try flags.values("--repo"), scopes: try flags.values("--scope"),
                ttl: try Duration.seconds(try flags.value("--ttl")), label: try flags.value("--label"),
                principal: try flags.value("--principal"))
            try flags.finish()
            guard command.ttl <= Delegation.maxLife else { throw MotteKeyError.usage("--ttl is at most 12h") }
            return .delegate(command)
        case "git-credential":
            let action = flags.positional()
            try flags.finish()
            switch action {
            case "get": return .credentialGet
            case "store", "erase": return .credentialIgnored
            default: throw MotteKeyError.usage(usage)
            }
        default:
            throw MotteKeyError.usage(usage)
        }
    }
}

/// Consumes flags from an argument list. A flag that is left over is an error.
struct Flags {
    private var rest: [String]

    init(_ args: [String]) { rest = args }

    mutating func `switch`(_ name: String) -> Bool {
        guard let i = rest.firstIndex(of: name) else { return false }
        rest.remove(at: i)
        return true
    }

    mutating func value(_ name: String) throws -> String {
        let all = try collect(name)
        guard all.count == 1 else { throw MotteKeyError.usage("\(name) is required once") }
        return all[0]
    }

    mutating func values(_ name: String) throws -> [String] {
        try collect(name)
    }

    mutating func positional() -> String? {
        guard let i = rest.firstIndex(where: { !$0.hasPrefix("--") }) else { return nil }
        return rest.remove(at: i)
    }

    func finish() throws {
        guard rest.isEmpty else { throw MotteKeyError.usage("unexpected argument \(rest[0])\n" + Command.usage) }
    }

    private mutating func collect(_ name: String) throws -> [String] {
        var out: [String] = []
        while let i = rest.firstIndex(of: name) {
            guard i + 1 < rest.count, !rest[i + 1].hasPrefix("--") else { throw MotteKeyError.usage("\(name) needs a value") }
            out.append(rest[i + 1])
            rest.removeSubrange(i...(i + 1))
        }
        return out
    }
}

enum Duration {
    /// Reads a sequence of numbers with a unit of h, m or s, such as 90s or 1h30m.
    static func seconds(_ text: String) throws -> Int64 {
        var total: Int64 = 0
        var digits = ""
        var sawUnit = false
        for c in text {
            if c.isASCII, c.isNumber {
                digits.append(c)
                continue
            }
            let unit: Int64
            switch c {
            case "h": unit = 3600
            case "m": unit = 60
            case "s": unit = 1
            default: throw MotteKeyError.usage("--ttl \(text) is not a duration such as 1h30m")
            }
            guard let n = Int64(digits), n <= 1 << 31 else { throw MotteKeyError.usage("--ttl \(text) is not a duration such as 1h30m") }
            total += n * unit
            digits = ""
            sawUnit = true
        }
        guard digits.isEmpty, sawUnit, total > 0 else { throw MotteKeyError.usage("--ttl \(text) is not a duration such as 1h30m") }
        return total
    }
}
