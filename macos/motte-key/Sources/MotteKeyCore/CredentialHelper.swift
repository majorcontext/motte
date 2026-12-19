import Foundation

public struct HostEntry: Decodable, Equatable, Sendable {
    public var host: String
    public var repoPrefix: String
    public var principal: String?
    public var scope: String?

    enum CodingKeys: String, CodingKey {
        case host, principal, scope
        case repoPrefix = "repo_prefix"
    }
}

public struct HelperConfig: Decodable, Equatable, Sendable {
    public var hosts: [HostEntry]

    public static let empty = HelperConfig(hosts: [])

    public static func parse(_ data: Data) throws -> HelperConfig {
        do {
            return try JSONDecoder().decode(HelperConfig.self, from: data)
        } catch {
            throw MotteKeyError.invalid("config.json is not {\"hosts\":[{\"host\",\"repo_prefix\"}]}")
        }
    }
}

/// The attributes of a request on the standard input of a git credential helper.
public struct CredentialRequest: Equatable, Sendable {
    public var scheme: String
    public var host: String
    public var path: String

    public init(parsing input: String) {
        var fields: [String: String] = [:]
        for line in input.split(separator: "\n", omittingEmptySubsequences: false) {
            if line.isEmpty { break }
            if let eq = line.firstIndex(of: "=") {
                fields[String(line[..<eq])] = String(line[line.index(after: eq)...])
            }
        }
        scheme = fields["protocol"] ?? ""
        host = fields["host"] ?? ""
        path = fields["path"] ?? ""
    }
}

public enum CredentialHelper {
    public static let username = "motte"

    /// The two lines of the answer, or nil when the helper has nothing to say: an unlisted host, a scheme other
    /// than https, or a path that the host entry does not own.
    public static func answer(_ request: CredentialRequest, config: HelperConfig, signer: some KeySigner, now: Int64) throws -> String? {
        guard request.scheme == "https", let entry = config.hosts.first(where: { $0.host == request.host }) else { return nil }
        guard let scope = GrantScope(rawValue: entry.scope ?? "write") else {
            throw MotteKeyError.invalid("the scope of host \(entry.host) is not read or write")
        }
        guard let repo = repo(path: request.path, prefix: entry.repoPrefix) else { return nil }
        let grant = try Grant.mint(signer: signer, scope: scope, repo: repo, now: now)
        return "username=\(username)\npassword=\(grant)\npassword_expiry_utc=\(now + Grant.life)\n"
    }

    /// The repository text of a grant, `<prefix>:<path>`, from the URL path `<repo_prefix><prefix>/<path>.git`.
    static func repo(path: String, prefix: String) -> String? {
        guard !path.isEmpty, path.hasPrefix(prefix) else { return nil }
        var rest = String(path.dropFirst(prefix.count))
        if rest.hasSuffix(".git") { rest.removeLast(4) }
        let parts = rest.split(separator: "/", maxSplits: 1, omittingEmptySubsequences: false)
        guard parts.count == 2, !parts[0].isEmpty, !parts[1].isEmpty else { return nil }
        return "\(parts[0]):\(parts[1])"
    }
}
