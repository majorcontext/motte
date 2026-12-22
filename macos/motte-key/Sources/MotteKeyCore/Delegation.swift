import Foundation

/// The payload of a delegation. Field names and their order are the wire format.
public struct Delegation: Codable, Equatable, Sendable {
    public var kid: String
    public var agentKey: String
    public var agentKid: String
    public var principal: String
    public var scopes: [String]?
    public var repos: [String]?
    public var label: String?
    public var iat: Int64
    public var exp: Int64

    enum CodingKeys: String, CodingKey {
        case kid, principal, scopes, repos, label, iat, exp
        case agentKey = "agent_key"
        case agentKid = "agent_kid"
    }

    public static let context = Data("motte-delegation-v1".utf8)
    public static let maxLife: Int64 = 12 * 3600
    public static let maxBytes = 10240
    public static let maxLabelBytes = 128
    public static let skew: Int64 = 30
    public static let allowedScopes: Set<String> = ["read", "write", "land"]

    public func encoded() -> String {
        var o = JSONObject()
        o.add("kid", .string(kid))
        o.add("agent_key", .string(agentKey))
        o.add("agent_kid", .string(agentKid))
        o.add("principal", .string(principal))
        o.add("scopes", .strings(scopes))
        o.add("repos", .strings(repos))
        if let label, !label.isEmpty { o.add("label", .string(label)) }
        o.add("iat", .int(iat))
        o.add("exp", .int(exp))
        return o.encoded()
    }

    /// Mirrors the field checks of the verifier: the agent kid, the kid prefix, the principal, the label, the scopes and the life.
    public func validate(now: Int64) throws {
        guard let key = Data(base64Encoded: agentKey), key.count == publicKeyBytes, KeyID.agent(key) == agentKid,
            kid.hasPrefix("dk_"), !principal.isEmpty, (label ?? "").utf8.count <= Self.maxLabelBytes,
            (label ?? "").unicodeScalars.allSatisfy({ $0.properties.generalCategory != .control }),
            let scopes, !scopes.isEmpty, Set(scopes).count == scopes.count, scopes.allSatisfy(Self.allowedScopes.contains),
            iat > 0, iat < 1 << 40, exp > iat, exp - iat <= Self.maxLife,
            now < exp, iat - now <= Self.skew
        else { throw MotteKeyError.invalid("the delegation is incomplete, expired or too long-lived") }
    }

    public static func mint(signer: some KeySigner, agentKey: Data, principal: String, scopes: [String], repos: [String], label: String, ttl: Int64, now: Int64) throws -> String {
        guard ttl > 0, ttl <= maxLife else { throw MotteKeyError.invalid("--ttl must be above 0 and at most 12h") }
        guard !repos.isEmpty else { throw MotteKeyError.invalid("at least one --repo is required") }
        let delegation = Delegation(
            kid: KeyID.device(signer.publicKey), agentKey: agentKey.base64EncodedString(), agentKid: KeyID.agent(agentKey),
            principal: principal, scopes: scopes, repos: repos, label: label, iat: now, exp: now + ttl)
        try delegation.validate(now: now)
        let payload = Base64URL.encode(Data(delegation.encoded().utf8))
        let signature = try signer.sign(Data(payload.utf8), context: context)
        let token = "md1." + payload + "." + Base64URL.encode(signature)
        guard token.utf8.count <= maxBytes else { throw MotteKeyError.invalid("the delegation is too long") }
        return token
    }

    /// Reads the base64 of a raw ML-DSA-65 public key, as `pub` prints it.
    public static func parseAgentKey(_ text: String) throws -> Data {
        let trimmed = text.trimmingCharacters(in: .whitespacesAndNewlines)
        guard let key = Data(base64Encoded: trimmed), key.count == publicKeyBytes else {
            throw MotteKeyError.invalid("the agent key is not the base64 of a raw ML-DSA-65 public key")
        }
        return key
    }
}
