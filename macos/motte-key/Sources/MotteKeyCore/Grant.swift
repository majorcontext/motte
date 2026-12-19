import Foundation

public enum GrantScope: String, Sendable {
    case read
    case write
}

public enum Grant {
    public static let context = Data("motte-grant-v1".utf8)
    /// A grant of a device key lives one minute.
    public static let life: Int64 = 60

    public static func mint(signer: some KeySigner, scope: GrantScope, repo: String, now: Int64) throws -> String {
        var claims = JSONObject()
        claims.add("kid", .string(KeyID.device(signer.publicKey)))
        claims.add("scope", .string(scope.rawValue))
        claims.add("repo", .string(repo))
        claims.add("exp", .int(now + life))
        let payload = Base64URL.encode(Data(claims.encoded().utf8))
        let signature = try signer.sign(Data(payload.utf8), context: context)
        return "mg1." + payload + "." + Base64URL.encode(signature)
    }
}
