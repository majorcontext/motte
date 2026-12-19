import CryptoKit
import Foundation
import Testing

@testable import MotteKeyCore

private func verifies(_ token: String, prefix: String, context: Data, key: Data) throws -> Data {
    let parts = token.dropFirst(prefix.count).split(separator: ".", omittingEmptySubsequences: false).map(String.init)
    try #require(token.hasPrefix(prefix) && parts.count == 2)
    let pub = try MLDSA65.PublicKey(rawRepresentation: key)
    let signature = try #require(Base64URL.decode(parts[1]))
    #expect(pub.isValidSignature(signature, for: Data(parts[0].utf8), context: context))
    #expect(!pub.isValidSignature(signature, for: Data(parts[0].utf8), context: Data("other".utf8)))
    return try #require(Base64URL.decode(parts[0]))
}

@Test func grantIsTheExactPayloadSignedUnderTheGrantContext() throws {
    let signer = try SoftwareSigner()
    let token = try Grant.mint(signer: signer, scope: .read, repo: "native:acme/widgets", now: 1_800_000_000)
    let body = try verifies(token, prefix: "mg1.", context: Grant.context, key: signer.publicKey)
    let want = "{\"kid\":\"\(KeyID.device(signer.publicKey))\",\"scope\":\"read\",\"repo\":\"native:acme/widgets\",\"exp\":1800000060}"
    #expect(String(decoding: body, as: UTF8.self) == want)
}

@Test func delegationIsSignedUnderTheDelegationContextAndDecodes() throws {
    let device = try SoftwareSigner()
    let agent = try SoftwareSigner()
    let token = try Delegation.mint(
        signer: device, agentKey: agent.publicKey, principal: "a@example.com", scopes: ["read", "land"],
        repos: ["native:acme/\"w\\"], label: "box <1> é\n", ttl: 3600, now: 1_800_000_000)
    let body = try verifies(token, prefix: "md1.", context: Delegation.context, key: device.publicKey)
    let d = try JSONDecoder().decode(Delegation.self, from: body)
    #expect(d.kid == KeyID.device(device.publicKey) && d.agentKid == KeyID.agent(agent.publicKey))
    #expect(d.repos == ["native:acme/\"w\\"] && d.label == "box <1> é\n" && d.exp == 1_800_003_600)
}

@Test(arguments: [
    (0, "ttl zero"), (43201, "ttl over 12h"),
])
func delegationRefusesALifeOutsideTheBound(ttl: Int, why: String) throws {
    let device = try SoftwareSigner()
    #expect(throws: MotteKeyError.self, "\(why)") {
        try Delegation.mint(signer: device, agentKey: device.publicKey, principal: "p", scopes: ["read"], repos: ["r"], label: "", ttl: Int64(ttl), now: 1)
    }
}

@Test func delegationRefusesScopesThatTheServerRefuses() throws {
    let device = try SoftwareSigner()
    for scopes in [[], ["merge"], ["read", "read"]] {
        #expect(throws: MotteKeyError.self) {
            try Delegation.mint(signer: device, agentKey: device.publicKey, principal: "p", scopes: scopes, repos: ["r"], label: "", ttl: 60, now: 1)
        }
    }
}

@Test func parseAgentKeyRefusesAKeyOfTheWrongSize() {
    #expect(throws: MotteKeyError.self) { try Delegation.parseAgentKey("AAAA") }
}
