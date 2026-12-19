import CryptoKit
import Foundation
import Testing

@testable import MotteKeyCore

struct Fixture: Decodable, Sendable, CustomTestStringConvertible {
    var payload: String
    var publicKey: String
    var signature: String
    var now: Int64
    var valid: Bool
    var name = ""

    enum CodingKeys: String, CodingKey {
        case payload, signature, now, valid
        case publicKey = "public_key"
    }

    var testDescription: String { name }

    static let all: [Fixture] = {
        let root = URL(fileURLWithPath: #filePath).deletingLastPathComponent().deletingLastPathComponent()
            .deletingLastPathComponent().deletingLastPathComponent().deletingLastPathComponent()
        let dir = root.appendingPathComponent("grant/testdata/delegation")
        let files = (try? FileManager.default.contentsOfDirectory(atPath: dir.path)) ?? []
        return files.filter { $0.hasSuffix(".json") }.sorted().compactMap { file in
            guard let data = FileManager.default.contents(atPath: dir.appendingPathComponent(file).path),
                var f = try? JSONDecoder().decode(Fixture.self, from: data)
            else { return nil }
            f.name = file
            return f
        }
    }()
}

@Test func fixturesAreFound() {
    #expect(Fixture.all.count >= 16)
}

@Test(arguments: Fixture.all)
func payloadEncodesToTheBytesOfTheGoFixture(f: Fixture) throws {
    let bytes = try #require(Base64URL.decode(f.payload))
    let delegation = try JSONDecoder().decode(Delegation.self, from: bytes)
    #expect(Data(delegation.encoded().utf8) == bytes)
    #expect(Base64URL.encode(Data(delegation.encoded().utf8)) == f.payload)
}

@Test(arguments: Fixture.all)
func fieldChecksAndSignatureGiveTheVerdictOfGo(f: Fixture) throws {
    let delegation = try JSONDecoder().decode(Delegation.self, from: try #require(Base64URL.decode(f.payload)))
    let key = try MLDSA65.PublicKey(rawRepresentation: try #require(Data(base64Encoded: f.publicKey)))
    let signature = try #require(Base64URL.decode(f.signature))
    let signed = key.isValidSignature(signature, for: Data(f.payload.utf8), context: Delegation.context)
    let names = signed && delegation.kid == KeyID.device(key.rawRepresentation)
    let fieldsOK = (try? delegation.validate(now: f.now)) != nil
    #expect((names && fieldsOK) == f.valid)
}

@Test func kidDerivationMatchesTheFixtureKeys() throws {
    let f = try #require(Fixture.all.first { $0.name == "valid.json" })
    let delegation = try JSONDecoder().decode(Delegation.self, from: try #require(Base64URL.decode(f.payload)))
    #expect(KeyID.device(try #require(Data(base64Encoded: f.publicKey))) == delegation.kid)
    #expect(KeyID.agent(try #require(Data(base64Encoded: delegation.agentKey))) == delegation.agentKid)
}
