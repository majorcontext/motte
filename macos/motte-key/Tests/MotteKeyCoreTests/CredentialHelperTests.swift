import Foundation
import Testing

@testable import MotteKeyCore

private let config = HelperConfig(hosts: [HostEntry(host: "git.example.com", repoPrefix: "git/", principal: "a@example.com", scope: nil)])
private let request = CredentialRequest(parsing: "protocol=https\nhost=git.example.com\npath=git/native/acme/widgets.git\n\n")

private func answer(_ r: CredentialRequest, _ c: HelperConfig = config) throws -> String? {
    try CredentialHelper.answer(r, config: c, signer: SoftwareSigner(), now: 1_800_000_000)
}

private func claims(of answer: String?) throws -> [String: Any] {
    let line = try #require(answer?.split(separator: "\n").first { $0.hasPrefix("password=") })
    let token = try #require(line.dropFirst("password=".count).split(separator: ".").dropFirst().first)
    let body = try #require(Base64URL.decode(String(token)))
    return try #require(JSONSerialization.jsonObject(with: body) as? [String: Any])
}

@Test func unlistedHostPrintsNothing() throws {
    let other = CredentialRequest(parsing: "protocol=https\nhost=evil.example.com\npath=git/native/acme/widgets.git\n")
    #expect(try answer(other) == nil)
    #expect(try answer(request, .empty) == nil)
}

@Test(arguments: ["protocol=http\nhost=git.example.com\npath=git/native/a/b.git\n", "protocol=https\nhost=git.example.com\n",
    "protocol=https\nhost=git.example.com\npath=other/native/a/b.git\n", "protocol=https\nhost=git.example.com\npath=git/native.git\n"])
func pathOutsideThePrefixOrAbsentPrintsNothing(text: String) throws {
    #expect(try answer(CredentialRequest(parsing: text)) == nil)
}

@Test func answerCarriesTheRepoOfThePathAndTheUsername() throws {
    let text = try #require(try answer(request))
    #expect(text.hasPrefix("username=motte\npassword=mg1."))
    #expect(text.hasSuffix("\npassword_expiry_utc=1800000060\n"))
    #expect(try claims(of: text)["repo"] as? String == "native:acme/widgets")
}

@Test(arguments: [(String?.none, "write"), ("write", "write"), ("read", "read")])
func configuredScopeIsMinted(scope: String?, minted: String) throws {
    let c = HelperConfig(hosts: [HostEntry(host: "git.example.com", repoPrefix: "git/", principal: nil, scope: scope)])
    #expect(try claims(of: try answer(request, c))["scope"] as? String == minted)
}

@Test(arguments: ["merge", "operator", "", "READ"])
func unknownScopeIsRefused(scope: String) {
    let c = HelperConfig(hosts: [HostEntry(host: "git.example.com", repoPrefix: "git/", principal: nil, scope: scope)])
    #expect(throws: MotteKeyError.self) { try answer(request, c) }
}

@Test func configParsesTheDocumentedShape() throws {
    let json = #"{"hosts":[{"host":"h","repo_prefix":"git/","principal":"p","scope":"read"}]}"#
    #expect(try HelperConfig.parse(Data(json.utf8)).hosts == [HostEntry(host: "h", repoPrefix: "git/", principal: "p", scope: "read")])
    #expect(throws: MotteKeyError.self) { try HelperConfig.parse(Data("{}".utf8)) }
}
