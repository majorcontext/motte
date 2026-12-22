import Foundation
import Testing

@testable import MotteKeyCore

private let delegate = ["delegate", "--agent-key", "-", "--repo", "native:a/b", "--repo", "native:a/c", "--scope", "read", "--label", "l", "--principal", "p"]

@Test func delegateRefusesATtlOf13Hours() {
    #expect(throws: MotteKeyError.self) { try Command.parse(delegate + ["--ttl", "13h"]) }
}

@Test(arguments: [("12h", 43200), ("1h30m", 5400), ("90s", 90)])
func delegateReadsATtl(text: String, seconds: Int) throws {
    guard case .delegate(let args) = try Command.parse(delegate + ["--ttl", text]) else { Issue.record("not a delegate command"); return }
    #expect(args.ttl == Int64(seconds) && args.repos == ["native:a/b", "native:a/c"] && args.scopes == ["read"])
}

@Test(arguments: ["", "h", "5", "-1h", "1d", "0s"])
func delegateRefusesATtlThatIsNotADuration(text: String) {
    #expect(throws: MotteKeyError.self) { try Command.parse(delegate + ["--ttl", text]) }
}

@Test func delegateNamesTheFlagThatLacksItsValue() {
    #expect(throws: MotteKeyError.usage("--repo needs a value")) {
        try Command.parse(["delegate", "--agent-key", "-", "--scope", "read", "--ttl", "1h", "--label", "l", "--principal", "p", "--repo"])
    }
}

@Test func commandsParse() throws {
    #expect(try Command.parse(["init"]) == .initKey(force: false))
    #expect(try Command.parse(["init", "--force"]) == .initKey(force: true))
    #expect(try Command.parse(["sign", "--context", "c"]) == .sign(context: "c"))
    #expect(try Command.parse(["git-credential", "get"]) == .credentialGet)
    #expect(try Command.parse(["git-credential", "erase"]) == .credentialIgnored)
    #expect(throws: MotteKeyError.self) { try Command.parse(["pub", "--extra"]) }
    #expect(throws: MotteKeyError.self) { try Command.parse(["sign", "--context", "--force"]) }
}
