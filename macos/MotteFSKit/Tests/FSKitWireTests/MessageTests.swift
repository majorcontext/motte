import Foundation
import Testing

@testable import FSKitWire

@Suite struct MessageTests {
    @Test func aHandleAbove2To53KeepsEveryBitThroughJSON() throws {
        var request = Request(op: .getattr)
        request.id = UInt64.max
        request.node = (1 << 53) + 1
        let decoded = try JSONDecoder().decode(Request.self, from: JSONEncoder().encode(request))
        #expect(decoded == request)
    }

    @Test func aRequestOmitsEveryZeroFieldAndKeepsAnExplicitZeroOfAPointerField() throws {
        var request = Request(op: .setattr)
        request.id = 3
        request.mode = 0
        let json = try JSONSerialization.jsonObject(with: JSONEncoder().encode(request)) as? [String: Any]
        #expect(Set(json?.keys ?? [:].keys) == ["id", "op", "mode"])
    }

    @Test func aNameIsBase64OfItsBytesEvenWhenTheBytesAreNotUTF8() throws {
        var request = Request(op: .lookup)
        request.name = Data([0xff, 0xfe])
        let json = try JSONSerialization.jsonObject(with: JSONEncoder().encode(request)) as? [String: Any]
        #expect(json?["name"] as? String == "//4=")
    }

    @Test func aTimeWithThreeNumbersIsRefused() {
        #expect(throws: DecodingError.self) { try JSONDecoder().decode(WireTime.self, from: Data("[1,2,3]".utf8)) }
    }

    @Test func theErrorListHasTheEighteenNamesOfTheSpec() {
        #expect(Set(WireError.allCases.map(\.rawValue)) == [
            "ENOENT", "EEXIST", "ENOTDIR", "EISDIR", "ENOTEMPTY", "EINVAL", "EACCES", "EPERM", "EROFS", "EFBIG",
            "ENOSPC", "ENAMETOOLONG", "ENOTSUP", "ENODATA", "EIO", "EBUSY", "ESTALE", "EBADCOOKIE",
        ])
    }

    @Test func theOpListHasTheTwentyThreeOpsOfTheSpec() {
        #expect(Set(Op.allCases.map(\.rawValue)) == [
            "hello", "activate", "lookup", "getattr", "setattr", "readdir", "create", "symlink", "readlink",
            "rename", "remove", "read", "write", "xattr_get", "xattr_set", "xattr_list", "open", "close", "sync",
            "forget", "mounted", "unmounted", "deactivate",
        ])
    }
}
