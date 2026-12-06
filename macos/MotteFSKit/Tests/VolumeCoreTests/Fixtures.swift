import Foundation

struct FixtureStep: Decodable {
    struct FrameSpec: Decodable { let total: UInt32 }

    let name: String
    let given: String?
    let request: JSONValue?
    let rawHeader: String?
    let frame: FrameSpec?
    let body: String?
    let bodyLength: Int?
    let answer: JSONValue
    let answerBody: String?
    let closes: Bool?

    private enum CodingKeys: String, CodingKey {
        case name, given, request, frame, body, answer, closes
        case rawHeader = "raw_header"
        case bodyLength = "body_len"
        case answerBody = "answer_body"
    }

    var requestBody: Data {
        if let body { return Data(base64Encoded: body) ?? Data() }
        return Data(count: bodyLength ?? 0)
    }

    var answerBodyBytes: Data {
        answerBody.flatMap { Data(base64Encoded: $0) } ?? Data()
    }

    /// The daemon answers `*` in a field whose value varies. The tests give the field a fixed value.
    var concreteAnswer: JSONValue { answer.concretized(ino: ino) }

    /// The value for `"ino": "*"`. The replay gives each file of a fixture its own.
    var ino: Int64 = 7
}

struct Fixture: Decodable {
    let group: String
    let steps: [FixtureStep]
}

enum Fixtures {
    static func all() throws -> [Fixture] {
        let directory = URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent().deletingLastPathComponent().deletingLastPathComponent()
            .deletingLastPathComponent().deletingLastPathComponent()
            .appendingPathComponent("testdata/fskit")
        let files = try FileManager.default.contentsOfDirectory(at: directory, includingPropertiesForKeys: nil)
            .filter { $0.pathExtension == "json" }
            .sorted { $0.lastPathComponent < $1.lastPathComponent }
        return try files.map { try JSONDecoder().decode(Fixture.self, from: Data(contentsOf: $0)) }
    }
}

extension JSONValue {
    func concretized(ino: Int64) -> JSONValue {
        switch self {
        case .object(let fields):
            return .object(fields.reduce(into: [:]) { out, field in
                if field.key == "ino", field.value == .string("*") {
                    out[field.key] = .integer(ino)
                } else if field.value == .string("*"), let stand = Self.stand(in: field.key) {
                    out[field.key] = stand
                } else {
                    out[field.key] = field.value.concretized(ino: ino)
                }
            })
        case .array(let items):
            return .array(items.map { $0.concretized(ino: ino) })
        default:
            return self
        }
    }

    private static func stand(in key: String) -> JSONValue? {
        switch key {
        case "msg": .string("message")
        case "parent": .integer(1)
        case "mode": .integer(493)
        case "atime", "mtime", "ctime", "btime": .array([.integer(1_700_000_000), .integer(5)])
        default: nil
        }
    }
}
