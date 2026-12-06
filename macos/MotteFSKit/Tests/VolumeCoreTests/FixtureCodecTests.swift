import FSKitWire
import Foundation
import Testing

/// Every fixture request and answer goes through the Swift types and back. A field that Swift drops, adds or
/// reads as another value changes the JSON, and the test fails.
@Suite struct FixtureCodecTests {
    private static let steps: [(group: String, step: FixtureStep)] = {
        do {
            return try Fixtures.all().flatMap { fixture in fixture.steps.map { (fixture.group, $0) } }
        } catch {
            Issue.record("the fixtures did not load: \(error)")
            return []
        }
    }()

    private func roundTrip<T: Codable>(_ type: T.Type, _ json: JSONValue) throws -> JSONValue {
        try JSONValue(parsing: JSONEncoder().encode(JSONDecoder().decode(T.self, from: json.data())))
    }

    private func replyType(for op: Op) -> any Codable.Type {
        switch op {
        case .hello: HelloReply.self
        case .activate, .lookup, .create, .symlink: NodeReply.self
        case .getattr: AttrReply.self
        case .setattr: SetAttrReply.self
        case .readdir: ReadDirReply.self
        case .readlink: TargetReply.self
        case .write: WriteReply.self
        case .xattrList: NamesReply.self
        case .rename, .remove, .read, .xattrGet, .xattrSet, .open, .close, .sync, .forget, .mounted, .unmounted,
            .deactivate:
            EmptyReply.self
        }
    }

    @Test func theFixturesAreFound() {
        #expect(Self.steps.count > 100)
    }

    @Test func everyFixtureRequestSurvivesTheSwiftRequestTypeUnchanged() throws {
        var unknownOps: Set<String> = []
        for (group, step) in Self.steps {
            guard let request = step.request else { continue }
            guard let opName = request["op"]?.string, Op(rawValue: opName) != nil else {
                unknownOps.insert(request["op"]?.string ?? "")
                continue
            }
            #expect(try roundTrip(Request.self, request) == request, "\(group): \(step.name)")
        }
        #expect(unknownOps == ["link"])
    }

    @Test func everyFixtureAnswerSurvivesTheSwiftReplyTypeUnchanged() throws {
        for (group, step) in Self.steps {
            let answer = step.concreteAnswer
            if let name = answer["err"]?.string {
                #expect(WireError(rawValue: name) != nil, "\(group): \(step.name): \(name)")
                #expect(try roundTrip(ErrorShape.self, answer) == answer, "\(group): \(step.name)")
                continue
            }
            guard let opName = step.request?["op"]?.string, let op = Op(rawValue: opName) else { continue }
            let json = try roundTrip(replyType(for: op), answer)
            #expect(json == answer, "\(group): \(step.name)")
        }
    }

    @Test func everyOpAndEveryErrorNameAppearsInAFixture() {
        let ops = Set(Self.steps.compactMap { $0.step.request?["op"]?.string })
        let errors = Set(Self.steps.compactMap { $0.step.answer["err"]?.string })
        #expect(Set(Op.allCases.map(\.rawValue)).subtracting(ops).isEmpty)
        let unmeasured: Set = ["EACCES", "EPERM", "EROFS"]
        #expect(Set(WireError.allCases.map(\.rawValue)).subtracting(errors).subtracting(unmeasured).isEmpty)
    }

    @Test func aFrameHeaderThatIsNoJSONIsNotARequest() {
        let steps = Self.steps.filter { $0.step.rawHeader != nil }
        #expect(!steps.isEmpty)
        for (_, step) in steps {
            #expect(throws: DecodingError.self) {
                try JSONDecoder().decode(Request.self, from: Data((step.rawHeader ?? "").utf8))
            }
        }
    }

    @Test func aBodyOverTheLimitInAFixtureIsRefusedByTheFrameWriter() throws {
        let steps = Self.steps.filter { ($0.step.bodyLength ?? 0) > 0 }
        #expect(!steps.isEmpty)
        for (group, step) in steps {
            let frame = Frame(header: try #require(step.request).data(), body: step.requestBody)
            let refused = step.requestBody.count > WireLimits.maxBody
            #expect(((try? frame.encoded()) == nil) == refused, "\(group): \(step.name)")
        }
    }

    @Test func aFrameLengthInAFixtureIsRefusedByTheFrameReader() throws {
        let steps = Self.steps.filter { $0.step.frame != nil }
        #expect(!steps.isEmpty)
        for (_, step) in steps {
            var decoder = FrameDecoder()
            let total = try #require(step.frame).total
            decoder.append(Data(withUnsafeBytes(of: total.bigEndian, Array.init)))
            #expect(throws: FrameError.frameTooLarge) { try decoder.next() }
        }
    }
}

private struct ErrorShape: Codable {
    var id: UInt64
    var err: WireError
    var msg: String
}
