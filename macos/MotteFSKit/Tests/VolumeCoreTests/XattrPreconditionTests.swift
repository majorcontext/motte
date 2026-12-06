import Foundation
import Testing

@testable import VolumeCore

@Suite struct XattrPreconditionTests {
    struct Case: Sendable, CustomTestStringConvertible {
        let precondition: XattrPrecondition
        let present: Bool
        let refusal: VolumeError?
        var testDescription: String { "\(precondition), present: \(present)" }
    }

    @Test(arguments: [
        Case(precondition: .mustCreate, present: true, refusal: .exists),
        Case(precondition: .mustCreate, present: false, refusal: nil),
        Case(precondition: .mustReplace, present: false, refusal: .noAttribute),
        Case(precondition: .mustReplace, present: true, refusal: nil),
    ])
    func aPreconditionThatTheCurrentValueBreaksSendsNoSet(_ c: Case) async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let set = start { try await core.setExtendedAttribute(named: Data("user.x".utf8), to: Data("v".utf8), on: core.root, requiring: c.precondition) }
        let get = try #require(await daemon.receive()).request
        try #require(get.op == .xattrGet)
        if c.present {
            try await daemon.reply(#"{"id":\#(get.id)}"#, body: Data("old".utf8))
        } else {
            try await daemon.reply(#"{"id":\#(get.id),"err":"ENODATA","msg":"x"}"#)
        }
        if let refusal = c.refusal {
            await #expect(throws: refusal) { try await set.value }
            return
        }
        let write = try #require(await daemon.receive())
        #expect(try write.request.op == .xattrSet)
        #expect(write.body == Data("v".utf8))
        try await daemon.reply(#"{"id":\#(try write.request.id)}"#)
        try await set.value
    }

    @Test func aSetWithoutAPreconditionSendsNoGet() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let set = start { try await core.setExtendedAttribute(named: Data("user.x".utf8), to: Data("v".utf8), on: core.root, requiring: .none) }
        let request = try #require(await daemon.receive()).request
        try #require(request.op == .xattrSet)
        try await daemon.reply(#"{"id":\#(request.id)}"#)
        try await set.value
    }

    @Test func aSecondCreateOnlySetWaitsForTheFirstAndIsRefused() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let name = Data("user.x".utf8)
        let first = start { try await core.setExtendedAttribute(named: name, to: Data("a".utf8), on: core.root, requiring: .mustCreate) }
        let get = try #require(await daemon.receive()).request
        try #require(get.op == .xattrGet)
        let second = start { try await core.setExtendedAttribute(named: name, to: Data("b".utf8), on: core.root, requiring: .mustCreate) }
        try await daemon.reply(#"{"id":\#(get.id),"err":"ENODATA","msg":"x"}"#)
        let set = try #require(await daemon.receive()).request
        try #require(set.op == .xattrSet)
        try await daemon.reply(#"{"id":\#(set.id)}"#)
        try await first.value
        let secondGet = try #require(await daemon.receive()).request
        try #require(secondGet.op == .xattrGet)
        try await daemon.reply(#"{"id":\#(secondGet.id)}"#, body: Data("a".utf8))
        await #expect(throws: VolumeError.exists) { try await second.value }
    }
}
