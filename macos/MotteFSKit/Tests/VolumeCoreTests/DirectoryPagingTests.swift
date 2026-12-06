import FSKitWire
import Foundation
import Synchronization
import Testing

@testable import VolumeCore

private func page(_ id: UInt64, verifier: UInt64, names: [(String, UInt64)], eof: Bool) -> String {
    let entries = names.map { name, cookie in
        #"{"name":"\#(Data(name.utf8).base64EncodedString())","type":"file","ino":\#(cookie + 100),"cookie":\#(cookie)}"#
    }
    return #"{"id":\#(id),"verifier":\#(verifier),"entries":[\#(entries.joined(separator: ","))],"eof":\#(eof)}"#
}

private func names(_ entries: borrowing Mutex<[DirectoryEntry]>) -> [String] {
    entries.withLock { $0.map { String(decoding: $0.name, as: UTF8.self) } }
}

/// The next request, or nil when `ended` finishes first, so a missing request fails the test at once.
private func nextRequest(of daemon: FakeDaemon, unless ended: AsyncStream<Void>) async -> Request? {
    await withTaskGroup(of: Request?.self, returning: Request?.self) { (group: inout TaskGroup<Request?>) in
        group.addTask { () -> Request? in
            guard let received = await daemon.receive() else { return nil }
            return try? received.request
        }
        group.addTask { () -> Request? in
            for await _ in ended {}
            return nil
        }
        let first: Request? = await group.next() ?? nil
        group.cancelAll()
        return first
    }
}

@Suite struct DirectoryPagingTests {
    @Test func aPageThatIsNotLastIsFollowedByARequestWithItsLastCookieAndItsVerifier() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let seen = Mutex<[DirectoryEntry]>([])
        let (ended, finish) = AsyncStream<Void>.makeStream()
        let listing = start {
            defer { finish.finish() }
            return try await core.enumerateDirectory(
                core.root, cookie: 0, verifier: 0, budget: 65536, wanted: []
            ) { entry in seen.withLock { $0.append(entry) }; return true }
        }
        let first = try #require(await daemon.receive()).request
        #expect(first.op == .readdir)
        try await daemon.reply(page(first.id, verifier: 77, names: [("a", 1), ("b", 2)], eof: false))

        let second = try #require(await nextRequest(of: daemon, unless: ended), "no second readdir after a page that was not last")
        #expect(second.op == .readdir)
        #expect(second.cookie == 2)
        #expect(second.verifier == 77)
        try await daemon.reply(page(second.id, verifier: 77, names: [("c", 3)], eof: true))

        #expect(try await listing.value == 77)
        #expect(names(seen) == ["a", "b", "c"])
    }

    @Test func anEntryThatTheConsumerRefusesEndsTheListingWithNoFurtherRequest() async throws {
        let (core, daemon) = try await FakeDaemon.connectedCore()
        let seen = Mutex<[DirectoryEntry]>([])
        let (ended, finish) = AsyncStream<Void>.makeStream()
        _ = start {
            defer { finish.finish() }
            return try await core.enumerateDirectory(
                core.root, cookie: 0, verifier: 0, budget: 65536, wanted: []
            ) { entry in
                seen.withLock { $0.append(entry) }
                return entry.cookie < 2
            }
        }
        let first = try #require(await daemon.receive()).request
        try await daemon.reply(page(first.id, verifier: 5, names: [("a", 1), ("b", 2), ("c", 3)], eof: false))
        let extra = await nextRequest(of: daemon, unless: ended)
        #expect(extra == nil, "a readdir followed the refused entry")
        #expect(names(seen) == ["a", "b"])
    }
}
