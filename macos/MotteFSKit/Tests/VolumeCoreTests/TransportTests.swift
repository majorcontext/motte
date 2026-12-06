import Darwin
import Foundation
import Testing

@testable import VolumeCore

private enum Pairs: CaseIterable, CustomTestStringConvertible {
    case memory, unixSocket

    var testDescription: String { self == .memory ? "memory" : "unix socket" }

    func make() throws -> (any Transport, any Transport) {
        switch self {
        case .memory:
            let (a, b) = MemoryTransport.pair()
            return (a, b)
        case .unixSocket:
            var fds: [Int32] = [0, 0]
            try #require(socketpair(AF_UNIX, SOCK_STREAM, 0, &fds) == 0)
            return (UnixSocketTransport(connectedDescriptor: fds[0]), UnixSocketTransport(connectedDescriptor: fds[1]))
        }
    }
}

private func collect(_ transport: any Transport, count: Int) async -> Data {
    var out = Data()
    for await chunk in transport.incoming {
        out.append(chunk)
        if out.count >= count { break }
    }
    return out
}

@Suite struct TransportConformanceTests {
    @Test(arguments: Pairs.allCases)
    fileprivate func bytesArriveInTheOrderTheyWereSent(_ pair: Pairs) async throws {
        let (a, b) = try pair.make()
        try await a.send(Data("one,".utf8))
        try await a.send(Data("two,".utf8))
        try await a.send(Data("three".utf8))
        #expect(await collect(b, count: 13) == Data("one,two,three".utf8))
        await a.close()
        await b.close()
    }

    @Test(arguments: Pairs.allCases)
    fileprivate func closingOneEndFinishesTheIncomingStreamOfTheOther(_ pair: Pairs) async throws {
        let (a, b) = try pair.make()
        await a.close()
        var chunks = 0
        for await _ in b.incoming { chunks += 1 }
        #expect(chunks == 0)
        await b.close()
    }

    @Test(arguments: Pairs.allCases)
    fileprivate func aSendAfterTheOtherEndClosedFails(_ pair: Pairs) async throws {
        let (a, b) = try pair.make()
        await b.close()
        for await _ in a.incoming {}
        await #expect(throws: TransportError.self) {
            for _ in 0..<64 { try await a.send(Data(count: 1 << 16)) }
        }
        await a.close()
    }
}

@Suite struct UnixSocketTests {
    private func listen(at path: String) throws -> Int32 {
        let fd = socket(AF_UNIX, SOCK_STREAM, 0)
        var address = sockaddr_un()
        address.sun_family = sa_family_t(AF_UNIX)
        withUnsafeMutableBytes(of: &address.sun_path) { $0.copyBytes(from: Array(path.utf8)) }
        let bound = withUnsafePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                bind(fd, $0, socklen_t(MemoryLayout<sockaddr_un>.size))
            }
        }
        try #require(bound == 0 && Darwin.listen(fd, 1) == 0)
        return fd
    }

    private func shortPath() -> String {
        "/tmp/mfk-\(UUID().uuidString.prefix(8)).sock"
    }

    @Test func aPathOf104BytesIsRefusedBeforeAnySocketIsMade() {
        let path = "/" + String(repeating: "a", count: UnixSocketTransport.maxPathLength)
        #expect(path.utf8.count == 104)
        #expect(throws: TransportError.pathTooLong) { try UnixSocketTransport.connect(path: path) }
    }

    @Test func aPathOf103BytesPassesTheLengthCheckAndFailsOnlyToConnect() {
        let path = "/" + String(repeating: "a", count: UnixSocketTransport.maxPathLength - 1)
        #expect(path.utf8.count == 103)
        #expect(throws: TransportError.failed(errno: ENOENT)) { try UnixSocketTransport.connect(path: path) }
    }

    @Test func aPeerThatRunsAsAnotherUserIsRefused() throws {
        let path = shortPath()
        defer { unlink(path) }
        let server = try listen(at: path)
        defer { Darwin.close(server) }
        #expect(throws: TransportError.untrustedPeer) {
            try UnixSocketTransport.connect(path: path, peerUID: geteuid() &+ 1)
        }
    }

    @Test func aPeerThatRunsAsTheSameUserIsAccepted() async throws {
        let path = shortPath()
        defer { unlink(path) }
        let server = try listen(at: path)
        defer { Darwin.close(server) }
        let transport = try UnixSocketTransport.connect(path: path)
        let accepted = accept(server, nil, nil)
        let peer = UnixSocketTransport(connectedDescriptor: accepted)
        try await transport.send(Data("hi".utf8))
        #expect(await collect(peer, count: 2) == Data("hi".utf8))
        await transport.close()
        await peer.close()
    }
}
