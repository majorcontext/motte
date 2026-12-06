import Foundation
import Testing

@testable import FSKitWire

private func raw(total: UInt32, headerLength: UInt32, payload: Data) -> Data {
    var out = Data()
    for value in [total, headerLength] {
        out.append(contentsOf: [UInt8(value >> 24), UInt8(truncatingIfNeeded: value >> 16),
                                UInt8(truncatingIfNeeded: value >> 8), UInt8(truncatingIfNeeded: value)])
    }
    return out + payload
}

@Suite struct FrameTests {
    @Test func aFrameKeepsItsHeaderAndBodyThroughEncodeAndDecode() throws {
        let frame = Frame(header: Data(#"{"id":1}"#.utf8), body: Data([0, 1, 2, 255]))
        var decoder = FrameDecoder()
        decoder.append(try frame.encoded())
        #expect(try decoder.next() == frame)
        #expect(try decoder.next() == nil)
    }

    @Test func theLengthPrefixesAreBigEndianAndCountTheBytesAfterThem() throws {
        let bytes = try Frame(header: Data("ab".utf8), body: Data("xyz".utf8)).encoded()
        #expect(Array(bytes) == [0, 0, 0, 9, 0, 0, 0, 2] + Array("abxyz".utf8))
    }

    @Test func aFrameSplitAtEveryByteWaitsForTheRest() throws {
        let frame = Frame(header: Data("{}".utf8), body: Data("body".utf8))
        let bytes = try frame.encoded()
        var decoder = FrameDecoder()
        for (index, byte) in bytes.enumerated() {
            #expect(try decoder.next() == nil)
            decoder.append(Data([byte]))
            if index < bytes.count - 1 { #expect(try decoder.next() == nil) }
        }
        #expect(try decoder.next() == frame)
    }

    @Test func twoFramesInOneChunkComeOutOneAtATime() throws {
        let a = Frame(header: Data("a".utf8))
        let b = Frame(header: Data("b".utf8), body: Data("B".utf8))
        var decoder = FrameDecoder()
        decoder.append(try a.encoded() + b.encoded())
        #expect(try decoder.next() == a)
        #expect(try decoder.next() == b)
    }

    @Test func aWriterRefusesABodyOverEightMiB() {
        let frame = Frame(header: Data("{}".utf8), body: Data(count: WireLimits.maxBody + 1))
        #expect(throws: FrameError.bodyTooLarge(header: nil)) { try frame.encoded() }
    }

    @Test func aWriterRefusesAFrameOverNineMiBWhenOnlyTheHeaderMakesItSo() {
        let header = Data(count: WireLimits.maxFrame - 8 - WireLimits.maxBody + 1)
        let frame = Frame(header: header, body: Data(count: WireLimits.maxBody))
        #expect(throws: FrameError.frameTooLarge) { try frame.encoded() }
    }

    @Test func aFrameOfExactlyNineMiBPassesBothWays() throws {
        let header = Data(count: WireLimits.maxFrame - 8 - WireLimits.maxBody)
        let frame = Frame(header: header, body: Data(count: WireLimits.maxBody))
        var decoder = FrameDecoder()
        decoder.append(try frame.encoded())
        #expect(try decoder.next() == frame)
    }

    @Test func aReaderRefusesAFrameOverNineMiBAfterFourBytesAndStaysRefused() {
        var decoder = FrameDecoder()
        decoder.append(Data([0x00, 0x90, 0x00, 0x01]))
        #expect(throws: FrameError.frameTooLarge) { try decoder.next() }
        decoder.append(try! Frame(header: Data("{}".utf8)).encoded())
        #expect(throws: FrameError.frameTooLarge) { try decoder.next() }
    }

    @Test func aBodyOverEightMiBIsConsumedWithItsHeaderSoTheStreamStaysInStep() throws {
        let header = Data(#"{"id":4}"#.utf8)
        let oversized = raw(
            total: UInt32(4 + header.count + WireLimits.maxBody + 1), headerLength: UInt32(header.count),
            payload: header + Data(count: WireLimits.maxBody + 1))
        let next = Frame(header: Data(#"{"id":5}"#.utf8))
        var decoder = FrameDecoder()
        decoder.append(oversized + (try next.encoded()))
        #expect(throws: FrameError.bodyTooLarge(header: header)) { try decoder.next() }
        #expect(try decoder.next() == next)
    }

    @Test func aHeaderLengthPastTheFrameIsMalformed() {
        var decoder = FrameDecoder()
        decoder.append(raw(total: 6, headerLength: 3, payload: Data("ab".utf8)))
        #expect(throws: FrameError.malformed) { try decoder.next() }
    }

    @Test func aTotalBelowFourIsMalformed() {
        var decoder = FrameDecoder()
        decoder.append(Data([0, 0, 0, 3, 0, 0, 0, 0]))
        #expect(throws: FrameError.malformed) { try decoder.next() }
    }
}
