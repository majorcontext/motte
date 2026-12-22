import Foundation
import Testing

@testable import MotteKeyCore

private func mode(_ url: URL) throws -> Int {
    try #require(FileManager.default.attributesOfItem(atPath: url.path)[.posixPermissions] as? Int)
}

@Test func keyIsWrittenPrivateAndNeverReplacedWithoutForce() throws {
    let dir = FileManager.default.temporaryDirectory.appendingPathComponent("motte-key-\(UUID().uuidString)/nested")
    defer { try? FileManager.default.removeItem(at: dir.deletingLastPathComponent()) }
    let store = KeyStore(directory: dir)
    try store.saveKey(Data("one".utf8), replace: false)
    #expect(try mode(store.keyFile) == 0o600 && mode(dir) == 0o700)
    #expect(throws: MotteKeyError.self) { try store.saveKey(Data("two".utf8), replace: false) }
    #expect(try store.loadKey() == Data("one".utf8))
    try store.saveKey(Data("two".utf8), replace: true)
    #expect(try store.loadKey() == Data("two".utf8) && mode(store.keyFile) == 0o600)
    #expect(try FileManager.default.contentsOfDirectory(atPath: dir.path) == ["key"])
}

@Test func missingKeyAndConfigAreDistinct() throws {
    let store = KeyStore(directory: FileManager.default.temporaryDirectory.appendingPathComponent("motte-key-\(UUID().uuidString)"))
    defer { try? FileManager.default.removeItem(at: store.directory) }
    #expect { try store.loadKey() } throws: { ($0 as? MotteKeyError)?.exitCode == 3 }
    #expect(try store.loadConfig() == .empty)
    try store.saveKey(Data(), replace: false)
    #expect { try store.loadKey() } throws: { ($0 as? MotteKeyError)?.exitCode == 2 }
}

@Test func anExistingDirectoryKeepsItsMode() throws {
    let dir = FileManager.default.temporaryDirectory.appendingPathComponent("motte-key-\(UUID().uuidString)")
    try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: false, attributes: [.posixPermissions: 0o755])
    defer { try? FileManager.default.removeItem(at: dir) }
    try KeyStore(directory: dir).saveKey(Data("one".utf8), replace: false)
    #expect(try mode(dir) == 0o755)
}
