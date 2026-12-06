import FSKit
import Foundation
import Testing
import VolumeCore

@testable import MotteFSKitV1

@Suite struct AdapterTests {
    @Test func theSocketNameIsTheOneThatTheDaemonDerivesFromTheWorkspace() {
        #expect(MotteFS.socketName("ws") == "50a66195d31a5bb6.sock")
        #expect(MotteFS.socketName("my-workspace") == "513d0aea38d5c2ab.sock")
    }

    @Test func aMissingAttributeIsENOATTRAndABadCookieIsFSKitsInvalidDirectoryCookie() {
        let missing = platformError(.noAttribute) as NSError
        #expect(missing.domain == NSPOSIXErrorDomain)
        #expect(missing.code == Int(ENOATTR))
        let cookie = platformError(.badCookie) as NSError
        #expect(cookie.domain == FSKitErrorDomain)
        #expect(cookie.code == FSError.Code.invalidDirectoryCookie.rawValue)
    }

    @Test(arguments: VolumeError.allCases)
    func everyCoreErrorMapsToAPlatformError(_ error: VolumeError) {
        let mapped = platformError(error) as NSError
        #expect([NSPOSIXErrorDomain, FSKitErrorDomain].contains(mapped.domain))
    }

    @Test func theVolumeReportsTheCapabilitiesAndLimitsOfTheSpec() async throws {
        let (core, _) = try await FakeCore.make()
        let volume = MotteVolume(
            core: core, volumeID: FSVolume.Identifier(uuid: UUID()), name: FSFileName(string: "w"))
        let capabilities = volume.supportedVolumeCapabilities
        #expect(capabilities.supportsSymbolicLinks && capabilities.supports64BitObjectIDs)
        #expect(capabilities.supportsHiddenFiles && capabilities.doesNotSupportVolumeSizes)
        #expect(capabilities.caseFormat == .sensitive)
        #expect(!capabilities.supportsHardLinks)
        #expect(volume.maximumNameLength == 255 && volume.maximumLinkCount == 1)
        #expect(volume.maximumFileSize == 256 << 20 && volume.maximumXattrSize == 65536)
        #expect(!volume.truncatesLongNames && volume.enableOpenUnlinkEmulation)
    }

    @Test func everyAttributeAnAnswerHoldsIsSetIncludingFlagsOfZero() {
        var attributes = ItemAttributes()
        attributes.flags = 0
        attributes.size = 5
        let converted = fsAttributes(attributes)
        #expect(converted.isValid(.flags) && converted.flags == 0)
        #expect(converted.isValid(.size) && converted.size == 5)
        #expect(converted.supportsLimitedXAttrs)
    }

    @Test(arguments: [("read", UInt32(0)), ("write", 1), ("read write", 2), ("none", 0)])
    func anOpenSendsThePOSIXAccessModeNotTheFSKitModes(access: String, flags: UInt32) {
        var modes = FSVolume.OpenModes()
        if access.contains("read") { modes.insert(.read) }
        if access.contains("write") { modes.insert(.write) }
        #expect(posixAccessMode(modes) == flags)
    }

    @Test func aDirectoryOpensAndClosesWithoutARequestBecauseTheDaemonOpensFilesOnly() async throws {
        let (core, transport) = try await FakeCore.make()
        let volume = MotteVolume(
            core: core, volumeID: FSVolume.Identifier(uuid: UUID()), name: FSFileName(string: "w"))
        let directory = MotteItem(id: await core.root, kind: .directory)
        try await volume.openItem(directory, modes: .read)
        try await volume.closeItem(directory, modes: .read)
        let file = MotteItem(id: await core.root, kind: .file)
        try await volume.openItem(file, modes: .read)
        #expect(transport.ops.withLock { $0 } == ["hello", "open"])
    }
}
