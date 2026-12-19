import CryptoKit
import Foundation
import MotteKeyCore

/// The Secure Enclave key. The blob in `dataRepresentation` works only on the chip that made it.
struct EnclaveSigner: KeySigner {
    private let key: SecureEnclave.MLDSA65.PrivateKey

    /// A new key with the default access control: kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly, no flags, no user presence.
    init() throws {
        key = try SecureEnclave.MLDSA65.PrivateKey()
    }

    init(dataRepresentation: Data) throws {
        key = try SecureEnclave.MLDSA65.PrivateKey(dataRepresentation: dataRepresentation)
    }

    var dataRepresentation: Data { key.dataRepresentation }
    var publicKey: Data { key.publicKey.rawRepresentation }

    func sign(_ message: Data, context: Data) throws -> Data {
        try key.signature(for: message, context: context)
    }
}
