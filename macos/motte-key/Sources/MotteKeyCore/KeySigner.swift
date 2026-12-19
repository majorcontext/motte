import CryptoKit
import Foundation

/// Signs under an ML-DSA-65 key. Its signatures verify with the context that the caller passes.
public protocol KeySigner: Sendable {
    var publicKey: Data { get }
    func sign(_ message: Data, context: Data) throws -> Data
}

/// An ML-DSA-65 key in memory. Tests use it in place of the Secure Enclave key.
public struct SoftwareSigner: KeySigner {
    private let key: MLDSA65.PrivateKey

    public init() throws {
        key = try MLDSA65.PrivateKey()
    }

    public var publicKey: Data { key.publicKey.rawRepresentation }

    public func sign(_ message: Data, context: Data) throws -> Data {
        try key.signature(for: message, context: context)
    }
}

public enum KeyID {
    /// The prefix and the hex of the first 16 bytes of the SHA-256 of the raw public key.
    public static func make(prefix: String, publicKey: Data) -> String {
        let digest = SHA256.hash(data: publicKey)
        return prefix + digest.prefix(16).map { String(format: "%02x", $0) }.joined()
    }

    public static func device(_ publicKey: Data) -> String { make(prefix: "dk_", publicKey: publicKey) }
    public static func agent(_ publicKey: Data) -> String { make(prefix: "ak_", publicKey: publicKey) }
}

public let publicKeyBytes = 1952
