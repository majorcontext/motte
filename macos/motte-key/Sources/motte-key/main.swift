import Foundation
import MotteKeyCore

func keyStore() -> KeyStore {
    let env = ProcessInfo.processInfo.environment
    if let dir = env["MOTTE_KEY_DIR"], !dir.isEmpty {
        return KeyStore(directory: URL(fileURLWithPath: dir, isDirectory: true))
    }
    let home = env["HOME"] ?? NSHomeDirectory()
    return KeyStore(directory: URL(fileURLWithPath: home).appendingPathComponent("Library/Application Support/motte-key", isDirectory: true))
}

func readAll(_ path: String) throws -> String {
    let data = path == "-" ? FileHandle.standardInput.readDataToEndOfFile() : try Data(contentsOf: URL(fileURLWithPath: path))
    return String(decoding: data, as: UTF8.self)
}

func write(_ data: Data, to handle: FileHandle) throws {
    try handle.write(contentsOf: data)
}

func run(_ args: [String]) throws {
    let store = keyStore()
    let now = Int64(Date().timeIntervalSince1970)
    switch try Command.parse(args) {
    case .initKey(let force):
        let signer = try EnclaveSigner()
        try store.saveKey(signer.dataRepresentation, replace: force)
        print(signer.publicKey.base64EncodedString())
        FileHandle.standardError.write(Data("kid \(KeyID.device(signer.publicKey))\n".utf8))
    case .publicKey:
        print(try EnclaveSigner(dataRepresentation: store.loadKey()).publicKey.base64EncodedString())
    case .sign(let context):
        let signer = try EnclaveSigner(dataRepresentation: store.loadKey())
        let message = FileHandle.standardInput.readDataToEndOfFile()
        try write(try signer.sign(message, context: Data(context.utf8)), to: .standardOutput)
    case .delegate(let a):
        let signer = try EnclaveSigner(dataRepresentation: store.loadKey())
        let agentKey = try Delegation.parseAgentKey(try readAll(a.agentKey))
        print(try Delegation.mint(
            signer: signer, agentKey: agentKey, principal: a.principal, scopes: a.scopes, repos: a.repos, label: a.label, ttl: a.ttl, now: now))
    case .credentialGet:
        let request = CredentialRequest(parsing: String(decoding: FileHandle.standardInput.readDataToEndOfFile(), as: UTF8.self))
        let config = try store.loadConfig()
        guard config.hosts.contains(where: { $0.host == request.host }) else { return }
        let signer = try EnclaveSigner(dataRepresentation: store.loadKey())
        if let reply = try CredentialHelper.answer(request, config: config, signer: signer, now: now) {
            try write(Data(reply.utf8), to: .standardOutput)
        }
    case .credentialIgnored:
        return
    }
}

do {
    try run(Array(CommandLine.arguments.dropFirst()))
} catch {
    FileHandle.standardError.write(Data("motte-key: \(error)\n".utf8))
    exit((error as? MotteKeyError)?.exitCode ?? 1)
}
