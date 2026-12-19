import Foundation

/// A JSON object whose members keep the order of the caller. The signature covers these bytes, so the order is the wire format.
struct JSONObject {
    enum Value {
        case string(String)
        case int(Int64)
        case strings([String]?)
    }

    private var members: [(String, Value)] = []

    mutating func add(_ name: String, _ value: Value) {
        members.append((name, value))
    }

    func encoded() -> String {
        "{" + members.map { quote($0.0) + ":" + render($0.1) }.joined(separator: ",") + "}"
    }

    private func render(_ value: Value) -> String {
        switch value {
        case .string(let s): return quote(s)
        case .int(let n): return String(n)
        case .strings(nil): return "null"
        case .strings(let list?): return "[" + list.map(quote).joined(separator: ",") + "]"
        }
    }

    private func quote(_ text: String) -> String {
        var out = "\""
        for scalar in text.unicodeScalars {
            switch scalar {
            case "\"": out += "\\\""
            case "\\": out += "\\\\"
            case "\n": out += "\\n"
            case "\r": out += "\\r"
            case "\t": out += "\\t"
            default:
                if scalar.value < 0x20 {
                    out += String(format: "\\u%04x", scalar.value)
                } else {
                    out.unicodeScalars.append(scalar)
                }
            }
        }
        return out + "\""
    }
}

enum Base64URL {
    static func encode(_ data: Data) -> String {
        data.base64EncodedString()
            .replacingOccurrences(of: "+", with: "-")
            .replacingOccurrences(of: "/", with: "_")
            .replacingOccurrences(of: "=", with: "")
    }

    static func decode(_ text: String) -> Data? {
        var s = text.replacingOccurrences(of: "-", with: "+").replacingOccurrences(of: "_", with: "/")
        s += String(repeating: "=", count: (4 - s.count % 4) % 4)
        return Data(base64Encoded: s)
    }
}
