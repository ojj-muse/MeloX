import Foundation
import Observation
import Security

/// Settings for the optional Muse sync channel (playback telemetry,
/// listening snapshots, whitelisted playlist tasks).
///
/// Hard boundaries:
/// - Disabled by default; only active when the user enables it AND fills
///   in an endpoint + token in the settings page.
/// - The token lives in the Keychain, never in UserDefaults or the repo.
/// - Nothing here reads or transmits the NetEase cookie/session.
@MainActor
@Observable
final class SyncSettings {
    static let shared = SyncSettings()

    private enum Keys {
        static let enabled = "melox.sync.enabled"
        static let endpoint = "melox.sync.endpoint"
        static let dedicatedPlaylistID = "melox.sync.dedicatedPlaylistID"
        static let installID = "melox.sync.installID"
        static let lastSnapshotAt = "melox.sync.lastSnapshotAt"
        static let lastStatus = "melox.sync.lastStatus"
        static let boundUserID = "melox.sync.boundUserID"
    }

    private let defaults: UserDefaults

    var isEnabled: Bool {
        didSet { defaults.set(isEnabled, forKey: Keys.enabled) }
    }

    var endpoint: String {
        didSet { defaults.set(endpoint, forKey: Keys.endpoint) }
    }

    /// The ONLY playlist remote tasks may modify. 0 = not configured,
    /// in which case every playlist task is rejected app-side.
    var dedicatedPlaylistID: Int {
        didSet { defaults.set(dedicatedPlaylistID, forKey: Keys.dedicatedPlaylistID) }
    }

    var lastStatus: String {
        didSet { defaults.set(lastStatus, forKey: Keys.lastStatus) }
    }

    /// 网易云账号绑定：首次同步锁定，之后不一致暂停同步防串号。
    var boundUserID: Int {
        didSet { defaults.set(boundUserID, forKey: Keys.boundUserID) }
    }

    private(set) var installID: String

    var lastSnapshotAt: Date? {
        get {
            let value = defaults.double(forKey: Keys.lastSnapshotAt)
            return value > 0 ? Date(timeIntervalSince1970: value) : nil
        }
        set {
            defaults.set(newValue?.timeIntervalSince1970 ?? 0, forKey: Keys.lastSnapshotAt)
        }
    }

    init(defaults: UserDefaults = .standard) {
        self.defaults = defaults
        isEnabled = defaults.bool(forKey: Keys.enabled)
        endpoint = defaults.string(forKey: Keys.endpoint) ?? ""
        dedicatedPlaylistID = defaults.integer(forKey: Keys.dedicatedPlaylistID)
        lastStatus = defaults.string(forKey: Keys.lastStatus) ?? ""
        boundUserID = defaults.integer(forKey: Keys.boundUserID)
        if let existing = defaults.string(forKey: Keys.installID), !existing.isEmpty {
            installID = existing
        } else {
            let generated = UUID().uuidString
            defaults.set(generated, forKey: Keys.installID)
            installID = generated
        }
    }

    var token: String {
        get { SyncKeychain.read() ?? "" }
        set { SyncKeychain.write(newValue) }
    }

    var baseURL: URL? {
        let trimmed = endpoint.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty,
              let url = URL(string: trimmed),
              url.scheme == "https",
              url.host != nil
        else { return nil }
        return url
    }

    var isActive: Bool {
        isEnabled && baseURL != nil && !token.isEmpty
    }
}

private nonisolated enum SyncKeychain {
    private static let service = "moye.MeloX.sync"
    private static let account = "sync-token"

    static func read() -> String? {
        let query: [String: Any] = [
            kSecClass as String: kSecClassGenericPassword,
            kSecAttrService as String: service,
            kSecAttrAccount as String: account,
            kSecReturnData as String: true,
            kSecMatchLimit as String: kSecMatchLimitOne,
        ]
        var item: CFTypeRef?
        guard SecItemCopyMatching(query as CFDictionary, &item) == errSecSuccess,
              let data = item as? Data
        else { return nil }
        return String(data: data, encoding: .utf8)
    }

    static func write(_ value: String) {
        let query: [String: Any] = [
            kSecClass as String: kSecClassGenericPassword,
            kSecAttrService as String: service,
            kSecAttrAccount as String: account,
        ]
        SecItemDelete(query as CFDictionary)
        guard !value.isEmpty, let data = value.data(using: .utf8) else { return }
        var attributes = query
        attributes[kSecValueData as String] = data
        attributes[kSecAttrAccessible as String] =
            kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly
        SecItemAdd(attributes as CFDictionary, nil)
    }
}

/// Minimal HTTP client for the sync receiver. Sends only the sync Bearer
/// token; never any NetEase credential or header.
@MainActor
enum SyncClient {
    nonisolated enum SyncError: Error, Sendable {
        case inactive
        case badStatus(Int)
    }

    static func post(path: String, json: [String: Any]) async throws {
        let settings = SyncSettings.shared
        guard settings.isActive, let base = settings.baseURL else {
            throw SyncError.inactive
        }
        var request = URLRequest(url: base.appendingPathComponent(path))
        request.httpMethod = "POST"
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.setValue(
            "Bearer \(settings.token)",
            forHTTPHeaderField: "Authorization"
        )
        request.httpBody = try JSONSerialization.data(withJSONObject: json)
        request.timeoutInterval = 30
        let (_, response) = try await URLSession.shared.data(for: request)
        guard let http = response as? HTTPURLResponse else {
            throw SyncError.badStatus(-1)
        }
        guard (200..<300).contains(http.statusCode) else {
            throw SyncError.badStatus(http.statusCode)
        }
    }

    static func get(path: String) async throws -> Data {
        let settings = SyncSettings.shared
        guard settings.isActive, let base = settings.baseURL else {
            throw SyncError.inactive
        }
        var request = URLRequest(url: base.appendingPathComponent(path))
        request.setValue(
            "Bearer \(settings.token)",
            forHTTPHeaderField: "Authorization"
        )
        request.timeoutInterval = 30
        let (data, response) = try await URLSession.shared.data(for: request)
        guard let http = response as? HTTPURLResponse else {
            throw SyncError.badStatus(-1)
        }
        guard (200..<300).contains(http.statusCode) else {
            throw SyncError.badStatus(http.statusCode)
        }
        return data
    }
}
