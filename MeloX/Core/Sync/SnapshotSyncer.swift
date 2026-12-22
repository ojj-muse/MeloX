import Foundation

/// Uploads listening snapshots reusing MeloX's existing API layer.
/// Cookie never leaves the phone; only song metadata is uploaded.
///
/// 节流（反重力审查 P0）：禁止打开即全量并发拉取。
/// - 分类型 TTL：日推 20h、排行 6d、最近播放 6h、专用歌单明细 1h；
/// - 红心/歌单清单先用歌单指纹（id:trackCount）变更探测，未变不拉红心；
/// - 串行错峰 0.5s，单次启动 API 预算上限 4 次；
/// - 从未成功过的 kind 优先级最高，并按最近尝试时间轮转防饿死；
/// - payload 顶层键必须在接收端 schema 白名单内（songs/items 等），
///   否则接收端 400 拒收（2026-12-23 liked/ranking/playlists/
///   playlist_detail 因此从未到达，daily/recent 因用 songs 而正常）。
@MainActor
final class SnapshotSyncer {
    nonisolated static let allKinds = [
        "daily", "liked", "recent",
        "ranking_week", "ranking_all", "playlists", "playlist_detail",
    ]

    private nonisolated static let ttl: [String: TimeInterval] = [
        "daily": 20 * 3_600,
        "recent": 6 * 3_600,
        "ranking_week": 6 * 86_400,
        "ranking_all": 6 * 86_400,
        "liked": 6 * 3_600,
        "playlists": 6 * 3_600,
        "playlist_detail": 3_600,
    ]

    private let api: NeteaseAPI
    private var isSyncing = false
    private let defaults = UserDefaults.standard

    init(api: NeteaseAPI) {
        self.api = api
    }

    func syncIfStale() async {
        guard SyncSettings.shared.isActive, !isSyncing else { return }
        // 先在 MainActor 上预计算逾期比，排序闭包只读本地字典，
        // 不在 nonisolated 闭包里调用 MainActor 隔离的 lastSync。
        let now = Date()
        var ratios: [String: Double] = [:]
        for kind in Self.allKinds {
            if let last = lastSync(kind) {
                ratios[kind] = now.timeIntervalSince(last)
                    / (Self.ttl[kind] ?? 21_600)
            } else {
                ratios[kind] = 1e9
            }
        }
        // ratio >= 1 即已过 TTL。排序防饿死：从未成功过的 kind 最优先，
        // 其间按最近尝试时间升序轮转（失败的 kind 不会长期占满预算
        // 挤掉排在后面的 kind）；已成功过的按逾期比降序。
        var attempts: [String: Double] = [:]
        var neverSynced: [String: Bool] = [:]
        for kind in Self.allKinds {
            attempts[kind] = defaults.double(
                forKey: "melox.sync.snapshotAttempt.\(kind)"
            )
            neverSynced[kind] = lastSync(kind) == nil
        }
        let due = Self.allKinds
            .filter { (ratios[$0] ?? 0) >= 1 }
            .sorted { lhs, rhs in
                let lhsNever = neverSynced[lhs] ?? false
                let rhsNever = neverSynced[rhs] ?? false
                if lhsNever != rhsNever { return lhsNever }
                if lhsNever {
                    return (attempts[lhs] ?? 0) < (attempts[rhs] ?? 0)
                }
                return (ratios[lhs] ?? 0) > (ratios[rhs] ?? 0)
            }
        guard !due.isEmpty else { return }
        await sync(kinds: due, budget: 4)
    }

    func sync(kinds: [String], budget: Int = 8) async {
        guard SyncSettings.shared.isActive, !isSyncing else { return }
        isSyncing = true
        defer { isSyncing = false }

        var succeeded: [String] = []
        var failed: [String] = []
        var userID: Int?
        var remaining = budget
        // 专用歌单明细优先（识别手动删歌=强负向），其余按原序。
        let ordered = kinds.sorted {
            ($0 == "playlist_detail" ? 0 : 1) < ($1 == "playlist_detail" ? 0 : 1)
        }

        for kind in ordered where Self.allKinds.contains(kind) {
            guard remaining > 0 else { break }
            defaults.set(
                Date().timeIntervalSince1970,
                forKey: "melox.sync.snapshotAttempt.\(kind)"
            )
            do {
                let (payload, apiCalls, resolvedUserID) = try await fetch(
                    kind: kind,
                    cachedUserID: userID
                )
                userID = resolvedUserID
                remaining -= apiCalls
                guard let payload else {
                    // 指纹未变，跳过上传但刷新 TTL。
                    markSynced(kind)
                    continue
                }
                try await SyncClient.post(
                    path: "v1/app/snapshot",
                    json: [
                        "kind": kind,
                        "taken_at": Date().timeIntervalSince1970,
                        "payload": payload,
                    ]
                )
                markSynced(kind)
                succeeded.append(kind)
            } catch {
                failed.append("\(kind):\(Self.errorText(error))")
            }
            try? await Task.sleep(nanoseconds: 500_000_000)
        }

        if !succeeded.isEmpty {
            SyncSettings.shared.lastSnapshotAt = Date()
        }
        SyncSettings.shared.lastStatus =
            "快照同步 成功 \(succeeded.count)"
            + (failed.isEmpty ? "" : "（失败: \(failed.joined(separator: ","))）")
            + " · \(Self.timeText())"
    }

    private func lastSync(_ kind: String) -> Date? {
        let value = defaults.double(forKey: "melox.sync.snapshot.\(kind)")
        return value > 0 ? Date(timeIntervalSince1970: value) : nil
    }

    private func markSynced(_ kind: String) {
        defaults.set(
            Date().timeIntervalSince1970,
            forKey: "melox.sync.snapshot.\(kind)"
        )
    }

    /// Returns (payload, apiCallsUsed, resolvedUserID);
    /// payload nil = unchanged, skip upload.
    private func fetch(
        kind: String,
        cachedUserID: Int?
    ) async throws -> ([String: Any]?, Int, Int?) {
        var userID = cachedUserID
        switch kind {
        case "daily":
            let songs = try await api.dailySongs()
            return (["songs": songs.map(Self.songPayload)], 1, userID)
        case "recent":
            let songs = try await api.recentSongs(limit: 100)
            return (["songs": songs.map(Self.songPayload)], 1, userID)
        case "liked":
            let uid = try await resolveUserID(cached: userID)
            userID = uid
            let ids = try await api.likedSongIDs(userID: uid)
            return (["items": ids], 1, userID)
        case "ranking_week":
            let uid = try await resolveUserID(cached: userID)
            userID = uid
            let records = try await api.userPlayRecords(
                userID: uid,
                period: .week
            )
            var recordPayloads: [[String: Any]] = []
            for record in records {
                recordPayloads.append(Self.recordPayload(record))
            }
            return (["items": recordPayloads], 1, userID)
        case "ranking_all":
            let uid = try await resolveUserID(cached: userID)
            userID = uid
            let records = try await api.userPlayRecords(
                userID: uid,
                period: .allTime
            )
            var recordPayloads: [[String: Any]] = []
            for record in records {
                recordPayloads.append(Self.recordPayload(record))
            }
            return (["items": recordPayloads], 1, userID)
        case "playlists":
            let uid = try await resolveUserID(cached: userID)
            userID = uid
            let playlists = try await api.userPlaylists(userID: uid)
            var fingerprintParts: [String] = []
            for playlist in playlists {
                fingerprintParts.append(
                    "\(playlist.id):\(playlist.trackCount)"
                )
            }
            let fingerprint = fingerprintParts.joined(separator: ",")
            let key = "melox.sync.playlistsFingerprint"
            if defaults.string(forKey: key) == fingerprint,
               lastSync("playlists") != nil {
                return (nil, 1, userID)
            }
            defaults.set(fingerprint, forKey: key)
            var playlistPayloads: [[String: Any]] = []
            for playlist in playlists {
                playlistPayloads.append([
                    "id": playlist.id,
                    "name": playlist.name,
                    "track_count": playlist.trackCount,
                    "subscribed": playlist.subscribed,
                ])
            }
            return (["items": playlistPayloads], 1, userID)
        case "playlist_detail":
            let dedicated = SyncSettings.shared.dedicatedPlaylistID
            guard dedicated > 0 else { return (nil, 0, userID) }
            let playlist = try await api.playlist(
                id: dedicated,
                trackLimit: 500
            )
            var trackIDs: [Int] = []
            for reference in playlist.trackIDs {
                trackIDs.append(reference.id)
            }
            return ([
                "playlist_id": dedicated,
                "name": playlist.name,
                "track_count": playlist.trackCount,
                "songs": playlist.tracks.map(Self.songPayload),
                "items": trackIDs,
            ], 1, userID)
        default:
            return (nil, 0, userID)
        }
    }

    private func resolveUserID(cached: Int?) async throws -> Int {
        if let cached { return cached }
        let profile = try await api.accountProfile()
        let bound = SyncSettings.shared.boundUserID
        if bound == 0 {
            SyncSettings.shared.boundUserID = profile.id
        } else if bound != profile.id {
            SyncSettings.shared.lastStatus = "账号与绑定不一致，同步已暂停"
            throw SyncClient.SyncError.inactive
        }
        return profile.id
    }

    private nonisolated static func songPayload(_ song: Song) -> [String: Any] {
        [
            "id": song.id,
            "title": song.name,
            "artist": song.artists.map(\.name).joined(separator: "/"),
            "album": song.album?.name ?? "",
            "duration_s": Double(song.durationMS) / 1_000,
        ]
    }

    private static func recordPayload(_ record: UserPlayRecord) -> [String: Any] {
        var payload = songPayload(record.song)
        payload["play_count"] = record.playCount
        if let score = record.score {
            payload["score"] = score
        }
        return payload
    }

    /// 设置页状态行可见的失败原因（不含任何凭据/响应体）。
    private nonisolated static func errorText(_ error: Error) -> String {
        if let syncError = error as? SyncClient.SyncError {
            switch syncError {
            case .badStatus(let code):
                return code > 0 ? "HTTP \(code)" : "网络错误"
            case .inactive:
                return "未激活或账号不一致"
            }
        }
        let text = (error as NSError).localizedDescription
        return String(text.prefix(40))
    }

    private nonisolated static func timeText() -> String {
        let formatter = DateFormatter()
        formatter.dateFormat = "HH:mm"
        return formatter.string(from: Date())
    }
}
