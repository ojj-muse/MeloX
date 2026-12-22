import Foundation

/// Uploads listening snapshots reusing MeloX's existing API layer.
/// Cookie never leaves the phone; only song metadata is uploaded.
///
/// 节流（反重力审查 P0）：禁止打开即全量并发拉取。
/// - 分类型 TTL：日推 20h、排行 6d、最近播放 6h、专用歌单明细 1h；
/// - 红心/歌单清单先用歌单指纹（id:trackCount）变更探测，未变不拉红心；
/// - 串行错峰 0.5s，单次启动 API 预算上限 4 次。
@MainActor
final class SnapshotSyncer {
    static let allKinds = [
        "daily", "liked", "recent",
        "ranking_week", "ranking_all", "playlists", "playlist_detail",
    ]

    private static let ttl: [String: TimeInterval] = [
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
        let due = Self.allKinds.filter { kind in
            guard let last = lastSync(kind) else { return true }
            return Date().timeIntervalSince(last) >= (Self.ttl[kind] ?? 21_600)
        }.sorted { a, b in
            // 逾期比降序防饿死
            func ratio(_ kind: String) -> Double {
                guard let last = lastSync(kind) else { return 1e9 }
                return Date().timeIntervalSince(last)
                    / (Self.ttl[kind] ?? 21_600)
            }
            return ratio(a) > ratio(b)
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
            do {
                let (payload, apiCalls) = try await fetch(
                    kind: kind,
                    userID: &userID
                )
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
                failed.append(kind)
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

    /// Returns (payload, apiCallsUsed); payload nil = unchanged, skip upload.
    private func fetch(
        kind: String,
        userID: inout Int?
    ) async throws -> ([String: Any]?, Int) {
        switch kind {
        case "daily":
            let songs = try await api.dailySongs()
            return (["songs": songs.map(Self.songPayload)], 1)
        case "recent":
            let songs = try await api.recentSongs(limit: 100)
            return (["songs": songs.map(Self.songPayload)], 1)
        case "liked":
            let uid = try await resolveUserID(&userID)
            let ids = try await api.likedSongIDs(userID: uid)
            return (["song_ids": ids], 1)
        case "ranking_week":
            let uid = try await resolveUserID(&userID)
            let records = try await api.userPlayRecords(
                userID: uid,
                period: .week
            )
            return (["records": records.map(Self.recordPayload)], 1)
        case "ranking_all":
            let uid = try await resolveUserID(&userID)
            let records = try await api.userPlayRecords(
                userID: uid,
                period: .allTime
            )
            return (["records": records.map(Self.recordPayload)], 1)
        case "playlists":
            let uid = try await resolveUserID(&userID)
            let playlists = try await api.userPlaylists(userID: uid)
            let fingerprint = playlists
                .map { "\($0.id):\($0.trackCount)" }
                .joined(separator: ",")
            let key = "melox.sync.playlistsFingerprint"
            if defaults.string(forKey: key) == fingerprint,
               lastSync("playlists") != nil {
                return (nil, 1)
            }
            defaults.set(fingerprint, forKey: key)
            return ([
                "playlists": playlists.map { playlist in
                    [
                        "id": playlist.id,
                        "name": playlist.name,
                        "track_count": playlist.trackCount,
                        "subscribed": playlist.subscribed,
                    ] as [String: Any]
                }
            ], 1)
        case "playlist_detail":
            let dedicated = SyncSettings.shared.dedicatedPlaylistID
            guard dedicated > 0 else { return (nil, 0) }
            let playlist = try await api.playlist(
                id: dedicated,
                trackLimit: 500
            )
            return ([
                "playlist_id": dedicated,
                "name": playlist.name,
                "track_count": playlist.trackCount,
                "songs": playlist.tracks.map(Self.songPayload),
                "track_ids": playlist.trackIDs.map(\.id),
            ], 1)
        default:
            return (nil, 0)
        }
    }

    private func resolveUserID(_ cached: inout Int?) async throws -> Int {
        if let cached { return cached }
        let profile = try await api.accountProfile()
        let bound = SyncSettings.shared.boundUserID
        if bound == 0 {
            SyncSettings.shared.boundUserID = profile.id
        } else if bound != profile.id {
            SyncSettings.shared.lastStatus = "账号与绑定不一致，同步已暂停"
            throw SyncClient.SyncError.inactive
        }
        cached = profile.id
        return profile.id
    }

    private static func songPayload(_ song: Song) -> [String: Any] {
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

    private static func timeText() -> String {
        let formatter = DateFormatter()
        formatter.dateFormat = "HH:mm"
        return formatter.string(from: Date())
    }
}
