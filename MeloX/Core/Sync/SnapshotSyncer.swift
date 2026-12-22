import Foundation

/// Uploads listening snapshots (daily recommendations, liked IDs,
/// recent plays, play rankings, playlist list) to the sync receiver,
/// reusing MeloX's existing API layer and login session. The NetEase
/// cookie never leaves the phone; only song metadata is uploaded.
@MainActor
final class SnapshotSyncer {
    static let allKinds = [
        "daily", "liked", "recent",
        "ranking_week", "ranking_all", "playlists",
    ]

    private let api: NeteaseAPI
    private var isSyncing = false

    init(api: NeteaseAPI) {
        self.api = api
    }

    /// Syncs when the app becomes active and the last snapshot is
    /// older than 6 hours (or never happened).
    func syncIfStale() async {
        guard SyncSettings.shared.isActive, !isSyncing else { return }
        if let last = SyncSettings.shared.lastSnapshotAt,
           Date().timeIntervalSince(last) < 6 * 3_600 {
            return
        }
        await sync(kinds: Self.allKinds)
    }

    func sync(kinds: [String]) async {
        guard SyncSettings.shared.isActive, !isSyncing else { return }
        isSyncing = true
        defer { isSyncing = false }

        var succeeded: [String] = []
        var failed: [String] = []
        var userID: Int?

        for kind in kinds where Self.allKinds.contains(kind) {
            do {
                let payload = try await fetch(kind: kind, userID: &userID)
                try await SyncClient.post(
                    path: "v1/snapshot",
                    json: [
                        "kind": kind,
                        "taken_at": Date().timeIntervalSince1970,
                        "payload": payload,
                    ]
                )
                succeeded.append(kind)
            } catch {
                failed.append(kind)
            }
        }

        if !succeeded.isEmpty {
            SyncSettings.shared.lastSnapshotAt = Date()
        }
        SyncSettings.shared.lastStatus =
            "快照同步 成功 \(succeeded.count)/\(kinds.count)"
            + (failed.isEmpty ? "" : "（失败: \(failed.joined(separator: ","))）")
            + " · \(Self.timeText())"
    }

    private func fetch(
        kind: String,
        userID: inout Int?
    ) async throws -> [String: Any] {
        switch kind {
        case "daily":
            let songs = try await api.dailySongs()
            return ["songs": songs.map(Self.songPayload)]
        case "recent":
            let songs = try await api.recentSongs(limit: 100)
            return ["songs": songs.map(Self.songPayload)]
        case "liked":
            let uid = try await resolveUserID(&userID)
            let ids = try await api.likedSongIDs(userID: uid)
            return ["song_ids": ids]
        case "ranking_week":
            let uid = try await resolveUserID(&userID)
            let records = try await api.userPlayRecords(
                userID: uid,
                period: .week
            )
            return ["records": records.map(Self.recordPayload)]
        case "ranking_all":
            let uid = try await resolveUserID(&userID)
            let records = try await api.userPlayRecords(
                userID: uid,
                period: .allTime
            )
            return ["records": records.map(Self.recordPayload)]
        case "playlists":
            let uid = try await resolveUserID(&userID)
            let playlists = try await api.userPlaylists(userID: uid)
            return [
                "playlists": playlists.map { playlist in
                    [
                        "id": playlist.id,
                        "name": playlist.name,
                        "track_count": playlist.trackCount,
                        "subscribed": playlist.subscribed,
                    ] as [String: Any]
                }
            ]
        default:
            return [:]
        }
    }

    private func resolveUserID(_ cached: inout Int?) async throws -> Int {
        if let cached { return cached }
        let profile = try await api.accountProfile()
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
