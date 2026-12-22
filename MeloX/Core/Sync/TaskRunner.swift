import Foundation
import Observation
#if os(iOS)
import UIKit
#endif

/// Pulls whitelisted tasks from the sync receiver when the app becomes
/// active and executes them with MeloX's existing API layer.
///
/// Hard whitelist (re-validated app-side, never trust the server):
/// - playlist_add / playlist_remove: only against the locally
///   configured dedicated playlist ID; anything else is rejected.
/// - snapshot_request: only known snapshot kinds.
/// Everything else (like/favorite, other playlists, playback control,
/// arbitrary API) is rejected with a receipt and never executed.
@MainActor
final class TaskRunner {
    private nonisolated struct SyncTask: Decodable, Sendable {
        let id: String
        let type: String
        let playlistID: Int?
        let songIDs: [Int]?
        let kinds: [String]?

        enum CodingKeys: String, CodingKey {
            case id, type, kinds
            case playlistID = "playlist_id"
            case songIDs = "song_ids"
        }
    }

    private nonisolated struct TaskList: Decodable, Sendable {
        let tasks: [SyncTask]
    }

    private let api: NeteaseAPI
    private let snapshotSyncer: SnapshotSyncer
    private var isRunning = false
    private var lastRunAt: Date?
    // 本地任务账本防 ABA 复活：executed 的任务绝不重调网易云写接口，
    // 只补发回执。保留 7 天 >= 服务端 TTL 72h。
    private var ledger: [String: String] = [:]

    private var ledgerURL: URL {
        let base = FileManager.default.urls(
            for: .applicationSupportDirectory,
            in: .userDomainMask
        )[0]
        let dir = base.appendingPathComponent("MeloXSync", isDirectory: true)
        try? FileManager.default.createDirectory(
            at: dir,
            withIntermediateDirectories: true
        )
        return dir.appendingPathComponent("task-ledger.json")
    }

    private func loadLedger() {
        guard let data = try? Data(contentsOf: ledgerURL),
              let decoded = try? JSONDecoder().decode(
                  [String: String].self,
                  from: data
              )
        else { return }
        ledger = decoded
    }

    private func saveLedger() {
        if let data = try? JSONEncoder().encode(ledger) {
            try? data.write(to: ledgerURL, options: .atomic)
        }
    }

    init(api: NeteaseAPI, snapshotSyncer: SnapshotSyncer) {
        self.api = api
        self.snapshotSyncer = snapshotSyncer
        loadLedger()
    }

    func runIfNeeded(force: Bool = false) async {
        guard SyncSettings.shared.isActive, !isRunning else { return }
        if !force, let lastRunAt,
           Date().timeIntervalSince(lastRunAt) < 300 {
            return
        }
        isRunning = true
        defer {
            isRunning = false
            lastRunAt = Date()
        }

        let tasks: [SyncTask]
        do {
            let data = try await SyncClient.get(path: "v1/app/tasks")
            tasks = try JSONDecoder().decode(TaskList.self, from: data).tasks
        } catch {
            return
        }

        for task in tasks {
            if let state = ledger[task.id], state.hasPrefix("executed:") {
                let status = String(state.dropFirst("executed:".count))
                await report(
                    task,
                    status: status,
                    detail: "ledger replay, not re-executed"
                )
                ledger[task.id] = "acked"
                saveLedger()
                continue
            }
            ledger[task.id] = "claimed"
            saveLedger()
            await execute(task)
        }
        if !tasks.isEmpty {
            SyncSettings.shared.lastStatus =
                "已处理任务 \(tasks.count) 条 · \(Self.timeText())"
        }
    }

    private func execute(_ task: SyncTask) async {
        switch task.type {
        case "playlist_add", "playlist_remove":
            await executePlaylistTask(task)
        case "snapshot_request":
            let validKinds = Set(SnapshotSyncer.allKinds)
            let kinds = (task.kinds ?? []).filter { validKinds.contains($0) }
            guard !kinds.isEmpty else {
                await report(task, status: "rejected", detail: "no valid kinds")
                return
            }
            await snapshotSyncer.sync(kinds: kinds)
            await report(task, status: "done", detail: kinds.joined(separator: ","))
        default:
            await report(
                task,
                status: "rejected",
                detail: "task type not whitelisted"
            )
        }
    }

    private func executePlaylistTask(_ task: SyncTask) async {
        let configured = SyncSettings.shared.dedicatedPlaylistID
        guard configured > 0, task.playlistID == configured else {
            await report(
                task,
                status: "rejected",
                detail: "playlist_id does not match local configuration"
            )
            return
        }
        // 账号绑定 + 专用歌单归属校验：防串号、防误配红心歌单
        guard let profile = try? await api.accountProfile() else {
            await report(task, status: "failed", detail: "no account")
            return
        }
        let bound = SyncSettings.shared.boundUserID
        if bound == 0 {
            SyncSettings.shared.boundUserID = profile.id
        } else if bound != profile.id {
            await report(
                task,
                status: "rejected",
                detail: "account mismatch with bound user"
            )
            SyncSettings.shared.lastStatus = "账号与绑定不一致，同步已暂停"
            return
        }
        let playlists = (try? await api.userPlaylists(
            userID: profile.id
        )) ?? []
        var foundPlaylist: Playlist?
        for playlist in playlists where playlist.id == configured {
            foundPlaylist = playlist
            break
        }
        guard let dedicatedPlaylist = foundPlaylist else {
            await report(
                task,
                status: "rejected",
                detail: "DEDICATED_PLAYLIST_MISSING"
            )
            return
        }
        guard dedicatedPlaylist.creator?.userID == profile.id,
              !dedicatedPlaylist.subscribed,
              dedicatedPlaylist.name != "我喜欢的音乐"
        else {
            await report(
                task,
                status: "rejected",
                detail: "dedicated playlist not owned or is liked playlist"
            )
            return
        }
        let songIDs = task.songIDs ?? []
        guard !songIDs.isEmpty, songIDs.count <= 20,
              songIDs.allSatisfy({ $0 > 0 })
        else {
            await report(task, status: "rejected", detail: "bad song_ids")
            return
        }

        var done: [Int] = []
        var failed: [Int] = []
        for songID in songIDs {
            do {
                if task.type == "playlist_add" {
                    try await api.addSong(id: songID, toPlaylistID: configured)
                } else {
                    try await api.removeSong(
                        id: songID,
                        fromPlaylistID: configured
                    )
                }
                done.append(songID)
            } catch {
                // 幂等：已存在（add）/ 不存在（remove）视作成功。
                if await isInDesiredState(
                    songID: songID,
                    playlistID: configured,
                    wantPresent: task.type == "playlist_add"
                ) {
                    done.append(songID)
                } else {
                    failed.append(songID)
                }
            }
        }
        await report(
            task,
            status: failed.isEmpty ? "done" : "failed",
            detail: "done=\(done.count) failed=\(failed.count)"
        )
    }

    private func isInDesiredState(
        songID: Int,
        playlistID: Int,
        wantPresent: Bool
    ) async -> Bool {
        guard let playlist = try? await api.playlist(
            id: playlistID,
            trackLimit: 0
        ) else { return false }
        var present = false
        for reference in playlist.trackIDs where reference.id == songID {
            present = true
            break
        }
        return present == wantPresent
    }

    private func report(_ task: SyncTask, status: String, detail: String) async {
        ledger[task.id] = "executed:\(status)"
        saveLedger()
        try? await SyncClient.post(
            path: "v1/app/tasks/\(task.id)/result",
            json: ["status": status, "detail": detail]
        )
    }

    private nonisolated static func timeText() -> String {
        let formatter = DateFormatter()
        formatter.dateFormat = "HH:mm"
        return formatter.string(from: Date())
    }
}

/// Coordinates the sync channel lifecycle from the app scene phase.
@MainActor
@Observable
final class SyncCoordinator {
    private let snapshotSyncer: SnapshotSyncer
    private let taskRunner: TaskRunner

    init(api: NeteaseAPI) {
        let syncer = SnapshotSyncer(api: api)
        snapshotSyncer = syncer
        taskRunner = TaskRunner(api: api, snapshotSyncer: syncer)
    }

    private var lastActiveAt: Date?

    func appBecameActive() {
        guard SyncSettings.shared.isActive else { return }
        // 前台切回冷却 10 分钟；冷启动延迟 2.5 秒再同步。
        if let lastActiveAt,
           Date().timeIntervalSince(lastActiveAt) < 600 {
            return
        }
        lastActiveAt = Date()
        Task {
            try? await Task.sleep(nanoseconds: 2_500_000_000)
            // 优先级：埋点上报 → 任务执行/回执 → 增量快照
            await PlayEventLogger.shared.flush()
            await taskRunner.runIfNeeded()
            await snapshotSyncer.syncIfStale()
        }
    }

    func appEnteredBackground() {
        #if os(iOS)
        let box = BackgroundTaskBox()
        box.id = UIApplication.shared.beginBackgroundTask {
            UIApplication.shared.endBackgroundTask(box.id)
        }
        Task {
            await PlayEventLogger.shared.flush()
            await taskRunner.runIfNeeded()
            UIApplication.shared.endBackgroundTask(box.id)
        }
        #else
        Task {
            await PlayEventLogger.shared.flush()
        }
        #endif
    }

    func manualSync() {
        Task {
            await PlayEventLogger.shared.flush()
            await taskRunner.runIfNeeded(force: true)
            // 手动同步强制全量：绕过 TTL，预算给足全部 kind
            // （仍在 SnapshotSyncer 内串行错峰 0.5s 防风控）。
            await snapshotSyncer.sync(
                kinds: SnapshotSyncer.allKinds,
                budget: SnapshotSyncer.allKinds.count + 1
            )
        }
    }
}

#if os(iOS)
/// Holds the background-task identifier so the expiration handler and
/// the flush task can share it without capturing a mutable var.
private nonisolated final class BackgroundTaskBox: @unchecked Sendable {
    var id: UIBackgroundTaskIdentifier = .invalid
}
#endif
