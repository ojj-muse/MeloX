import Foundation
import Observation
#if os(iOS)
import UIKit
import os
#endif

/// Pulls whitelisted tasks from the sync receiver when the app becomes
/// active and executes them with MeloX's existing API layer.
///
/// Hard whitelist (re-validated app-side, never trust the server):
/// - playlist_add / playlist_remove: only against the locally
///   configured dedicated playlist ID; anything else is rejected.
/// - snapshot_request: only known snapshot kinds.
/// - search_song: read-only candidate search (id/title/artist/album/
///   duration/fee/playable), writes nothing anywhere.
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
        let query: String?
        let limit: Int?

        enum CodingKeys: String, CodingKey {
            case id, type, kinds, query, limit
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
            try? data.write(
                to: ledgerURL,
                options: [
                    .atomic,
                    .completeFileProtectionUntilFirstUserAuthentication,
                ]
            )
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
        case "search_song":
            await executeSearchTask(task)
        case "snapshot_request":
            let validKinds = Set(SnapshotSyncer.allKinds)
            let kinds = (task.kinds ?? []).filter { validKinds.contains($0) }
            guard !kinds.isEmpty else {
                await report(task, status: "rejected", detail: "no valid kinds")
                return
            }
            let ran = await snapshotSyncer.sync(kinds: kinds, force: true)
            await report(
                task,
                status: ran ? "done" : "failed",
                detail: ran
                    ? kinds.joined(separator: ",")
                    : "snapshot sync busy or inactive"
            )
        default:
            await report(
                task,
                status: "rejected",
                detail: "task type not whitelisted"
            )
        }
    }

    /// Read-only candidate verification: search by keyword and report
    /// candidates so the server can confirm a real song_id, its
    /// title/artist and playability before any playlist_add is built.
    /// No writes: no playlist, like, playback or history mutation.
    private func executeSearchTask(_ task: SyncTask) async {
        let query = (task.query ?? "").trimmingCharacters(
            in: .whitespacesAndNewlines
        )
        guard !query.isEmpty, query.count <= 100 else {
            await report(task, status: "rejected", detail: "bad query")
            return
        }
        let limit = min(max(task.limit ?? 10, 1), 20)
        do {
            let payload = try await api.search(
                query,
                kind: .songs,
                limit: limit
            )
            var candidates: [[String: Any]] = []
            for song in payload.songs ?? [] where song.id > 0 {
                var item: [String: Any] = [
                    "id": song.id,
                    "title": song.name,
                    "artist": song.artistText,
                    "duration_s": song.durationMS / 1_000,
                ]
                if let album = song.album {
                    item["album"] = album.name
                }
                if let fee = song.fee {
                    item["fee"] = fee
                } else {
                    item["fee"] = NSNull()
                }
                // Playable only when the search payload actually
                // carries audio-resource info; unknown stays null
                // rather than guessing from fee.
                if let supports = song.audioAvailability.supports(
                    apiLevel: "standard"
                ) {
                    item["playable"] = supports
                } else {
                    item["playable"] = NSNull()
                }
                candidates.append(item)
                if candidates.count >= limit { break }
            }
            await report(
                task,
                status: "done",
                detail: "candidates=\(candidates.count)",
                data: candidates
            )
        } catch {
            await report(task, status: "failed", detail: "search failed")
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

    private func report(
        _ task: SyncTask,
        status: String,
        detail: String,
        data: [[String: Any]]? = nil
    ) async {
        ledger[task.id] = "executed:\(status)"
        saveLedger()
        var json: [String: Any] = ["status": status, "detail": detail]
        if let data {
            json["data"] = data
        }
        try? await SyncClient.post(
            path: "v1/app/tasks/\(task.id)/result",
            json: json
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
    // 整条同步序列 single-flight：前台/手动/后台触发互斥，
    // 手动同步撞上正在跑的序列时排队补跑一次全量，不丢弃。
    private var isSequenceRunning = false
    private var pendingManualSync = false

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
            await runSequence(manual: false)
        }
    }

    func appEnteredBackground() {
        #if os(iOS)
        let box = BackgroundTaskBox()
        let bgID = UIApplication.shared.beginBackgroundTask {
            // 过期：原子取走 ID 与同步 Task，取消同步并结束后台任务。
            let (expiredID, syncTask) = box.expire()
            syncTask?.cancel()
            if expiredID != .invalid {
                UIApplication.shared.endBackgroundTask(expiredID)
            }
        }
        box.setID(bgID)
        let syncTask = Task {
            await PlayEventLogger.shared.flush()
            await taskRunner.runIfNeeded()
            // 正常完成：原子 takeAndInvalidate，与过期路径互斥，
            // 保证 endBackgroundTask 只调用一次。
            let finishedID = box.takeAndInvalidate()
            if finishedID != .invalid {
                UIApplication.shared.endBackgroundTask(finishedID)
            }
        }
        if box.setTask(syncTask) {
            // 注册 Task 前已过期：立即取消，不让它继续跑。
            syncTask.cancel()
        }
        #else
        Task {
            await PlayEventLogger.shared.flush()
        }
        #endif
    }

    func manualSync() {
        Task { await runSequence(manual: true) }
    }

    private func runSequence(manual: Bool) async {
        if isSequenceRunning {
            if manual { pendingManualSync = true }
            return
        }
        isSequenceRunning = true
        defer { isSequenceRunning = false }
        var manual = manual
        while true {
            // 优先级：埋点上报 → 任务执行/回执 → 快照
            await PlayEventLogger.shared.flush()
            await taskRunner.runIfNeeded(force: manual)
            if manual {
                // 手动同步强制全量：绕过 TTL 与失败退避，预算给足
                // 全部 kind（仍串行错峰 0.5s 防风控）。
                await snapshotSyncer.sync(
                    kinds: SnapshotSyncer.allKinds,
                    budget: SnapshotSyncer.allKinds.count + 2,
                    force: true
                )
            } else {
                await snapshotSyncer.syncIfStale()
            }
            if pendingManualSync {
                pendingManualSync = false
                manual = true
                continue
            }
            break
        }
    }
}

#if os(iOS)
/// 后台任务 ID + 同步 Task 的共享盒子。过期 handler 在任意队列
/// 调用、完成路径在 MainActor 调用，所有状态经 unfair lock 同步；
/// takeAndInvalidate/expire 原子取走并置 invalid，防双重
/// endBackgroundTask 与泄漏。
private nonisolated final class BackgroundTaskBox: @unchecked Sendable {
    private nonisolated struct State: Sendable {
        var id: UIBackgroundTaskIdentifier = .invalid
        var task: Task<Void, Never>?
        var expired = false
    }

    private let lock = OSAllocatedUnfairLock(initialState: State())

    func setID(_ id: UIBackgroundTaskIdentifier) {
        lock.withLock { $0.id = id }
    }

    /// Returns true if already expired (caller must cancel the task).
    func setTask(_ task: Task<Void, Never>) -> Bool {
        lock.withLock { state in
            state.task = task
            return state.expired
        }
    }

    /// 正常完成路径：原子取走 ID 并失效。
    func takeAndInvalidate() -> UIBackgroundTaskIdentifier {
        lock.withLock { state in
            let id = state.id
            state.id = .invalid
            state.task = nil
            return id
        }
    }

    /// 过期路径：原子取走 ID 与 Task 并标记过期。
    func expire() -> (UIBackgroundTaskIdentifier, Task<Void, Never>?) {
        lock.withLock { state in
            let id = state.id
            let task = state.task
            state.id = .invalid
            state.task = nil
            state.expired = true
            return (id, task)
        }
    }
}
#endif
