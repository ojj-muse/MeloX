import AVFoundation
import Foundation

/// Records playback events with actual listened seconds and unique
/// coverage, queues them locally as JSONL, uploads in batches.
///
/// 口径说明（不信任上游 estimatedProgress 当收听秒数）：
/// - listened_s 由播放区间墙钟累加，拖动/暂停不虚增；
/// - unique_coverage_ratio 由实际听过的进度区间合并计算；
/// - 播放中每 20 秒 checkpoint；启动时发现未闭合 session 则结算为
///   interrupted_or_killed；单曲循环每轮新 play_session_id。
/// 只记歌曲元数据与位置，绝不记凭据/Cookie/请求头/设备标识。
@MainActor
final class PlayEventLogger {
    static let shared = PlayEventLogger()

    nonisolated struct Event: Codable, Sendable {
        let type: String
        let songID: Int
        let title: String
        let artist: String
        let ts: Double
        let positionS: Double
        let durationS: Double
        let listenedS: Double
        let sourceID: Int?
        let installID: String
        let seekFromS: Double?
        let seekToS: Double?
        let playSessionID: String
        let endReason: String?
        let seekForwardSec: Double
        let seekBackwardSec: Double
        let uniqueCoverageRatio: Double
        let isTrialPreview: Bool
        let contextType: String
        let contextID: Int?
        let outputVolumeAvg: Double
        let audioRoute: String
        let localHour: Int
        let playbackRate: Double
        let isOffline: Bool
        let liked: Bool?
        // 幂等键：生成即落盘、重发不变，接收端按此去重。
        var eventID: String = UUID().uuidString
        // playhead 停滞（缓冲/卡顿）累计秒，与 listened_s 分开记。
        var stallS: Double = 0

        enum CodingKeys: String, CodingKey {
            case type, title, artist, ts, liked
            case songID = "song_id"
            case positionS = "position_s"
            case durationS = "duration_s"
            case listenedS = "listened_s"
            case sourceID = "source_id"
            case installID = "install_id"
            case seekFromS = "seek_from_s"
            case seekToS = "seek_to_s"
            case playSessionID = "play_session_id"
            case endReason = "end_reason"
            case seekForwardSec = "seek_forward_sec"
            case seekBackwardSec = "seek_backward_sec"
            case uniqueCoverageRatio = "unique_coverage_ratio"
            case isTrialPreview = "is_trial_preview"
            case contextType = "context_type"
            case contextID = "context_id"
            case outputVolumeAvg = "output_volume_avg"
            case audioRoute = "audio_route"
            case localHour = "local_hour"
            case playbackRate = "playback_rate"
            case isOffline = "is_offline"
            case eventID = "event_id"
            case stallS = "stall_s"
        }
    }

    private nonisolated struct OpenSession: Codable, Sendable {
        let playSessionID: String
        let songID: Int
        let title: String
        let artist: String
        let durationS: Double
        let sourceID: Int?
        let startedAt: Double
        var lastPositionS: Double
        var listenedS: Double
        var seekForwardSec: Double
        var seekBackwardSec: Double
        var coverageRatio: Double
        var isTrialPreview: Bool
        var isOffline: Bool
        var outputVolumeAvg: Double
        var stallS: Double?
    }

    private let maxQueued = 5_000
    private let batchSize = 50
    private var queue: [Event] = []
    private var isFlushing = false
    private var nextRetryAt: Date?
    private var retryDelay: TimeInterval = 60
    private var checkpointLoop: Task<Void, Never>?

    // Current session accumulation.
    private var sessionID = UUID().uuidString
    private var currentSong: Song?
    private var currentSourceID: Int?
    private var playingSinceUptime: TimeInterval?
    private var segmentStartPosition: TimeInterval = 0
    private var accumulatedListened: TimeInterval = 0
    private var stallTotal: TimeInterval = 0
    private var lastSamplePosition: TimeInterval = 0
    private var lastSampleUptime: TimeInterval?
    private var nextBatchLimit = 50
    private var intervals: [(Double, Double)] = []
    private var seekForwardTotal: Double = 0
    private var seekBackwardTotal: Double = 0
    private var lastVolume: Double = 1
    private var playableDurationS: Double = 0
    private var lastIsOffline = false
    private var sessionStartedAt = Date()

    /// 同步目录只建一次并缓存：旧实现是计算属性，每次访问都做
    /// createDirectory + setAttributes 两次文件系统调用，且在主线程。
    private let syncDir: URL

    /// 所有队列/open-session 文件 I/O 走这条串行队列，移出主线程
    /// 且保序（append 与全量 persist 的先后关系不变）。
    private let ioQueue = DispatchQueue(
        label: "melox.sync.play-event-io",
        qos: .utility
    )

    private nonisolated static func makeSyncDir() -> URL {
        let base = FileManager.default.urls(
            for: .applicationSupportDirectory,
            in: .userDomainMask
        )[0]
        let dir = base.appendingPathComponent("MeloXSync", isDirectory: true)
        try? FileManager.default.createDirectory(
            at: dir,
            withIntermediateDirectories: true
        )
        // 锁屏后首次解锁前也不可读；首次解锁后后台可写。
        try? FileManager.default.setAttributes(
            [
                .protectionKey:
                    FileProtectionType
                        .completeUntilFirstUserAuthentication
            ],
            ofItemAtPath: dir.path
        )
        return dir
    }

    private var queueFileURL: URL {
        syncDir.appendingPathComponent("play-events.jsonl")
    }

    private var openSessionURL: URL {
        syncDir.appendingPathComponent("open-session.json")
    }

    private init() {
        syncDir = Self.makeSyncDir()
        loadQueue()
        settleInterruptedSessionIfNeeded()
    }

    // MARK: - Hooks (PlayerStore / LibraryStore)

    func recordStart(
        song: Song,
        sourceID: Int?,
        position: TimeInterval,
        volume: Double = 1,
        isOffline: Bool = false,
        playableDurationS: Double = 0
    ) {
        self.playableDurationS = playableDurationS
        sessionID = UUID().uuidString
        currentSong = song
        currentSourceID = sourceID
        accumulatedListened = 0
        stallTotal = 0
        intervals = []
        seekForwardTotal = 0
        seekBackwardTotal = 0
        segmentStartPosition = position
        lastSamplePosition = position
        lastSampleUptime = ProcessInfo.processInfo.systemUptime
        playingSinceUptime = ProcessInfo.processInfo.systemUptime
        sessionStartedAt = Date()
        lastVolume = volume
        lastIsOffline = isOffline
        append(makeEvent(type: "start", song: song, position: position))
        persistOpenSession(position: position)
        startCheckpointLoop()
    }

    func recordPause(song: Song, sourceID: Int?, position: TimeInterval) {
        settleSegment(endPosition: position)
        append(makeEvent(type: "pause", song: song, position: position))
        persistOpenSession(position: position)
    }

    func recordResume(song: Song, sourceID: Int?, position: TimeInterval) {
        if currentSong?.id != song.id {
            recordStart(song: song, sourceID: sourceID, position: position)
            return
        }
        segmentStartPosition = position
        lastSamplePosition = position
        lastSampleUptime = ProcessInfo.processInfo.systemUptime
        playingSinceUptime = ProcessInfo.processInfo.systemUptime
        append(makeEvent(type: "resume", song: song, position: position))
        startCheckpointLoop()
    }

    func recordSeek(
        song: Song,
        sourceID: Int?,
        from: TimeInterval,
        to: TimeInterval
    ) {
        if to > from {
            seekForwardTotal += to - from
        } else {
            seekBackwardTotal += from - to
        }
        if playingSinceUptime != nil {
            settleSegment(endPosition: from)
            segmentStartPosition = to
            lastSamplePosition = to
            lastSampleUptime = ProcessInfo.processInfo.systemUptime
            playingSinceUptime = ProcessInfo.processInfo.systemUptime
        } else {
            segmentStartPosition = to
            lastSamplePosition = to
            lastSampleUptime = nil
        }
        append(
            makeEvent(
                type: "seek",
                song: song,
                position: to,
                seekFrom: from,
                seekTo: to
            )
        )
        persistOpenSession(position: to)
    }

    /// type: skip_next / skip_prev / complete / stop
    func recordEnd(
        type: String,
        song: Song,
        sourceID: Int?,
        position: TimeInterval,
        volume: Double = 1,
        isOffline: Bool = false,
        playableDurationS: Double = 0
    ) {
        if playableDurationS > 0 {
            self.playableDurationS = playableDurationS
        }
        lastVolume = volume
        lastIsOffline = isOffline
        settleSegment(endPosition: position)
        let reason: String
        switch type {
        case "complete": reason = "completed"
        case "skip_next": reason = "user_skip_next"
        case "skip_prev": reason = "user_prev"
        default: reason = "user_select_other"
        }
        append(
            makeEvent(
                type: type,
                song: song,
                position: position,
                endReason: reason
            )
        )
        currentSong = nil
        accumulatedListened = 0
        stallTotal = 0
        lastSampleUptime = nil
        intervals = []
        let openURL = openSessionURL
        ioQueue.async {
            try? FileManager.default.removeItem(at: openURL)
        }
        checkpointLoop?.cancel()
        checkpointLoop = nil
        Task { await flush() }
    }

    func recordLike(song: Song, liked: Bool, position: TimeInterval) {
        let filledPosition = currentSong?.id == song.id
            ? currentPositionEstimate()
            : position
        append(
            makeEvent(
                type: liked ? "like" : "unlike",
                song: song,
                position: filledPosition,
                liked: liked
            )
        )
    }

    // MARK: - Accumulation

    /// 真实 playhead 采样（PlayerStore 时钟样本薄钩子）：
    /// listened_s 只按 playhead 步进累加并钳位，停滞计 stall，
    /// seek/切歌造成的跳变不计。单调时钟算步进间隔。
    func recordProgressSample(songID: Int, position: TimeInterval, rate: Double = 1) {
        // 同步关闭时采样直接 return，A/B 关开关能真正排除采样开销。
        guard SyncSettings.shared.isEnabled,
              playingSinceUptime != nil, currentSong?.id == songID,
              position.isFinite, position >= 0
        else { return }
        let now = ProcessInfo.processInfo.systemUptime
        guard let lastUptime = lastSampleUptime else {
            lastSamplePosition = position
            lastSampleUptime = now
            return
        }
        let dt = now - lastUptime
        // 1Hz 入账：引擎 100ms 样本只在满约 1 秒窗口时结算一次，
        // 锚点不随每个样本更新。旧口径逐样本算 stall += dt - counted，
        // 样本实际间隔约 105ms 而推进约 100ms，每秒虚增约 0.05 秒
        // stall（实测 4.9% 系统性伪影），窗口判定消除该伪影。
        guard dt >= 0.9 else { return }
        defer {
            lastSamplePosition = position
            lastSampleUptime = now
        }
        // 样本长时间中断（后台挂起/关同步后重开）：只重锚，不入账，
        // 避免把中断时长算成 listened 或 stall。
        guard dt <= 5 else { return }
        let dPos = position - lastSamplePosition
        let effectiveRate = max(rate, 0.1)
        if dPos < 0 {
            // 回退多为 seek 残影，不计 listened 也不计 stall。
            return
        }
        // 步进钳位：最多 dt*rate + 0.35s 容差，超出视为跳变。
        let counted = min(dPos, dt * effectiveRate + 0.35)
        if counted > 0 {
            accumulatedListened += counted
            appendInterval(
                lastSamplePosition,
                lastSamplePosition + counted
            )
        }
        // 窗口内推进明显落后于墙钟才计 stall，并扣除 0.15s 调度
        // 容差：正常播放 dPos≈dt-0.05 不产生 stall；真停滞
        // （推进 <0.2s/窗口）计约 dt；部分停滞按差额计。
        let lag = dt - dPos / effectiveRate
        if lag > 0.15 {
            stallTotal += lag - 0.15
        }
    }

    /// 区间增量合并：连续播放的相邻区间直接延长尾区间，
    /// 不再每样本 append 一条（4 分钟歌旧实现约 2400 条）。
    private func appendInterval(_ start: Double, _ end: Double) {
        guard end > start else { return }
        if let last = intervals.last,
           start >= last.0, start <= last.1 + 0.001 {
            if end > last.1 {
                intervals[intervals.count - 1].1 = end
            }
        } else {
            intervals.append((start, end))
        }
    }

    private func settleSegment(endPosition: TimeInterval) {
        guard playingSinceUptime != nil else { return }
        // 结算尾段同样按 playhead 步进钳位，不按墙钟虚增；
        // stall 沿用窗口口径的 0.15s 调度容差，避免尾段伪影。
        let now = ProcessInfo.processInfo.systemUptime
        let dt = min(
            3_600,
            max(0, now - (lastSampleUptime ?? now))
        )
        let dPos = endPosition - lastSamplePosition
        if dt <= 5, dPos >= 0 {
            let counted = min(dPos, dt + 0.35)
            if counted > 0 {
                accumulatedListened += counted
                appendInterval(
                    lastSamplePosition,
                    lastSamplePosition + counted
                )
            }
            let lag = dt - dPos
            if lag > 0.15 {
                stallTotal += lag - 0.15
            }
        }
        lastSamplePosition = endPosition
        lastSampleUptime = nil
        playingSinceUptime = nil
    }

    private func currentListened() -> TimeInterval {
        accumulatedListened
    }

    private func currentPositionEstimate() -> TimeInterval {
        lastSamplePosition
    }

    private func coverageRatio(duration: Double) -> Double {
        guard duration > 0 else { return 0 }
        let sorted = intervals.sorted { $0.0 < $1.0 }
        var covered = 0.0
        var cursor = -1.0
        for (start, end) in sorted {
            let s = max(start, cursor)
            if end > s {
                covered += end - s
                cursor = end
            }
        }
        return min(1, covered / duration)
    }

    private func makeEvent(
        type: String,
        song: Song,
        position: TimeInterval,
        endReason: String? = nil,
        seekFrom: TimeInterval? = nil,
        seekTo: TimeInterval? = nil,
        liked: Bool? = nil
    ) -> Event {
        let duration = Double(song.durationMS) / 1_000
        let dedicated = SyncSettings.shared.dedicatedPlaylistID
        let contextType: String
        if let sourceID = currentSourceID, dedicated > 0,
           sourceID == dedicated {
            contextType = "dedicated_playlist"
        } else if currentSourceID != nil {
            contextType = "playlist_or_album"
        } else {
            contextType = "unknown"
        }
        return Event(
            type: type,
            songID: song.id,
            title: song.name,
            artist: song.artists.map(\.name).joined(separator: "/"),
            ts: Date().timeIntervalSince1970,
            positionS: max(0, position),
            durationS: duration,
            listenedS: currentListened(),
            sourceID: currentSourceID,
            installID: SyncSettings.shared.installID,
            seekFromS: seekFrom,
            seekToS: seekTo,
            playSessionID: sessionID,
            endReason: endReason,
            seekForwardSec: seekForwardTotal,
            seekBackwardSec: seekBackwardTotal,
            uniqueCoverageRatio: coverageRatio(duration: duration),
            // 试听判定看实际流时长，不用 fee 猜（VIP 全曲 fee 也是 1）
            isTrialPreview: playableDurationS > 0
                && playableDurationS <= 65
                && duration >= 90,
            contextType: contextType,
            contextID: currentSourceID,
            outputVolumeAvg: lastVolume,
            audioRoute: Self.audioRouteText(),
            localHour: Calendar.current.component(.hour, from: Date()),
            playbackRate: 1.0,
            isOffline: lastIsOffline,
            liked: liked,
            stallS: stallTotal
        )
    }

    private nonisolated static func audioRouteText() -> String {
        #if os(iOS)
        let outputs = AVAudioSession.sharedInstance().currentRoute.outputs
        return outputs.map { $0.portType.rawValue }.joined(separator: ",")
        #else
        return ""
        #endif
    }

    // MARK: - Checkpoint + interrupted session

    private func startCheckpointLoop() {
        checkpointLoop?.cancel()
        checkpointLoop = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(nanoseconds: 45_000_000_000)
                guard let self, SyncSettings.shared.isEnabled,
                      self.currentSong != nil,
                      self.playingSinceUptime != nil
                else { continue }
                // checkpoint 只落本地 open-session，不入上传队列（省电/降噪）
                self.persistOpenSession(
                    position: self.currentPositionEstimate()
                )
            }
        }
    }

    private func persistOpenSession(position: TimeInterval) {
        guard SyncSettings.shared.isEnabled,
              let song = currentSong else { return }
        let open = OpenSession(
            playSessionID: sessionID,
            songID: song.id,
            title: song.name,
            artist: song.artists.map(\.name).joined(separator: "/"),
            durationS: Double(song.durationMS) / 1_000,
            sourceID: currentSourceID,
            startedAt: sessionStartedAt.timeIntervalSince1970,
            lastPositionS: position,
            listenedS: currentListened(),
            seekForwardSec: seekForwardTotal,
            seekBackwardSec: seekBackwardTotal,
            coverageRatio: coverageRatio(
                duration: Double(song.durationMS) / 1_000
            ),
            isTrialPreview: playableDurationS > 0
                && playableDurationS <= 65
                && Double(song.durationMS) / 1_000 >= 90,
            isOffline: lastIsOffline,
            outputVolumeAvg: lastVolume,
            stallS: stallTotal
        )
        let url = openSessionURL
        ioQueue.async {
            if let data = try? JSONEncoder().encode(open) {
                try? data.write(
                    to: url,
                    options: [
                        .atomic,
                        .completeFileProtectionUntilFirstUserAuthentication,
                    ]
                )
            }
        }
    }

    private func settleInterruptedSessionIfNeeded() {
        guard let data = try? Data(contentsOf: openSessionURL),
              let open = try? JSONDecoder().decode(
                  OpenSession.self,
                  from: data
              )
        else { return }
        try? FileManager.default.removeItem(at: openSessionURL)
        guard SyncSettings.shared.isEnabled else { return }
        let dedicated = SyncSettings.shared.dedicatedPlaylistID
        let event = Event(
            type: "session_end",
            songID: open.songID,
            title: open.title,
            artist: open.artist,
            ts: Date().timeIntervalSince1970,
            positionS: open.lastPositionS,
            durationS: open.durationS,
            listenedS: open.listenedS,
            sourceID: open.sourceID,
            installID: SyncSettings.shared.installID,
            seekFromS: nil,
            seekToS: nil,
            playSessionID: open.playSessionID,
            endReason: "interrupted_or_killed",
            seekForwardSec: open.seekForwardSec,
            seekBackwardSec: open.seekBackwardSec,
            uniqueCoverageRatio: open.coverageRatio,
            isTrialPreview: open.isTrialPreview,
            contextType: (open.sourceID != nil && open.sourceID == dedicated)
                ? "dedicated_playlist"
                : (open.sourceID != nil ? "playlist_or_album" : "unknown"),
            contextID: open.sourceID,
            outputVolumeAvg: open.outputVolumeAvg,
            audioRoute: Self.audioRouteText(),
            localHour: Calendar.current.component(.hour, from: Date()),
            playbackRate: 1.0,
            isOffline: open.isOffline,
            liked: nil,
            stallS: open.stallS ?? 0
        )
        queue.append(event)
        appendToFile(event)
    }

    // MARK: - Queue + upload

    private func append(_ event: Event) {
        guard SyncSettings.shared.isEnabled else { return }
        queue.append(event)
        if queue.count > maxQueued {
            queue.removeFirst(queue.count - maxQueued)
            persistQueue()
        } else {
            appendToFile(event)
        }
        if queue.count >= batchSize {
            Task { await flush() }
        }
    }

    func flush() async {
        // single-flight：并发 flush 直接返回，队列由正在跑的负责。
        guard !isFlushing, !queue.isEmpty, SyncSettings.shared.isActive
        else { return }
        if let nextRetryAt, Date() < nextRetryAt { return }
        isFlushing = true
        defer { isFlushing = false }

        let batch = Array(queue.prefix(nextBatchLimit))
        let sentIDs = Set(batch.map(\.eventID))
        do {
            let eventsData = try JSONEncoder().encode(batch)
            let eventsJSON = try JSONSerialization.jsonObject(
                with: eventsData
            )
            try await SyncClient.post(
                path: "v1/app/events",
                json: ["events": eventsJSON]
            )
            // 按 sentIDs 精准出队：await 期间新入队/上限裁剪
            // 都不会误删未发送事件；重发靠 event_id 幂等去重。
            queue.removeAll { sentIDs.contains($0.eventID) }
            persistQueue()
            nextBatchLimit = batchSize
            retryDelay = 60
            nextRetryAt = nil
            SyncSettings.shared.lastStatus =
                "事件已上报 \(batch.count) 条 · \(Self.timeText())"
            if !queue.isEmpty {
                Task { await flush() }
            }
        } catch SyncClient.SyncError.badStatus(let code)
            where code == 401 || code == 403 {
            // 鉴权失败：暂停上传不丢队列，等用户重填令牌
            nextRetryAt = Date().addingTimeInterval(3_600)
            SyncSettings.shared.lastStatus =
                "同步令牌失效，请在设置页重填 · \(Self.timeText())"
        } catch SyncClient.SyncError.badStatus(let code)
            where code == 400 || code == 413 || code == 422 {
            // 毒药事件：只缩小下一批定位，不动队列本身
            // （旧实现拆半重组队列会丢掉后半批）。
            if batch.count == 1 {
                writeDeadLetter(batch[0])
                queue.removeAll { sentIDs.contains($0.eventID) }
                persistQueue()
                nextBatchLimit = batchSize
            } else {
                nextBatchLimit = max(1, batch.count / 2)
            }
            SyncSettings.shared.lastStatus =
                "已隔离异常事件 · \(Self.timeText())"
            if !queue.isEmpty {
                Task { await flush() }
            }
        } catch {
            // 429/5xx/网络错误：指数退避，队列原样保留。
            nextRetryAt = Date().addingTimeInterval(retryDelay)
            retryDelay = min(retryDelay * 5, 1_800)
            SyncSettings.shared.lastStatus =
                "事件上报失败，稍后重试 · \(Self.timeText())"
        }
    }

    private func writeDeadLetter(_ event: Event) {
        let url = syncDir.appendingPathComponent("dead-letter.jsonl")
        ioQueue.async {
            guard let data = try? JSONEncoder().encode(event)
            else { return }
            Self.appendLine(data, to: url)
        }
    }

    private nonisolated static func appendLine(_ data: Data, to url: URL) {
        if let handle = try? FileHandle(forWritingTo: url) {
            defer { try? handle.close() }
            _ = try? handle.seekToEnd()
            try? handle.write(contentsOf: data + Data("\n".utf8))
        } else {
            try? (data + Data("\n".utf8)).write(
                to: url,
                options: [
                    .completeFileProtectionUntilFirstUserAuthentication
                ]
            )
        }
    }

    private func loadQueue() {
        guard let data = try? Data(contentsOf: queueFileURL),
              let text = String(data: data, encoding: .utf8)
        else { return }
        let decoder = JSONDecoder()
        var loaded: [Event] = []
        var needsPersist = false
        for line in text.split(separator: "\n") {
            if !line.contains("\"event_id\"") {
                needsPersist = true
            }
            if let event = try? decoder.decode(
                Event.self,
                from: Data(line.utf8)
            ) {
                loaded.append(event)
            }
        }
        queue = loaded
        if queue.count > maxQueued {
            queue = Array(queue.suffix(maxQueued))
            needsPersist = true
        }
        // 旧队列补生成的 event_id 立即落盘冻结，重发不变。
        if needsPersist {
            persistQueue()
        }
    }

    private func appendToFile(_ event: Event) {
        let url = queueFileURL
        ioQueue.async {
            guard let data = try? JSONEncoder().encode(event)
            else { return }
            Self.appendLine(data, to: url)
        }
    }

    private func persistQueue() {
        // 快照在主线程取（数组值拷贝），编码+写盘在 ioQueue；
        // 与 appendToFile 同队列保序，最终文件状态与旧实现一致。
        let snapshot = queue
        let url = queueFileURL
        ioQueue.async {
            let encoder = JSONEncoder()
            var lines: [String] = []
            for event in snapshot {
                if let data = try? encoder.encode(event),
                   let line = String(data: data, encoding: .utf8) {
                    lines.append(line)
                }
            }
            let text = lines.joined(separator: "\n")
                .appending(lines.isEmpty ? "" : "\n")
            try? Data(text.utf8).write(
                to: url,
                options: [
                    .atomic,
                    .completeFileProtectionUntilFirstUserAuthentication,
                ]
            )
        }
    }

    private nonisolated static func timeText() -> String {
        let formatter = DateFormatter()
        formatter.dateFormat = "HH:mm"
        return formatter.string(from: Date())
    }
}

/// Backward-compatible decoding: queue files written before event_id /
/// stall_s existed must still load (missing event_id gets a fresh UUID
/// once, then loadQueue persists it so resends stay idempotent).
extension PlayEventLogger.Event {
    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        type = try c.decode(String.self, forKey: .type)
        songID = try c.decode(Int.self, forKey: .songID)
        title = try c.decode(String.self, forKey: .title)
        artist = try c.decode(String.self, forKey: .artist)
        ts = try c.decode(Double.self, forKey: .ts)
        positionS = try c.decode(Double.self, forKey: .positionS)
        durationS = try c.decode(Double.self, forKey: .durationS)
        listenedS = try c.decode(Double.self, forKey: .listenedS)
        sourceID = try c.decodeIfPresent(Int.self, forKey: .sourceID)
        installID = try c.decode(String.self, forKey: .installID)
        seekFromS = try c.decodeIfPresent(Double.self, forKey: .seekFromS)
        seekToS = try c.decodeIfPresent(Double.self, forKey: .seekToS)
        playSessionID = try c.decode(String.self, forKey: .playSessionID)
        endReason = try c.decodeIfPresent(String.self, forKey: .endReason)
        seekForwardSec = try c.decode(Double.self, forKey: .seekForwardSec)
        seekBackwardSec = try c.decode(Double.self, forKey: .seekBackwardSec)
        uniqueCoverageRatio = try c.decode(
            Double.self,
            forKey: .uniqueCoverageRatio
        )
        isTrialPreview = try c.decode(Bool.self, forKey: .isTrialPreview)
        contextType = try c.decode(String.self, forKey: .contextType)
        contextID = try c.decodeIfPresent(Int.self, forKey: .contextID)
        outputVolumeAvg = try c.decode(Double.self, forKey: .outputVolumeAvg)
        audioRoute = try c.decode(String.self, forKey: .audioRoute)
        localHour = try c.decode(Int.self, forKey: .localHour)
        playbackRate = try c.decode(Double.self, forKey: .playbackRate)
        isOffline = try c.decode(Bool.self, forKey: .isOffline)
        liked = try c.decodeIfPresent(Bool.self, forKey: .liked)
        eventID = try c.decodeIfPresent(String.self, forKey: .eventID)
            ?? UUID().uuidString
        stallS = try c.decodeIfPresent(Double.self, forKey: .stallS) ?? 0
    }
}
