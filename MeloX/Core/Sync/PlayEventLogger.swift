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
    private var intervals: [(Double, Double)] = []
    private var seekForwardTotal: Double = 0
    private var seekBackwardTotal: Double = 0
    private var lastVolume: Double = 1
    private var playableDurationS: Double = 0
    private var lastIsOffline = false
    private var sessionStartedAt = Date()

    private var syncDir: URL {
        let base = FileManager.default.urls(
            for: .applicationSupportDirectory,
            in: .userDomainMask
        )[0]
        let dir = base.appendingPathComponent("MeloXSync", isDirectory: true)
        try? FileManager.default.createDirectory(
            at: dir,
            withIntermediateDirectories: true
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
        intervals = []
        seekForwardTotal = 0
        seekBackwardTotal = 0
        segmentStartPosition = position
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
            playingSinceUptime = ProcessInfo.processInfo.systemUptime
        } else {
            segmentStartPosition = to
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
        intervals = []
        try? FileManager.default.removeItem(at: openSessionURL)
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

    private func settleSegment(endPosition: TimeInterval) {
        guard let since = playingSinceUptime else { return }
        let elapsed = min(
            3_600,
            max(0, ProcessInfo.processInfo.systemUptime - since)
        )
        accumulatedListened += elapsed
        let start = segmentStartPosition
        let end = max(start, min(endPosition, start + elapsed + 1))
        if end > start {
            intervals.append((start, end))
        }
        playingSinceUptime = nil
    }

    private func currentListened() -> TimeInterval {
        var total = accumulatedListened
        if let since = playingSinceUptime {
            total += min(
                3_600,
                max(0, ProcessInfo.processInfo.systemUptime - since)
            )
        }
        return total
    }

    private func currentPositionEstimate() -> TimeInterval {
        guard let since = playingSinceUptime else {
            return segmentStartPosition
        }
        return segmentStartPosition
            + min(3_600, max(0, ProcessInfo.processInfo.systemUptime - since))
    }

    private func coverageRatio(duration: Double) -> Double {
        guard duration > 0 else { return 0 }
        var all = intervals
        if playingSinceUptime != nil {
            let end = currentPositionEstimate()
            if end > segmentStartPosition {
                all.append((segmentStartPosition, end))
            }
        }
        let sorted = all.sorted { $0.0 < $1.0 }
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
            liked: liked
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
                guard let self, self.currentSong != nil,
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
        guard let song = currentSong else { return }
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
            outputVolumeAvg: lastVolume
        )
        if let data = try? JSONEncoder().encode(open) {
            try? data.write(to: openSessionURL, atomically: true)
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
            liked: nil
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
        guard !isFlushing, !queue.isEmpty, SyncSettings.shared.isActive
        else { return }
        if let nextRetryAt, Date() < nextRetryAt { return }
        isFlushing = true
        defer { isFlushing = false }

        let batch = Array(queue.prefix(batchSize))
        do {
            let eventsData = try JSONEncoder().encode(batch)
            let eventsJSON = try JSONSerialization.jsonObject(
                with: eventsData
            )
            try await SyncClient.post(
                path: "v1/app/events",
                json: ["events": eventsJSON]
            )
            queue.removeFirst(batch.count)
            persistQueue()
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
            // 毒药事件：拆半定位，单条进死信文件防队头阻塞
            if batch.count == 1 {
                writeDeadLetter(batch[0])
                queue.removeFirst(1)
                persistQueue()
            } else {
                let half = Array(batch.prefix(batch.count / 2))
                queue = half + Array(queue.dropFirst(batch.count))
                // 下一轮只发前半批定位
                nextRetryAt = nil
                Task { await flush() }
                return
            }
            SyncSettings.shared.lastStatus =
                "已隔离异常事件 · \(Self.timeText())"
            if !queue.isEmpty {
                Task { await flush() }
            }
        } catch {
            nextRetryAt = Date().addingTimeInterval(retryDelay)
            retryDelay = min(retryDelay * 5, 1_800)
            SyncSettings.shared.lastStatus =
                "事件上报失败，稍后重试 · \(Self.timeText())"
        }
    }

    private func writeDeadLetter(_ event: Event) {
        guard let data = try? JSONEncoder().encode(event) else { return }
        let url = syncDir.appendingPathComponent("dead-letter.jsonl")
        if let handle = try? FileHandle(forWritingTo: url) {
            defer { try? handle.close() }
            _ = try? handle.seekToEnd()
            try? handle.write(contentsOf: data + Data("\n".utf8))
        } else {
            try? (data + Data("\n".utf8)).write(to: url)
        }
    }


    private func loadQueue() {
        guard let data = try? Data(contentsOf: queueFileURL),
              let text = String(data: data, encoding: .utf8)
        else { return }
        let decoder = JSONDecoder()
        var loaded: [Event] = []
        for line in text.split(separator: "\n") {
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
        }
    }

    private func appendToFile(_ event: Event) {
        guard let data = try? JSONEncoder().encode(event) else { return }
        let url = queueFileURL
        if let handle = try? FileHandle(forWritingTo: url) {
            defer { try? handle.close() }
            _ = try? handle.seekToEnd()
            try? handle.write(contentsOf: data + Data("\n".utf8))
        } else {
            try? (data + Data("\n".utf8)).write(to: url)
        }
    }

    private func persistQueue() {
        let encoder = JSONEncoder()
        var lines: [String] = []
        for event in queue {
            if let data = try? encoder.encode(event),
               let line = String(data: data, encoding: .utf8) {
                lines.append(line)
            }
        }
        try? lines.joined(separator: "\n")
            .appending(lines.isEmpty ? "" : "\n")
            .write(to: queueFileURL, atomically: true, encoding: .utf8)
    }

    private nonisolated static func timeText() -> String {
        let formatter = DateFormatter()
        formatter.dateFormat = "HH:mm"
        return formatter.string(from: Date())
    }
}
