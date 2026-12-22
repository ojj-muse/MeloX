import Foundation

/// Records playback events (start/pause/resume/seek/skip/complete) with
/// actual listened seconds, queues them locally as JSONL, and uploads
/// in batches to the sync receiver.
///
/// `listened_s` is accumulated from wall-clock playing intervals, so
/// seeking forward does not inflate it and pausing does not count.
/// Only song metadata + positions are recorded — never credentials,
/// cookies, request headers, or device identifiers.
@MainActor
final class PlayEventLogger {
    static let shared = PlayEventLogger()

    struct Event: Codable {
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

        enum CodingKeys: String, CodingKey {
            case type
            case songID = "song_id"
            case title
            case artist
            case ts
            case positionS = "position_s"
            case durationS = "duration_s"
            case listenedS = "listened_s"
            case sourceID = "source_id"
            case installID = "install_id"
            case seekFromS = "seek_from_s"
            case seekToS = "seek_to_s"
        }
    }

    private let maxQueued = 5_000
    private let batchSize = 50
    private var queue: [Event] = []
    private var isFlushing = false
    private var nextRetryAt: Date?
    private var retryDelay: TimeInterval = 60
    private var flushLoop: Task<Void, Never>?

    // Current-song listening accumulation.
    private var currentSongID: Int?
    private var playingSince: Date?
    private var accumulatedListened: TimeInterval = 0

    private var queueFileURL: URL {
        let base = FileManager.default.urls(
            for: .applicationSupportDirectory,
            in: .userDomainMask
        )[0]
        let dir = base.appendingPathComponent("MeloXSync", isDirectory: true)
        try? FileManager.default.createDirectory(
            at: dir,
            withIntermediateDirectories: true
        )
        return dir.appendingPathComponent("play-events.jsonl")
    }

    private init() {
        loadQueue()
    }

    // MARK: - Event hooks (called from PlayerStore)

    func recordStart(song: Song, sourceID: Int?, position: TimeInterval) {
        currentSongID = song.id
        accumulatedListened = 0
        playingSince = Date()
        append(
            makeEvent(
                type: "start",
                song: song,
                position: position,
                sourceID: sourceID
            )
        )
    }

    func recordPause(song: Song, sourceID: Int?, position: TimeInterval) {
        settlePlayingInterval()
        append(
            makeEvent(
                type: "pause",
                song: song,
                position: position,
                sourceID: sourceID
            )
        )
    }

    func recordResume(song: Song, sourceID: Int?, position: TimeInterval) {
        if currentSongID != song.id {
            currentSongID = song.id
            accumulatedListened = 0
        }
        playingSince = Date()
        append(
            makeEvent(
                type: "resume",
                song: song,
                position: position,
                sourceID: sourceID
            )
        )
    }

    func recordSeek(
        song: Song,
        sourceID: Int?,
        from: TimeInterval,
        to: TimeInterval
    ) {
        append(
            makeEvent(
                type: "seek",
                song: song,
                position: to,
                sourceID: sourceID,
                seekFrom: from,
                seekTo: to
            )
        )
    }

    /// type: skip_next / skip_prev / complete / stop
    func recordEnd(
        type: String,
        song: Song,
        sourceID: Int?,
        position: TimeInterval
    ) {
        settlePlayingInterval()
        append(
            makeEvent(
                type: type,
                song: song,
                position: position,
                sourceID: sourceID
            )
        )
        currentSongID = nil
        accumulatedListened = 0
        Task { await flush() }
    }

    // MARK: - Queue + upload

    private func settlePlayingInterval() {
        if let since = playingSince {
            accumulatedListened += max(0, Date().timeIntervalSince(since))
            playingSince = nil
        }
    }

    private func currentListened() -> TimeInterval {
        var total = accumulatedListened
        if let since = playingSince {
            total += max(0, Date().timeIntervalSince(since))
        }
        return total
    }

    private func makeEvent(
        type: String,
        song: Song,
        position: TimeInterval,
        sourceID: Int?,
        seekFrom: TimeInterval? = nil,
        seekTo: TimeInterval? = nil
    ) -> Event {
        Event(
            type: type,
            songID: song.id,
            title: song.name,
            artist: song.artists.map(\.name).joined(separator: "/"),
            ts: Date().timeIntervalSince1970,
            positionS: max(0, position),
            durationS: Double(song.durationMS) / 1_000,
            listenedS: currentListened(),
            sourceID: sourceID,
            installID: SyncSettings.shared.installID,
            seekFromS: seekFrom,
            seekToS: seekTo
        )
    }

    private func append(_ event: Event) {
        guard SyncSettings.shared.isEnabled else { return }
        queue.append(event)
        if queue.count > maxQueued {
            queue.removeFirst(queue.count - maxQueued)
            persistQueue()
        } else {
            appendToFile(event)
        }
        startFlushLoopIfNeeded()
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
            let encoder = JSONEncoder()
            let eventsData = try encoder.encode(batch)
            let eventsJSON = try JSONSerialization.jsonObject(
                with: eventsData
            )
            try await SyncClient.post(
                path: "v1/events",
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
        } catch {
            nextRetryAt = Date().addingTimeInterval(retryDelay)
            retryDelay = min(retryDelay * 5, 1_800)
            SyncSettings.shared.lastStatus =
                "事件上报失败，稍后重试 · \(Self.timeText())"
        }
    }

    private func startFlushLoopIfNeeded() {
        guard flushLoop == nil else { return }
        flushLoop = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(nanoseconds: 60_000_000_000)
                await self?.flush()
            }
        }
    }

    // MARK: - Persistence

    private func loadQueue() {
        guard let data = try? Data(contentsOf: queueFileURL),
              let text = String(data: data, encoding: .utf8)
        else { return }
        let decoder = JSONDecoder()
        queue = text.split(separator: "\n").compactMap { line in
            try? decoder.decode(Event.self, from: Data(line.utf8))
        }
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
        let lines = queue.compactMap { event -> String? in
            guard let data = try? encoder.encode(event) else { return nil }
            return String(data: data, encoding: .utf8)
        }
        try? lines.joined(separator: "\n")
            .appending(lines.isEmpty ? "" : "\n")
            .write(to: queueFileURL, atomically: true, encoding: .utf8)
    }

    private static func timeText() -> String {
        let formatter = DateFormatter()
        formatter.dateFormat = "HH:mm"
        return formatter.string(from: Date())
    }
}
