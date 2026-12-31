import Foundation
import os.log

// Test-only bridge for the real Task, Auth, RangeDownloader and RangeStreamSession sources.
let log = OSLog(subsystem: "MinimalRangeFixtures", category: "Tests")
let chunkGroup = "chunk"
func isNotFinalState(status: TaskStatus) -> Bool { [.enqueued, .running, .paused, .waitingToRetry].contains(status) }
func isFinalState(status: TaskStatus) -> Bool { !isNotFinalState(status: status) }

let root = URL(fileURLWithPath: "/private/tmp/minimal-range-\(UUID().uuidString)")

final class FakeTransport: RangeTransport {
    var started = [(piece: Task, earliestBegin: Date?)]()
    var canceled = [String]()
    var live = Set<String>()
    var wifiViolations = Set<String>()
    var refuse = false
    /// When set, open-ended pieces run in the real session.
    var streams: RangeStreamSession?

    func start(piece: Task, earliestBegin: Date?) -> Bool {
        if refuse { return false }
        started.append((piece, earliestBegin))
        live.insert(piece.taskId)
        if rangeStreamLimit(piece) != nil, let streams = streams {
            var request = URLRequest(url: URL(string: piece.url)!)
            piece.headers.forEach { request.setValue($0.value, forHTTPHeaderField: $0.key) }
            return streams.start(piece: piece, request: request)
        }
        return true
    }
    func cancel(pieceTaskId: String) {
        canceled.append(pieceTaskId)
        live.remove(pieceTaskId)
        _ = streams?.stop(pieceTaskId, .canceled)
    }
    func cutStream(pieceTaskId: String) -> Bool { streams?.stop(pieceTaskId, .interrupted) ?? false }
    func liveTaskIds(_ completion: @escaping (Set<String>) -> Void) { completion(live) }
    func violatesWiFiPolicy(pieceTaskId: String) -> Bool { wifiViolations.contains(pieceTaskId) }
    var current: Task { started.last!.piece }
}

final class FakeEvents: RangeEvents {
    var statuses = [(String, TaskStatus, TaskException?)]()
    var progress = [Int64]()
    var resumableIds = [String]()
    var notices = [RangeNotice]()
    var finishedIds = [String]()
    var publishedFiles = [URL]()
    var destinationDirectory = root.appendingPathComponent("downloads")
    /// When set, every event waits on another thread that needs the downloader,
    /// as the plugin's main-thread channel does: delivery under lock would hang.
    weak var probe: RangeDownloader?
    var probes = 0

    func requireUnlocked() {
        guard let probe = probe else { return }
        let done = DispatchSemaphore(value: 0)
        DispatchQueue.global().async {
            _ = probe.activeParents()
            done.signal()
        }
        precondition(done.wait(timeout: .now() + 2) == .success, "range event delivered while holding the lock")
        probes += 1
    }

    func status(_ parent: Task, _ status: TaskStatus, exception: TaskException?, responseStatusCode: Int?) {
        requireUnlocked()
        statuses.append((parent.taskId, status, exception))
    }
    func progress(_ parent: Task, done: Int64, total: Int64) {
        requireUnlocked()
        progress.append(done)
    }
    func resumable(_ parent: Task) { resumableIds.append(parent.taskId) }
    func notice(_ parent: Task, _ notice: RangeNotice, notificationConfig: String?) { notices.append(notice) }
    func finished(_ parent: Task) { finishedIds.append(parent.taskId) }
    func destination(for parent: Task) -> URL? { destinationDirectory.appendingPathComponent(parent.filename) }
    func published(_ file: URL) { publishedFiles.append(file) }
    func last(_ id: String) -> TaskStatus? { statuses.last(where: { $0.0 == id })?.1 }
}

/// Serves the requests of a RangeStreamSession: [script] runs for each one.
final class StubProtocol: URLProtocol {
    static var script: (StubProtocol) -> Void = { _ in }
    static let lock = NSLock()
    static var ranges = [String]()
    private var stopped = false
    var isStopped: Bool { StubProtocol.lock.withLock { stopped } }

    override class func canInit(with request: URLRequest) -> Bool { true }
    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }
    override func startLoading() {
        StubProtocol.lock.withLock { StubProtocol.ranges.append(request.value(forHTTPHeaderField: "Range") ?? "") }
        DispatchQueue.global().async { StubProtocol.script(self) }
    }
    override func stopLoading() { StubProtocol.lock.withLock { stopped = true } }

    var from: Int { Int(request.value(forHTTPHeaderField: "Range")!.dropFirst(6).dropLast())! }
    func respond(total: Int, status: Int = 206, headers: [String: String]? = nil) {
        let headers = headers ?? ["Content-Range": "bytes \(from)-\(total - 1)/\(total)", "Content-Length": String(total - from)]
        client?.urlProtocol(self, didReceive: HTTPURLResponse(url: request.url!, statusCode: status, httpVersion: "HTTP/1.1",
                                                              headerFields: headers)!, cacheStoragePolicy: .notAllowed)
    }
    func send(_ data: Data) { client?.urlProtocol(self, didLoad: data) }
    func finish() { client?.urlProtocolDidFinishLoading(self) }
    func fail(_ error: Error) { client?.urlProtocol(self, didFailWithError: error) }
}

@main
enum MinimalRangeFixtures {
    static var assertions = 0
    static var clock = Date(timeIntervalSince1970: 1_000_000)

    static func check(_ condition: Bool, _ message: String) {
        assertions += 1
        precondition(condition, message)
    }

    static func source(_ size: Int) -> Data { Data((0..<size).map { UInt8(($0 * 7 + 3) % 251) }) }

    static func parent(_ id: String, size: Int64, piece: Int64 = 1 << 20, retries: Int = 3) -> Task {
        Task(taskId: id, url: "http://203.0.113.7:8000/movie/\(id).mkv", urls: ["http://203.0.113.7:8000/movie/\(id).mkv"],
             filename: "\(id).mkv", headers: ["Known-Content-Length": String(size), "Authorization": "fixture-auth",
                                              "Accept-Encoding": "gzip"],
             chunks: 1, baseDirectory: 0, group: "serie", updates: 3, requiresWiFi: true,
             retries: retries, retriesRemaining: 0, allowPause: true,
             metaData: "{\"rangeChunks\":true,\"rangePieceBytes\":\(piece)}", taskType: "ParallelDownloadTask")
    }

    final class Deferred {
        var work = [() -> Void]()
        func run() {
            let pending = work
            work.removeAll()
            pending.forEach { $0() }
        }
    }

    struct Harness {
        let store: RangeStore
        let downloader: RangeDownloader
        let transport = FakeTransport()
        let events = FakeEvents()
        /// Foreground checks wait here until the test runs them.
        let promotions = Deferred()
        /// Stall checks wait here until the test runs them.
        let stalls = Deferred()

        init(directory: URL) {
            store = RangeStore(directory: directory)
            downloader = RangeDownloader(store: store)
            downloader.transport = transport
            downloader.events = events
            downloader.now = { MinimalRangeFixtures.clock }
            downloader.restoreDelay = { $0() }
            let promotions = promotions
            downloader.promoteDelay = { promotions.work.append($0) }
            let stalls = stalls
            downloader.stallDelay = { _, work in stalls.work.append(work) }
        }
    }

    static func response(_ piece: Task, status: Int = 206, range: String? = nil, length: String? = nil) -> HTTPURLResponse {
        let metadata = rangeChunkMetadata(piece)!
        let from = Int64(metadata["from"]!)!, to = Int64(metadata["to"]!)!, total = metadata["rangeTotal"]!
        var headers = ["Accept-Ranges": "0-\(total)"]
        headers["Content-Range"] = range ?? "bytes \(from)-\(to)/\(total)"
        headers["Content-Length"] = length ?? String(to - from + 1)
        return HTTPURLResponse(url: URL(string: piece.url)!, statusCode: status, httpVersion: "HTTP/1.1", headerFields: headers)!
    }

    /// Delivers the piece bytes from [data] (or [body]) through the session callbacks.
    @discardableResult
    static func deliver(_ h: Harness, _ data: Data, status: Int = 206, body: Data? = nil, range: String? = nil,
                        length: Int? = nil) -> Bool {
        let piece = h.transport.current
        let metadata = rangeChunkMetadata(piece)!
        let from = Int(metadata["from"]!)!, to = Int(metadata["to"]!)!
        let payload = body ?? data.subdata(in: from..<(to + 1))
        let location = root.appendingPathComponent("location-\(UUID().uuidString)")
        try! payload.write(to: location)
        let response = response(piece, status: status, range: range, length: String(length ?? payload.count))
        _ = h.downloader.handleProgress(piece: piece, response: response, totalBytesWritten: Int64(payload.count / 2))
        let handled = h.downloader.handleFinished(piece: piece, response: response, location: location)
        _ = h.downloader.handleCompleted(piece: piece, error: nil)
        try? FileManager.default.removeItem(at: location)
        return handled
    }

    static func output(_ h: Harness, _ id: String) -> Data? {
        try? Data(contentsOf: h.events.destinationDirectory.appendingPathComponent("\(id).mkv"))
    }

    static func main() {
        try! FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }
        let mib = 1 << 20

        // Markers and planning.
        let marked = parent("plan", size: 5 * Int64(mib) / 2)
        check(provenRangeLength(marked) == Int64(5 * mib / 2), "proven length comes from Known-Content-Length")
        check(provenRangeLength(marked.copyWith(metaData: "{}")) == nil, "unmarked parent is not a range download")
        check(rangePieceBytes(marked) == Int64(mib), "piece size from metadata")
        check(rangePieceBytes(marked.copyWith(metaData: "{\"rangeChunks\":true,\"rangePieceBytes\":10}")) == minimumRangePieceBytes,
              "piece size has a 1 MiB floor")
        check(rangePieceBytes(marked.copyWith(metaData: "{\"rangeChunks\":true}")) == defaultRangePieceBytes, "default piece size")

        // A state saved before newer fields existed still decodes.
        do {
            var legacy = try! JSONSerialization.jsonObject(with: JSONEncoder().encode(
                RangeDownloadState(parent: marked, notificationConfig: nil, total: 10))) as! [String: Any]
            legacy.removeValue(forKey: "failed")
            legacy["committed"] = 4
            let decoded = try? JSONDecoder().decode(RangeDownloadState.self,
                                                    from: JSONSerialization.data(withJSONObject: legacy))
            check(decoded?.failed == false && decoded?.committed == 4, "legacy state decodes with defaults")
        }

        // Happy path: sequential pieces, exact bytes, monotonic progress, cleanup.
        do {
            let h = Harness(directory: root.appendingPathComponent("happy"))
            let size = 5 * mib / 2
            let data = source(size)
            let task = parent("happy", size: Int64(size))
            h.events.probe = h.downloader
            check(h.downloader.start(parent: task, notificationConfig: "{}"), "range download starts")
            let first = h.transport.current
            check(first.url == task.url && first.headers["Authorization"] == "fixture-auth", "piece keeps origin and auth")
            check(first.headers["Range"] == "bytes=0-\(mib - 1)" && first.headers["Accept-Encoding"] == "identity", "first piece range")
            check(first.headers["Known-Content-Length"] == nil && first.group == chunkGroup && first.requiresWiFi, "piece headers and WiFi")
            check(rangeChunkMetadata(first)?["parentTaskId"] == "happy", "piece names its parent")
            check(h.transport.started.first?.earliestBegin == nil, "first piece starts immediately")
            for _ in 0..<3 { check(deliver(h, data), "piece handled") }
            check(h.transport.started.count == 3, "three sequential pieces")
            check(h.transport.started[2].piece.headers["Range"] == "bytes=\(2 * mib)-\(size - 1)", "last piece is short")
            check(output(h, "happy") == data, "published bytes are exact")
            check(h.events.last("happy") == .complete && h.events.finishedIds == ["happy"], "complete and released")
            check(h.events.statuses.filter { $0.1 == .running }.count == 1, "running reported once")
            check(h.events.progress == h.events.progress.sorted(), "progress never decreases")
            check(h.events.notices.first == .running && h.events.notices.last == .complete, "notifications follow status")
            check(!h.downloader.owns(parentTaskId: "happy") && h.store.loadAll().isEmpty, "state removed")
            check(!FileManager.default.fileExists(atPath: h.store.partialURL("happy").path), "partial moved away")
            check(h.events.publishedFiles.count == 1, "published file reported for backup policy")
            check(h.events.probes > 5, "events delivered outside the lock")
        }

        // 406 with a stale token: retry the same range after backoff, keep committed bytes.
        do {
            let h = Harness(directory: root.appendingPathComponent("retry"))
            let size = 3 * mib
            let data = source(size)
            h.downloader.start(parent: parent("retry", size: Int64(size)), notificationConfig: nil)
            deliver(h, data)
            let before = h.downloader.state("retry")!
            check(before.committed == Int64(mib), "first piece committed")
            check(deliver(h, data, status: 406, body: Data("Signed token expired".utf8)), "406 handled")
            let retry = h.transport.started.last!
            check(retry.piece.headers["Range"] == "bytes=\(mib)-\(2 * mib - 1)", "same range retried")
            check(retry.piece.taskId != h.transport.started[1].piece.taskId, "new attempt id")
            check(retry.earliestBegin == clock.addingTimeInterval(2), "first retry waits 2 s in the session")
            check(h.downloader.state("retry")!.committed == Int64(mib), "committed bytes kept")
            check(h.events.last("retry") == .running, "no failure surfaced while retrying")
            deliver(h, data, range: "bytes \(mib)-\(2 * mib - 1)/999")
            check(h.transport.started.last!.earliestBegin == clock.addingTimeInterval(4), "second retry waits 4 s")
            deliver(h, data)
            check(h.downloader.state("retry")!.retriesRemaining == 3, "budget refilled after a committed piece")
            deliver(h, data)
            check(output(h, "retry") == data, "bytes exact after retries")
        }

        // A 200 that ignores Range is rejected on its first data, before any commit.
        do {
            let h = Harness(directory: root.appendingPathComponent("ignored"))
            let data = source(2 * mib)
            h.downloader.start(parent: parent("ignored", size: Int64(2 * mib)), notificationConfig: nil)
            let piece = h.transport.current
            let full = HTTPURLResponse(url: URL(string: piece.url)!, statusCode: 200, httpVersion: "HTTP/1.1",
                                       headerFields: ["Content-Length": String(2 * mib)])!
            check(h.downloader.handleProgress(piece: piece, response: full, totalBytesWritten: 10), "200 handled")
            check(h.transport.canceled == [piece.taskId], "ignored-range transfer canceled")
            check(h.downloader.handleCompleted(piece: piece, error: URLError(.cancelled)), "own cancellation absorbed")
            check(h.transport.started.count == 2 && h.events.last("ignored") != .failed, "retried without failing")
            deliver(h, data)
            deliver(h, data)
            check(output(h, "ignored") == data, "bytes exact after ignored range")
        }

        // A piece the session resumed itself is accepted only when its file is whole.
        do {
            let h = Harness(directory: root.appendingPathComponent("resumed"))
            let data = source(2 * mib)
            h.downloader.start(parent: parent("resumed", size: Int64(2 * mib)), notificationConfig: nil)
            func finishResumed(start: Int, file: Data) {
                let piece = h.transport.current
                let to = Int(rangeChunkMetadata(piece)!["to"]!)!
                let resumed = response(piece, range: "bytes \(start)-\(to)/\(2 * mib)", length: String(to - start + 1))
                let location = root.appendingPathComponent("resumed-\(UUID().uuidString)")
                try! file.write(to: location)
                _ = h.downloader.handleProgress(piece: piece, response: resumed, totalBytesWritten: Int64(file.count))
                _ = h.downloader.handleFinished(piece: piece, response: resumed, location: location)
                _ = h.downloader.handleCompleted(piece: piece, error: nil)
            }
            finishResumed(start: 1000, file: data.subdata(in: 1000..<mib))
            check(h.downloader.state("resumed")!.committed == 0 && h.transport.started.count == 2,
                  "resumed bytes without their prefix are rejected")
            finishResumed(start: 1000, file: data.subdata(in: 0..<mib))
            check(h.downloader.state("resumed")!.committed == Int64(mib), "whole resumed piece committed")
            finishResumed(start: mib + 5, file: data.subdata(in: mib..<(2 * mib)))
            check(output(h, "resumed") == data, "bytes exact after session resumes")
        }

        // Each consecutive failure halves the piece; a committed piece restores it.
        do {
            let h = Harness(directory: root.appendingPathComponent("shrink"))
            let data = source(20 * mib)
            h.downloader.start(parent: parent("shrink", size: Int64(20 * mib), piece: Int64(8 * mib)), notificationConfig: nil)
            check(h.transport.current.headers["Range"] == "bytes=0-\(8 * mib - 1)", "normal piece")
            _ = h.downloader.handleCompleted(piece: h.transport.current, error: URLError(.networkConnectionLost))
            check(h.transport.current.headers["Range"] == "bytes=0-\(4 * mib - 1)", "halved after one failure")
            _ = h.downloader.handleCompleted(piece: h.transport.current, error: URLError(.networkConnectionLost))
            check(h.transport.current.headers["Range"] == "bytes=0-\(2 * mib - 1)", "halved again")
            deliver(h, data)
            check(h.transport.current.headers["Range"] == "bytes=\(2 * mib)-\(10 * mib - 1)", "normal size after a commit")
            while h.downloader.owns(parentTaskId: "shrink") { deliver(h, data) }
            check(output(h, "shrink") == data, "bytes exact with shrinking pieces")
        }

        // An append from a canceled and restarted download is not committed.
        do {
            let h = Harness(directory: root.appendingPathComponent("generation"))
            let task = parent("generation", size: Int64(2 * mib))
            h.downloader.start(parent: task, notificationConfig: nil)
            let first = h.downloader.state("generation")!.generation
            _ = h.downloader.cancel(parentTaskId: "generation")
            h.downloader.start(parent: task, notificationConfig: nil)
            check(h.downloader.state("generation")!.generation != first, "restart gets a new generation")
        }

        // Exhausted retries fail the download but keep its bytes for a retry.
        do {
            let h = Harness(directory: root.appendingPathComponent("exhaust"))
            let data = source(3 * mib)
            let task = parent("exhaust", size: Int64(3 * mib), retries: 2)
            h.downloader.start(parent: task, notificationConfig: nil)
            deliver(h, data)
            for _ in 0..<3 {
                _ = h.downloader.handleCompleted(piece: h.transport.current, error: URLError(.networkConnectionLost))
            }
            check(h.transport.started.count == 4, "initial attempt plus two retries")
            check(h.events.last("exhaust") == .failed, "fails after the budget")
            check(h.events.statuses.last?.2?.type == .connection, "connection failure type")
            check(h.events.resumableIds == ["exhaust"] && h.events.finishedIds == ["exhaust"], "resumable and queue slot released")
            check(h.downloader.state("exhaust")!.failed && h.store.partialSize("exhaust") == Int64(mib), "committed bytes kept")
            check(h.downloader.activeParents().isEmpty, "failed parent is not active")
            h.downloader.restoreAfterLaunch()
            check(h.transport.started.count == 4, "failed download is not restarted by itself")
            let progressBefore = h.events.progress.count
            check(h.downloader.start(parent: task, notificationConfig: nil), "user retry accepted")
            check(h.events.progress.count == progressBefore + 1 && h.events.progress.last == Int64(mib),
                  "retained progress shown immediately")
            check(h.transport.current.headers["Range"] == "bytes=\(mib)-\(2 * mib - 1)", "retry continues at committed offset")
            check(h.downloader.state("exhaust")!.retriesRemaining == 2, "retry gets a full budget")
            deliver(h, data)
            deliver(h, data)
            check(output(h, "exhaust") == data, "bytes exact after a failed and retried download")
        }

        // 404 is not retried automatically, but keeps committed bytes.
        do {
            let h = Harness(directory: root.appendingPathComponent("missing"))
            let data = source(2 * mib)
            h.downloader.start(parent: parent("missing", size: Int64(2 * mib)), notificationConfig: nil)
            deliver(h, data)
            deliver(h, data, status: 404, body: Data("missing".utf8))
            check(h.events.last("missing") == .notFound && h.transport.started.count == 2, "404 is not retried")
            check(h.store.partialSize("missing") == Int64(mib) && h.downloader.owns(parentTaskId: "missing"), "404 keeps bytes")
            check(h.downloader.cancel(parentTaskId: "missing"), "failed download can be canceled")
            check(!FileManager.default.fileExists(atPath: h.store.partialURL("missing").path), "cancel deletes kept bytes")
        }

        // Stale attempts and orphans never touch the download.
        do {
            let h = Harness(directory: root.appendingPathComponent("stale"))
            let data = source(2 * mib)
            h.downloader.start(parent: parent("stale", size: Int64(2 * mib)), notificationConfig: nil)
            let old = h.transport.current
            _ = h.downloader.handleCompleted(piece: old, error: URLError(.timedOut))
            let location = root.appendingPathComponent("stale-location")
            try! data.subdata(in: 0..<mib).write(to: location)
            check(h.downloader.handleFinished(piece: old, response: response(old), location: location), "stale piece handled")
            check(h.downloader.state("stale")!.committed == 0, "stale completion ignored")
            let orphan = rangePieceTask(RangeDownloadState(parent: parent("ghost", size: 10), notificationConfig: nil, total: 10),
                                        from: 0, to: 9)
            check(h.downloader.handleProgress(piece: orphan, response: nil, totalBytesWritten: 1), "orphan handled")
            check(h.transport.canceled.contains(orphan.taskId), "orphan transfer canceled")
            check(!h.downloader.handleProgress(piece: parent("plain", size: 10).copyWith(group: "serie", taskType: "DownloadTask"),
                                               response: nil, totalBytesWritten: 1), "ordinary tasks are not intercepted")
        }

        // Pause drops only the piece in flight; resume continues at the committed offset.
        do {
            let h = Harness(directory: root.appendingPathComponent("pause"))
            let data = source(3 * mib)
            let task = parent("pause", size: Int64(3 * mib))
            h.downloader.start(parent: task, notificationConfig: nil)
            deliver(h, data)
            let inFlight = h.transport.current
            _ = h.downloader.handleProgress(piece: inFlight, response: response(inFlight), totalBytesWritten: 1000)
            check(h.downloader.pause(parentTaskId: "pause"), "pause accepted")
            check(h.transport.canceled.contains(inFlight.taskId), "piece in flight canceled")
            check(h.events.resumableIds == ["pause"] && h.events.last("pause") == .paused, "paused with resume marker")
            check(h.events.finishedIds == ["pause"], "paused parent releases its queue slot")
            check(!h.downloader.pause(parentTaskId: "pause"), "second pause refused")
            check(h.downloader.activeParents().isEmpty, "paused parent is not active")
            _ = h.downloader.handleCompleted(piece: inFlight, error: URLError(.cancelled))
            check(h.downloader.start(parent: task, notificationConfig: nil), "resume accepted")
            check(h.events.progress.last == h.downloader.state("pause")!.displayed, "resume shows retained progress")
            check(h.transport.current.headers["Range"] == "bytes=\(mib)-\(2 * mib - 1)", "resume at committed offset")
            let runningBefore = h.events.statuses.filter { $0.1 == .running }.count
            deliver(h, data)
            check(h.events.statuses.filter { $0.1 == .running }.count == runningBefore + 1, "running reported again after resume")
            deliver(h, data)
            check(output(h, "pause") == data, "bytes exact after pause")
        }

        // Cancel removes everything.
        do {
            let h = Harness(directory: root.appendingPathComponent("cancel"))
            let data = source(2 * mib)
            h.downloader.start(parent: parent("cancel", size: Int64(2 * mib)), notificationConfig: nil)
            deliver(h, data)
            check(h.downloader.cancel(parentTaskId: "cancel"), "cancel accepted")
            check(h.events.last("cancel") == .canceled && h.events.notices.last == .canceled, "canceled reported")
            check(h.store.loadAll().isEmpty && !FileManager.default.fileExists(atPath: h.store.partialURL("cancel").path),
                  "cancel removes state and partial")
            check(output(h, "cancel") == nil, "nothing published")
        }

        // Process termination: a new controller restores state and restarts a lost piece.
        do {
            let directory = root.appendingPathComponent("restore")
            let data = source(3 * mib)
            let task = parent("restore", size: Int64(3 * mib))
            let first = Harness(directory: directory)
            first.downloader.start(parent: task, notificationConfig: "{\"x\":1}")
            deliver(first, data)
            let lost = first.transport.current
            // Simulate an append interrupted by termination: extra bytes beyond committed.
            let handle = try! FileHandle(forWritingTo: first.store.partialURL("restore"))
            try! handle.seekToEnd()
            try! handle.write(contentsOf: Data(repeating: 9, count: 123))
            try! handle.close()

            let second = Harness(directory: directory)
            check(second.downloader.owns(parentTaskId: "restore"), "state restored")
            check(second.store.partialSize("restore") == Int64(mib), "interrupted append truncated")
            check(second.downloader.activeParents().map { $0.taskId } == ["restore"], "parent reported to Dart reconciliation")
            second.transport.live = [lost.taskId]
            second.downloader.restoreAfterLaunch()
            check(second.transport.started.isEmpty, "live piece is left running")
            second.transport.live = []
            second.downloader.restoreAfterLaunch()
            check(second.transport.current.headers["Range"] == "bytes=\(mib)-\(2 * mib - 1)", "lost piece restarted at offset")
            check(second.transport.canceled.contains(lost.taskId), "lost attempt abandoned before restarting")
            check(second.downloader.state("restore")!.notificationConfig == "{\"x\":1}", "notification config persisted")
            check(second.downloader.start(parent: task, notificationConfig: nil), "rescheduled enqueue continues")
            check(second.transport.started.count == 1, "continuing does not duplicate a live piece")
            deliver(second, data)
            deliver(second, data)
            check(output(second, "restore") == data, "bytes exact after restore")
        }

        // A shorter partial (lost write) falls back to the last whole piece.
        do {
            let directory = root.appendingPathComponent("short")
            let data = source(3 * mib)
            let first = Harness(directory: directory)
            first.downloader.start(parent: parent("short", size: Int64(3 * mib)), notificationConfig: nil)
            deliver(first, data)
            deliver(first, data)
            let handle = try! FileHandle(forWritingTo: first.store.partialURL("short"))
            try! handle.truncate(atOffset: UInt64(mib + 5))
            try! handle.close()
            let second = Harness(directory: directory)
            check(second.downloader.state("short")!.committed == Int64(mib), "committed aligned to a whole piece")
            second.downloader.restoreAfterLaunch()
            deliver(second, data)
            deliver(second, data)
            check(output(second, "short") == data, "bytes exact after realignment")
        }

        // In the background a piece runs to the end of the file; after a failure
        // pieces stay bounded. An idle background piece is recreated once the
        // app is active; one that delivers data is left alone.
        do {
            let h = Harness(directory: root.appendingPathComponent("promote"))
            let data = source(3 * mib)
            var active = false
            h.downloader.isAppActive = { active }
            h.downloader.start(parent: parent("promote", size: Int64(3 * mib)), notificationConfig: nil)
            let open = h.transport.current
            check(open.headers["Range"] == "bytes=0-\(3 * mib - 1)", "background piece covers up to four pieces")
            check(h.downloader.state("promote")!.pieceStartedInBackground, "background piece marked")
            _ = h.downloader.handleCompleted(piece: open, error: URLError(.timedOut))
            check(h.transport.current.headers["Range"] == "bytes=0-\(mib - 1)", "after a failure, background pieces are bounded")
            let waiting = h.transport.current
            active = true
            h.downloader.promoteOnForeground()
            check(h.transport.started.count == 2, "promotion waits before judging")
            h.promotions.run()
            check(h.transport.canceled.contains(waiting.taskId) && h.transport.started.count == 3, "idle piece recreated")
            check(!h.downloader.state("promote")!.pieceStartedInBackground, "recreated piece is foreground")
            h.downloader.promoteOnForeground()
            h.promotions.run()
            check(h.transport.started.count == 3, "foreground piece left alone")
            active = false
            deliver(h, data)
            let receiving = h.transport.current
            check(receiving.headers["Range"] == "bytes=\(mib)-\(3 * mib - 1)", "next background piece is large again")
            active = true
            h.downloader.promoteOnForeground()
            clock = clock.addingTimeInterval(1)
            _ = h.downloader.handleProgress(piece: receiving, response: response(receiving), totalBytesWritten: 4096)
            h.promotions.run()
            check(h.transport.started.count == 4, "a background piece receiving data is not restarted")
            deliver(h, data)
            check(output(h, "promote") == data, "bytes exact across background and foreground pieces")
        }

        // Back on screen, a throttled background piece gives way to an open-ended one,
        // unless it is fast, already holds most of its bytes, is as fast as the
        // connection allows, or was reduced after a failure.
        for (name, peak, first, last, restarted) in [
            ("throttled", 12_000_000, 1024, 4096, true), ("fast", 1_500_000, 1024, 1 * mib, false),
            ("nearly-done", 12_000_000, 3 * mib, 3 * mib + 4096, false), ("slow-connection", 900_000, 1024, 4096, false),
            ("after-failure", 12_000_000, 1024, 4096, false)] {
            let h = Harness(directory: root.appendingPathComponent("throttled-\(name)"))
            var active = true
            h.downloader.isAppActive = { active }
            h.downloader.isOnScreen = { active }
            h.downloader.start(parent: parent(name, size: Int64(9 * mib)), notificationConfig: nil)
            active = false
            deliver(h, source(9 * mib))
            if name == "after-failure" {
                _ = h.downloader.handleCompleted(piece: h.transport.current, error: URLError(.networkConnectionLost))
            }
            let piece = h.transport.current
            h.downloader.streamEnded(piece, peak: Int64(peak), tooShort: false)
            h.downloader.streamEnded(piece, peak: 0, tooShort: true)
            check(h.downloader.state(name)!.pieceStartedInBackground, "\(name): background piece")
            active = true
            h.downloader.promoteOnForeground()
            for bytes in [first, last] {
                clock = clock.addingTimeInterval(2)
                _ = h.downloader.handleProgress(piece: piece, response: response(piece), totalBytesWritten: Int64(bytes))
            }
            h.promotions.run()
            check(h.transport.canceled.contains(piece.taskId) == restarted, "\(name): restarted only when throttled")
            guard restarted else { continue }
            check(h.transport.current.taskId == piece.taskId, "\(name): nothing starts before the old connection ends")
            _ = h.downloader.handleCompleted(piece: piece, error: URLError(.cancelled))
            check(rangeStreamLimit(h.transport.current) != nil, "\(name): then open-ended")
            check(h.downloader.state(name)!.retriesRemaining == h.downloader.state(name)!.parent.retries, "\(name): no retry consumed")
        }

        // Background pieces are larger but bounded; the first piece is moved.
        do {
            let h = Harness(directory: root.appendingPathComponent("bounded"))
            let data = source(10 * mib)
            h.downloader.isAppActive = { false }
            h.downloader.start(parent: parent("bounded", size: Int64(10 * mib)), notificationConfig: nil)
            let piece = h.transport.current
            check(piece.headers["Range"] == "bytes=0-\(4 * mib - 1)", "background piece is four pieces, not the whole file")
            let location = root.appendingPathComponent("bounded-location")
            try! data.subdata(in: 0..<(4 * mib)).write(to: location)
            _ = h.downloader.handleFinished(piece: piece, response: response(piece), location: location)
            check(!FileManager.default.fileExists(atPath: location.path), "first piece moved into the partial file")
            check(h.store.partialSize("bounded") == Int64(4 * mib), "moved piece committed")
            check(h.transport.current.headers["Range"] == "bytes=\(4 * mib)-\(8 * mib - 1)", "next background piece bounded")
            h.downloader.isAppActive = { true }
            deliver(h, data)
            deliver(h, data)
            deliver(h, data)
            check(output(h, "bounded") == data, "bytes exact with background pieces")
        }

        // Termination during publication completes or publishes again.
        do {
            let directory = root.appendingPathComponent("publish")
            let data = source(mib)
            let task = parent("publish", size: Int64(mib))
            let first = Harness(directory: directory)
            first.downloader.start(parent: task, notificationConfig: nil)
            var state = first.downloader.state("publish")!
            state.publishing = true
            state.committed = Int64(mib)
            first.store.save(state)
            let destination = first.events.destinationDirectory.appendingPathComponent("publish.mkv")
            try! FileManager.default.createDirectory(at: first.events.destinationDirectory, withIntermediateDirectories: true)
            try! data.write(to: destination)
            try? FileManager.default.removeItem(at: first.store.partialURL("publish"))
            let second = Harness(directory: directory)
            check(second.downloader.start(parent: task, notificationConfig: nil), "interrupted publication handled")
            check(second.events.last("publish") == .complete && second.transport.started.isEmpty,
                  "published file completes without downloading again")
            check(second.store.loadAll().isEmpty, "completed state removed")

            let third = Harness(directory: root.appendingPathComponent("republish"))
            third.downloader.start(parent: parent("republish", size: Int64(mib)), notificationConfig: nil)
            let partial = third.store.partialURL("republish")
            try! data.write(to: partial)
            var pending = third.downloader.state("republish")!
            pending.publishing = true
            pending.committed = Int64(mib)
            pending.pieceTaskId = nil
            third.store.save(pending)
            let fourth = Harness(directory: root.appendingPathComponent("republish"))
            fourth.downloader.restoreAfterLaunch()
            check(fourth.events.last("republish") == .complete && output(fourth, "republish") == data,
                  "partial still present publishes again")
        }

        // A partial file without a state is removed at load.
        do {
            let directory = root.appendingPathComponent("orphan")
            try! FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
            try! Data(repeating: 1, count: 10).write(to: directory.appendingPathComponent("lost.partial"))
            try! Data("{not json".utf8).write(to: directory.appendingPathComponent("broken.json"))
            try! Data(repeating: 2, count: 10).write(to: directory.appendingPathComponent("broken.partial"))
            let h = Harness(directory: directory)
            check(!h.downloader.hasDownloads, "unreadable state discarded")
            check(((try? FileManager.default.contentsOfDirectory(atPath: directory.path)) ?? []).isEmpty,
                  "orphaned and unreadable partials removed")
        }

        // Group cancellation, untracked cleanup and WiFi policy changes.
        do {
            let h = Harness(directory: root.appendingPathComponent("admin"))
            h.downloader.start(parent: parent("admin-a", size: Int64(2 * mib)), notificationConfig: nil)
            h.downloader.start(parent: parent("admin-b", size: Int64(2 * mib)), notificationConfig: nil)
            h.downloader.start(parent: parent("admin-c", size: Int64(2 * mib)).copyWith(group: "movie"), notificationConfig: nil)
            let bPiece = h.downloader.state("admin-b")!.pieceTaskId!
            h.transport.wifiViolations = [bPiece]
            h.downloader.reapplyWiFiPolicy()
            check(h.transport.canceled == [bPiece] && h.downloader.state("admin-b")!.pieceTaskId != bPiece,
                  "only the piece under the old WiFi policy restarts")
            check(h.downloader.cancelAll(group: "serie") == 2, "group cancel counts its downloads")
            check(!h.downloader.owns(parentTaskId: "admin-a") && h.downloader.owns(parentTaskId: "admin-c"), "other groups kept")
            let statuses = h.events.statuses.count
            h.downloader.retainOnly(parentTaskIds: [])
            check(h.downloader.owns(parentTaskId: "admin-c"), "a download started by this process is never discarded")
            let relaunched = Harness(directory: root.appendingPathComponent("admin"))
            relaunched.downloader.retainOnly(parentTaskIds: [])
            check(!relaunched.downloader.owns(parentTaskId: "admin-c") && relaunched.store.loadAll().isEmpty,
                  "after a relaunch, untracked downloads are discarded")
            check(h.events.statuses.count == statuses && relaunched.events.statuses.isEmpty, "discarding reports nothing")
        }

        // Existing destination is replaced only by a complete, exact file.
        do {
            let h = Harness(directory: root.appendingPathComponent("replace"))
            let data = source(mib)
            try! FileManager.default.createDirectory(at: h.events.destinationDirectory, withIntermediateDirectories: true)
            try! Data("old".utf8).write(to: h.events.destinationDirectory.appendingPathComponent("replace.mkv"))
            h.downloader.start(parent: parent("replace", size: Int64(mib)), notificationConfig: nil)
            deliver(h, data, body: Data(repeating: 1, count: mib - 1))
            check(output(h, "replace") == Data("old".utf8), "short piece never published")
            deliver(h, data)
            check(output(h, "replace") == data, "complete file replaces the old one")
        }

        // A refused first piece is reported once, by the caller; a later refusal halts.
        do {
            let h = Harness(directory: root.appendingPathComponent("refuse"))
            h.transport.refuse = true
            check(!h.downloader.start(parent: parent("refuse", size: 10), notificationConfig: nil), "start refused")
            check(h.events.statuses.isEmpty && h.store.loadAll().isEmpty, "refused start leaves nothing and reports nothing")
            h.transport.refuse = false
            let data = source(2 * mib)
            h.downloader.start(parent: parent("refuse-later", size: Int64(2 * mib)), notificationConfig: nil)
            h.transport.refuse = true
            deliver(h, data)
            check(h.events.last("refuse-later") == .failed && h.store.partialSize("refuse-later") == Int64(mib),
                  "later refusal fails but keeps bytes")
        }

        // Prepare mode: requested by the app, pieces resolve the provider URL in the app.
        do {
            let h = Harness(directory: root.appendingPathComponent("prepare"))
            let data = source(2 * mib)
            var prepared = parent("prepare", size: Int64(2 * mib))
            prepared.headers["Host"] = "provider.example:8000"
            prepared.metaData = "{\"rangeChunks\":true,\"rangePieceBytes\":\(mib),\"rangePrepare\":true,"
                + "\"rangeSourceUrl\":\"http://provider.example:8000/movie/prepare.mkv\"}"
            h.downloader.start(parent: prepared, notificationConfig: nil)
            check(rangePiecePrepareUrl(h.transport.current) == "http://provider.example:8000/movie/prepare.mkv",
                  "prepared piece resolves the provider source URL")
            check(h.transport.current.headers["Host"] == nil, "prepared piece drops the provider Host")
            _ = h.downloader.handlePrepareFailed(piece: h.transport.current, reason: "HTTP 406", httpCode: 406)
            check(h.transport.started.count == 2 && h.events.last("prepare") != .failed, "failed preparation retries")
            check(rangePiecePrepareUrl(h.transport.current) != nil, "retry is prepared too")
            while h.downloader.owns(parentTaskId: "prepare") { deliver(h, data) }
            check(output(h, "prepare") == data, "prepared pieces produce exact bytes")

            let missing = Harness(directory: root.appendingPathComponent("prepare-404"))
            var gone = parent("prepare-404", size: 10)
            gone.metaData = "{\"rangeChunks\":true,\"rangePrepare\":true}"
            missing.downloader.start(parent: gone, notificationConfig: nil)
            check(rangePiecePrepareUrl(missing.transport.current) == gone.url, "without a source URL, the parent URL is prepared")
            _ = missing.downloader.handlePrepareFailed(piece: missing.transport.current, reason: "HTTP 404", httpCode: 404)
            check(missing.events.last("prepare-404") == .notFound, "a 404 while preparing is not found")
        }

        // The daemon cannot resolve the name: the download switches to prepared pieces.
        do {
            let h = Harness(directory: root.appendingPathComponent("switch"))
            let data = source(2 * mib)
            h.downloader.start(parent: parent("switch", size: Int64(2 * mib)), notificationConfig: nil)
            check(rangePiecePrepareUrl(h.transport.current) == nil, "normal piece is not prepared")
            _ = h.downloader.handleCompleted(piece: h.transport.current, error: URLError(.cannotFindHost))
            check(rangePiecePrepareUrl(h.transport.current) != nil && h.transport.started.last!.earliestBegin == nil,
                  "name failure switches to an immediate prepared piece")
            check(h.downloader.state("switch")!.retriesRemaining == 3, "the switch costs no retry")
            check(h.store.loadAll()["switch"]?.prepare == true, "the switch is persisted")
            deliver(h, data)
            check(rangePiecePrepareUrl(h.transport.current) != nil, "later pieces stay prepared")
            while h.downloader.owns(parentTaskId: "switch") { deliver(h, data) }
            check(output(h, "switch") == data, "switched download produces exact bytes")
        }

        // A foreground piece without any response switches the download to prepared pieces.
        do {
            let h = Harness(directory: root.appendingPathComponent("stall"))
            let data = source(2 * mib)
            h.downloader.start(parent: parent("stall", size: Int64(2 * mib)), notificationConfig: nil)
            let stuck = h.transport.current
            h.stalls.run()
            check(h.transport.canceled.contains(stuck.taskId), "stalled piece canceled")
            check(rangePiecePrepareUrl(h.transport.current) != nil && h.downloader.state("stall")!.prepare,
                  "stall switches to prepared pieces")
            check(h.downloader.state("stall")!.retriesRemaining == 3, "the switch costs no retry")
            h.stalls.run()
            check(h.transport.started.count == 2, "prepared pieces have no stall check")
            while h.downloader.owns(parentTaskId: "stall") { deliver(h, data) }
            check(output(h, "stall") == data, "stalled download completes with exact bytes")

            let alive = Harness(directory: root.appendingPathComponent("alive"))
            alive.downloader.start(parent: parent("alive", size: Int64(2 * mib)), notificationConfig: nil)
            _ = alive.downloader.handleProgress(piece: alive.transport.current, response: response(alive.transport.current),
                                                totalBytesWritten: 10)
            alive.stalls.run()
            check(alive.transport.canceled.isEmpty && !alive.downloader.state("alive")!.prepare,
                  "a piece that received data is not stalled")
        }

        streamPieces()
        streamSession()
        speedCollapse()

        print("Range fixtures passed: \(assertions) assertions")
    }

    /// When the controller asks for open-ended pieces, and how it validates them.
    static func streamPieces() {
        let mib = 1 << 20
        let data = source(8 * mib)
        for (screen, end) in [(true, mib - 1), (false, 4 * mib - 1)] {
            let h = Harness(directory: root.appendingPathComponent("stream-first-\(screen)"))
            h.downloader.isOnScreen = { screen }
            h.downloader.start(parent: parent("first", size: Int64(8 * mib), piece: Int64(4 * mib)), notificationConfig: nil)
            check(h.transport.current.headers["Range"] == "bytes=0-\(end)", "the first piece is small on screen only")
        }
        do {
            let h = Harness(directory: root.appendingPathComponent("stream-choice"))
            var onScreen = true
            h.downloader.isOnScreen = { onScreen }
            h.downloader.start(parent: parent("choice", size: Int64(8 * mib)), notificationConfig: nil)
            check(h.transport.current.headers["Range"] == "bytes=0-\(mib - 1)", "the first piece is bounded on screen too")
            h.stalls.work.removeAll()
            deliver(h, data)
            let stream = h.transport.current
            check(stream.headers["Range"] == "bytes=\(mib)-", "later pieces are open-ended on screen")
            check(rangeStreamLimit(stream) == Int64(mib) && rangeChunkMetadata(stream)?["to"] == String(8 * mib - 1),
                  "an open-ended piece covers the rest and is cut after a piece")
            check(h.stalls.work.isEmpty, "an open-ended piece has no stall check")
            check(stream.headers["Accept-Encoding"] == "identity" && stream.headers["Authorization"] == "fixture-auth",
                  "an open-ended piece keeps the piece headers")
            check(rangeChunkResponseError(stream, response: response(stream)) == nil, "exact open-ended response accepted")
            check(rangeChunkResponseError(stream, response: response(stream, range: "bytes \(mib + 1)-\(8 * mib - 1)/\(8 * mib)",
                                                                     length: String(7 * mib - 1))) != nil, "a later start is rejected")
            for (size, valid) in [(0, false), (1, true), (7 * mib, true), (7 * mib + 1, false)] {
                check((rangeChunkResponseError(stream, response: response(stream), fileSize: Int64(size)) == nil) == valid,
                      "open-ended size \(size)")
            }
            check(h.downloader.queueTasks(sessionTasks: []).map { $0.taskId } == ["choice"], "a stream holds its parent's slot")
            let other = parent("other", size: 10).copyWith(taskType: "DownloadTask")
            check(h.downloader.queueTasks(sessionTasks: [stream, other]).map { $0.taskId }.sorted() == ["choice", "other"],
                  "a piece in the session is not counted twice")

            // A failure falls back to a bounded piece; its commit restores streaming.
            _ = h.downloader.handleCompleted(piece: stream, error: URLError(.cannotFindHost))
            check(!h.downloader.state("choice")!.prepare, "a name failure of the app is not a daemon failure")
            check(rangeStreamLimit(h.transport.current) == nil && h.transport.started.last!.earliestBegin != nil,
                  "bounded and delayed after a failure")
            deliver(h, data)
            check(h.transport.current.headers["Range"] == "bytes=\(2 * mib)-", "streaming again after a commit")

            // Inactive but on screen: still a stream, not a discretionary piece.
            h.downloader.isAppActive = { false }
            deliver(h, data, body: data.subdata(in: (2 * mib)..<(3 * mib)), length: 6 * mib)
            check(rangeStreamLimit(h.transport.current) != nil && !h.downloader.state("choice")!.pieceStartedInBackground,
                  "an interrupted app still streams")
            onScreen = false
            deliver(h, data, body: data.subdata(in: (3 * mib)..<(4 * mib)), length: 5 * mib)
            check(h.transport.current.headers["Range"] == "bytes=\(4 * mib)-\(8 * mib - 1)" && rangeStreamLimit(h.transport.current) == nil,
                  "bounded large piece in the background")
            deliver(h, data)
            check(output(h, "choice") == data, "bytes exact with both kinds of pieces")
            check(h.downloader.queueTasks(sessionTasks: []).isEmpty, "a finished download holds no slot")
        }
        do {
            let h = Harness(directory: root.appendingPathComponent("stream-prepare"))
            h.downloader.isOnScreen = { true }
            var prepared = parent("stream-prepare", size: Int64(2 * mib))
            prepared.headers["Host"] = "provider.example:8000"
            prepared.metaData = "{\"rangeChunks\":true,\"rangePrepare\":true,\"rangeSourceUrl\":\"http://provider.example:8000/x.mkv\"}"
            h.downloader.start(parent: prepared, notificationConfig: nil)
            check(h.transport.current.headers["Range"] == "bytes=0-" && h.transport.current.headers["Host"] == nil
                    && rangePiecePrepareUrl(h.transport.current) == "http://provider.example:8000/x.mkv",
                  "a prepared download streams its first piece from the provider name")
        }
        do {
            let directory = root.appendingPathComponent("stream-orphan")
            try! FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
            try! Data(repeating: 1, count: 10).write(to: directory.appendingPathComponent("lost-r4.stream"))
            check(!Harness(directory: directory).downloader.hasDownloads, "no state")
            check(files(directory).isEmpty, "orphaned stream removed at load")
        }
    }

    static func files(_ directory: URL) -> [String] {
        ((try? FileManager.default.contentsOfDirectory(atPath: directory.path)) ?? []).sorted()
    }

    static func wait(_ message: String, until condition: () -> Bool) {
        let end = Date().addingTimeInterval(15)
        while !condition() {
            precondition(Date() < end, "timeout: \(message)")
            usleep(5_000)
        }
        assertions += 1
    }

    /// The real in-app session, fed by a stubbed URL protocol.
    static func streamSession() {
        let mib = 1 << 20
        let data = source(8 * mib)

        /// A download whose first MiB is committed and whose next piece is a stream.
        func streaming(_ id: String, script: @escaping (StubProtocol) -> Void) -> (Harness, RangeStreamSession, onScreen: (Bool) -> Void) {
            StubProtocol.script = script
            StubProtocol.lock.withLock { StubProtocol.ranges = [] }
            let h = Harness(directory: root.appendingPathComponent(id))
            h.events.probe = h.downloader
            let downloader = h.downloader
            let streams = RangeStreamSession(downloader: { downloader }, configuration: {
                let configuration = URLSessionConfiguration.ephemeral
                configuration.protocolClasses = [StubProtocol.self]
                return configuration
            })
            h.transport.streams = streams
            var onScreen = false // for a first piece of the full size
            h.downloader.isOnScreen = { onScreen }
            h.downloader.start(parent: parent(id, size: Int64(8 * mib), piece: Int64(2 * mib)), notificationConfig: nil)
            onScreen = true
            let first = h.transport.current
            let location = root.appendingPathComponent("\(id)-first")
            try! data.subdata(in: 0..<(2 * mib)).write(to: location)
            _ = h.downloader.handleFinished(piece: first, response: response(first), location: location)
            _ = h.downloader.handleCompleted(piece: first, error: nil)
            return (h, streams, { onScreen = $0 })
        }
        func displayed(_ h: Harness, _ id: String) -> Int64 { h.downloader.state(id)?.displayed ?? 0 }
        /// Sends [bytes], then nothing until the app closes the request.
        func hang(after bytes: Int) -> (StubProtocol) -> Void {
            { stub in
                stub.respond(total: 8 * mib)
                stub.send(data.subdata(in: stub.from..<(stub.from + bytes)))
                // Progress is reported at most every 0.5 s.
                usleep(600_000)
                stub.send(data.subdata(in: (stub.from + bytes)..<(stub.from + bytes + 1)))
            }
        }

        // Cut at the piece size, without the surplus already received.
        do {
            let (h, streams, _) = streaming("stream-full") { stub in
                stub.respond(total: 8 * mib)
                var offset = stub.from
                while offset < 8 * mib, !stub.isStopped {
                    let end = min(offset + 300_000, 8 * mib)
                    stub.send(data.subdata(in: offset..<end))
                    offset = end
                }
                if offset == 8 * mib { stub.finish() }
            }
            wait("streamed download completes") { !h.downloader.owns(parentTaskId: "stream-full") }
            streams.waitForTransfers()
            check(StubProtocol.ranges == ["bytes=\(2 * mib)-", "bytes=\(4 * mib)-", "bytes=\(6 * mib)-"], "one request per piece size")
            check(output(h, "stream-full") == data, "bytes exact after cuts")
            check(h.events.last("stream-full") == .complete && h.events.progress == h.events.progress.sorted(), "complete, monotonic")
            check(files(h.store.directory).isEmpty && streams.liveTaskIds.isEmpty && h.downloader.abandoned.isEmpty, "nothing left behind")
        }

        // A last response longer than the file is dropped whole, wherever its surplus is.
        for (id, before) in [("stream-surplus-first", true), ("stream-surplus-last", false)] {
            let (h, streams, _) = streaming(id) { stub in
                stub.respond(total: 8 * mib, headers: ["Content-Range": "bytes \(stub.from)-\(8 * mib - 1)/\(8 * mib)"])
                let last = stub.from == 6 * mib
                if last, before { stub.send(Data([0])) }
                stub.send(data.subdata(in: stub.from..<(8 * mib)))
                if last, !before {
                    usleep(100_000)
                    stub.send(Data([0]))
                }
                stub.finish()
            }
            wait("surplus rejected") { h.downloader.state(id)?.attempt == 5 }
            streams.waitForTransfers()
            let state = h.downloader.state(id)!
            check(state.committed == Int64(6 * mib) && state.retriesRemaining == 2, "surplus body never committed")
            check(rangeStreamLimit(h.transport.current) == nil, "bounded piece after a surplus body")
            _ = h.downloader.cancel(parentTaskId: id)
        }

        // Cut on collapse: the received prefix is committed, without consuming a retry.
        do {
            let (h, streams, _) = streaming("stream-collapse") { stub in
                stub.respond(total: 8 * mib)
                guard stub.from == 2 * mib else { return }
                stub.send(data.subdata(in: stub.from..<(stub.from + 1_500_000)))
                var offset = stub.from + 1_500_000
                while !stub.isStopped {
                    usleep(50_000)
                    stub.send(data.subdata(in: offset..<(offset + 1_000)))
                    offset += 1_000
                }
            }
            wait("collapsed piece committed") { h.downloader.state("stream-collapse")!.committed > Int64(2 * mib) }
            let state = h.downloader.state("stream-collapse")!
            check(state.committed >= Int64(2 * mib + 1_500_000) && state.committed < Int64(4 * mib), "cut before the piece size")
            check(state.retriesRemaining == 3 && h.transport.started.last!.earliestBegin == nil, "a collapse is not a failure")
            check(h.transport.current.headers["Range"] == "bytes=\(state.committed)-", "next request starts at the exact offset")
            check((try? Data(contentsOf: h.store.partialURL("stream-collapse"))) == data.prefix(Int(state.committed)), "prefix exact")
            _ = h.downloader.cancel(parentTaskId: "stream-collapse")
            streams.waitForTransfers()
            check(files(h.store.directory).isEmpty && h.downloader.abandoned.isEmpty, "cancel removes everything")
        }

        // The app leaves the screen: the prefix is committed and a bounded piece follows.
        do {
            let (h, streams, onScreen) = streaming("stream-background", script: hang(after: 3 * mib / 2))
            wait("stream receives") { displayed(h, "stream-background") > Int64(3 * mib) }
            onScreen(false)
            h.downloader.isAppActive = { false }
            h.downloader.enterBackground()
            streams.waitForTransfers()
            let state = h.downloader.state("stream-background")!
            check((0...1).contains(state.committed - Int64(2 * mib + 3 * mib / 2)), "hand-over keeps every byte")
            check(h.transport.current.headers["Range"] == "bytes=\(state.committed)-\(8 * mib - 1)" && state.pieceStartedInBackground,
                  "bounded background piece follows")
            check(state.retriesRemaining == 3 && h.transport.started.last!.earliestBegin == nil, "the hand-over costs no retry")
            h.downloader.enterBackground()
            check(h.transport.canceled.isEmpty, "a bounded piece is not cut")
            deliver(h, data)
            check(output(h, "stream-background") == data, "bytes exact after the hand-over")
        }

        // Too few bytes to keep: another piece, without consuming a retry.
        do {
            let (h, streams, onScreen) = streaming("stream-empty", script: { _ in })
            onScreen(false)
            h.downloader.enterBackground()
            streams.waitForTransfers()
            let state = h.downloader.state("stream-empty")!
            check(state.committed == Int64(2 * mib) && state.retriesRemaining == 3, "an empty cut costs nothing")
            check(h.transport.started.count == 3 && rangeStreamLimit(h.transport.current) == nil
                    && h.transport.started.last!.earliestBegin == nil, "bounded piece at once")
            check(h.downloader.abandoned.isEmpty, "nothing abandoned")
        }

        // A new WiFi requirement cuts a stream like the background does.
        do {
            let (h, streams, _) = streaming("stream-wifi", script: hang(after: 3 * mib / 2))
            wait("stream receives") { displayed(h, "stream-wifi") > Int64(3 * mib) }
            h.transport.wifiViolations = [h.transport.current.taskId]
            h.downloader.reapplyWiFiPolicy()
            wait("prefix committed") { h.downloader.state("stream-wifi")!.committed > Int64(3 * mib) }
            check(h.transport.canceled.isEmpty, "the old stream ends before the next request")
            _ = h.downloader.cancel(parentTaskId: "stream-wifi")
            streams.waitForTransfers()
        }

        // Pause and cancel during a stream.
        do {
            let (h, streams, _) = streaming("stream-pause", script: hang(after: 3 * mib / 2))
            wait("stream receives") { displayed(h, "stream-pause") > Int64(3 * mib) }
            check(h.downloader.pause(parentTaskId: "stream-pause"), "pause accepted")
            streams.waitForTransfers()
            check(h.downloader.state("stream-pause")!.committed == Int64(2 * mib) && h.transport.started.count == 2,
                  "pause drops the piece in flight and starts nothing")
            check(h.downloader.abandoned.isEmpty, "paused stream's completion absorbed")
            check(files(h.store.directory) == ["stream-pause.json", "stream-pause.partial"], "stream file removed")
            check(h.downloader.start(parent: parent("stream-pause", size: Int64(8 * mib)), notificationConfig: nil), "resume")
            check(h.transport.current.headers["Range"] == "bytes=\(2 * mib)-", "resume streams from the committed offset")
            wait("resumed stream receives") { StubProtocol.lock.withLock { StubProtocol.ranges.count } == 2 }
            check(h.downloader.cancel(parentTaskId: "stream-pause"), "cancel accepted")
            streams.waitForTransfers()
            check(files(h.store.directory).isEmpty && h.downloader.abandoned.isEmpty && h.transport.started.count == 3,
                  "canceled stream leaves nothing")
            check(h.events.last("stream-pause") == .canceled, "canceled reported")
        }

        // A lost connection: enough bytes are committed, too few are a failure.
        for (id, bytes) in [("stream-lost", 3 * mib / 2), ("stream-lost-early", 1000)] {
            let (h, streams, _) = streaming(id) { stub in
                guard stub.from == 2 * mib else { return }
                stub.respond(total: 8 * mib)
                stub.send(data.subdata(in: stub.from..<(stub.from + bytes)))
                usleep(100_000)
                stub.fail(URLError(.networkConnectionLost))
            }
            wait("next piece started") { h.downloader.state(id)!.attempt == 3 }
            let state = h.downloader.state(id)!
            if bytes > mib {
                check(state.committed == Int64(2 * mib + bytes) && state.retriesRemaining == 3, "valid prefix committed")
                check(rangeStreamLimit(h.transport.current) != nil, "next stream starts at once")
            } else {
                check(state.committed == Int64(2 * mib) && state.retriesRemaining == 2, "early loss consumes a retry")
                check(rangeStreamLimit(h.transport.current) == nil && h.transport.started.last!.earliestBegin != nil,
                      "bounded piece after the delay")
            }
            _ = h.downloader.cancel(parentTaskId: id)
            streams.waitForTransfers()
        }

        // HTTP errors, and a response that ignores Range.
        do {
            let (h, streams, _) = streaming("stream-404") { stub in
                stub.respond(total: 8 * mib, status: 404, headers: ["Content-Length": "4"])
                stub.send(Data("gone".utf8))
                stub.finish()
            }
            wait("404 ends the download") { h.downloader.state("stream-404")!.failed }
            streams.waitForTransfers()
            check(h.events.last("stream-404") == .notFound && h.transport.started.count == 2, "404 is not found")

            let (i, others, _) = streaming("stream-200") { stub in
                stub.respond(total: 8 * mib, status: 200, headers: ["Content-Length": String(8 * mib)])
                stub.send(data)
            }
            wait("200 rejected") { i.downloader.state("stream-200")!.attempt == 3 }
            others.waitForTransfers()
            check(i.downloader.state("stream-200")!.committed == Int64(2 * mib) && i.downloader.state("stream-200")!.retriesRemaining == 2,
                  "a full body is never committed")
            check(i.downloader.abandoned.isEmpty, "rejected stream's completion absorbed")
        }
    }

    /// Same cases as RangePieceInputTest.kt and the Dart "speed collapse" group.
    static func speedCollapse() {
        var detector = SpeedCollapseDetector()
        var now = 0.0
        /// Receives a chunk every [every] ms; the ms after which the speed collapsed.
        func receive(_ rate: Int, _ millis: Int, every: Int = 10) -> Int? {
            for elapsed in stride(from: every, through: millis, by: every) {
                now += Double(every) / 1000
                if detector.add(rate * every / 1000, at: now) { return elapsed }
            }
            return nil
        }
        func reset() {
            detector = SpeedCollapseDetector()
            now = 1_000
        }
        reset()
        check(receive(5_000_000, 30_000) == nil && abs(detector.peak - 5_000_000) <= 50_000, "steady rate is not cut")
        reset()
        check(receive(10_000_000, 3_000) == nil, "fast phase")
        check((2_600...2_900).contains(receive(500_000, 10_000) ?? 0), "collapse cut after two seconds")
        reset()
        check(receive(10_000_000, 300) == nil, "short burst")
        check((2_800...3_000).contains(receive(100_000, 10_000) ?? 0), "collapse after a burst shorter than the window")
        reset()
        check(receive(900_000, 3_000) == nil && receive(10_000, 20_000) == nil, "peak below 1 MB/s is not cut")
        for period in [0.95, 1.0, 1.05] {
            reset()
            check(receive(10_000_000, 3_000) == nil, "fast phase")
            var bursts = 0
            var cut = false
            while !cut, bursts < 10 {
                now += period
                bursts += 1
                for i in 0..<50 where !cut { cut = detector.add(8_192, at: now + Double(i) * 1e-5) }
            }
            check(cut && (3...4).contains(bursts), "one burst every \(period) s is cut, after \(bursts)")
        }
        reset()
        check(receive(10_000_000, 3_000) == nil, "fast phase")
        now += 20
        check(receive(10_000_000, 5_000) == nil, "stall then recovery is not cut")
        reset()
        check(receive(10_000_000, 3_000) == nil, "fast phase")
        now += 5
        check(receive(100_000, 10) == nil, "lone chunk")
        now += 5
        check(receive(10_000_000, 5_000) == nil, "lone chunk inside a stall is not cut")
        reset()
        check(receive(30_000_000, 3_000) == nil && receive(8_000_000, 20_000) == nil, "30 to 8 MB/s is not cut")
        // Dart cases with other chunk rates.
        reset()
        check(receive(12_000_000, 3_000, every: 50) == nil, "fast phase")
        check((2_000...4_000).contains(receive(400_000, 30_000, every: 1_000) ?? 0), "one chunk per second is cut")
        reset()
        check(receive(12_000_000, 3_000, every: 50) == nil && receive(400_000, 1_500, every: 50) == nil
                && receive(12_000_000, 30_000, every: 50) == nil, "a short drop is not cut")
    }
}
