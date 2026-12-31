//
//  RangeStreamSession.swift
//  background_downloader (IPTV local patch, see LOCAL_PATCHES.md)
//
//  Receives open-ended range pieces (`Range: bytes=N-`) in the app while it is on
//  screen, and closes each one after its planned size or once the provider
//  throttles it. The bytes received then go through RangeDownloader like those of
//  a bounded piece.
//

import Foundation
import os.log

/// Recognises a provider that throttles the rest of a response. Same rule as the
/// Dart and Kotlin engines, evaluated only when bytes arrive:
/// - [rate]: bytes received in the last second, `(now - 1 s, now]`;
/// - [peak]: highest [rate] since the first byte;
/// - low: [peak] of at least 1 MB/s and [rate] under 30 % of it (of 10 MB/s for a
///   faster peak);
/// - collapsed: 2 s of low time in a row. The first low read counts for nothing,
///   each following one for the time since the previous read, at most 1 s.
struct SpeedCollapseDetector {
    private(set) var rate: Int64 = 0
    private(set) var peak: Int64 = 0
    private var recent = [(time: TimeInterval, bytes: Int64)]()
    private var previous: TimeInterval = 0
    private var low: TimeInterval?

    /// Adds [bytes] received at [now] (monotonic seconds); true once collapsed.
    mutating func add(_ bytes: Int, at now: TimeInterval) -> Bool {
        recent.append((now, Int64(bytes)))
        rate += Int64(bytes)
        while let oldest = recent.first, now - oldest.time >= 1 {
            rate -= oldest.bytes
            recent.removeFirst()
        }
        peak = max(peak, rate)
        let isLow = peak >= 1_000_000 && Double(rate) < 0.3 * Double(min(peak, 10_000_000))
        low = isLow ? low.map { $0 + min(now - previous, 1) } ?? 0 : nil
        previous = now
        return (low ?? 0) >= 2
    }
}

final class RangeStreamSession: NSObject, URLSessionDataDelegate {
    /// Why the app ended a transfer.
    enum Stop {
        /// Planned size reached or speed collapsed: the bytes are kept.
        case cut
        /// App in background or new WiFi requirement: kept if worth it, and no
        /// failure otherwise.
        case interrupted
        /// Abandoned by the controller: the bytes are dropped.
        case canceled
    }

    final class Transfer {
        let piece: Task
        let request: URLRequest
        fileprivate let file: URL
        fileprivate let output: FileHandle
        /// Bytes to receive at most.
        fileprivate let limit: Int64
        /// Whether [limit] is the end of the file: the body must end there too.
        fileprivate let isLast: Bool
        /// Left once the controller has handled the end of the transfer.
        fileprivate let handled = DispatchGroup()
        fileprivate var task: URLSessionDataTask?
        fileprivate var stop: Stop? // under the session's lock
        // Used only on the delegate queue.
        fileprivate var received: Int64 = 0
        fileprivate var detector = SpeedCollapseDetector()
        fileprivate var lastProgress: TimeInterval = 0
        fileprivate var failure: Error?

        fileprivate init(piece: Task, request: URLRequest, file: URL, output: FileHandle, limit: Int64, isLast: Bool) {
            self.piece = piece
            self.request = request
            self.file = file
            self.output = output
            self.limit = limit
            self.isLast = isLast
        }
    }

    /// An interrupted or failed transfer keeps its bytes from this size on.
    private static let minimumKept: Int64 = 1 << 20
    private let downloader: () -> RangeDownloader
    private let configuration: () -> URLSessionConfiguration
    /// Never held while calling the downloader, which calls this session under its own lock.
    private let lock = NSLock()
    /// By piece task id, until the controller has handled their end.
    private var transfers = [String: Transfer]()
    private lazy var session: URLSession = {
        let configuration = configuration()
        configuration.urlCache = nil
        return URLSession(configuration: configuration, delegate: self, delegateQueue: nil)
    }()

    init(downloader: @escaping () -> RangeDownloader, configuration: @escaping () -> URLSessionConfiguration) {
        self.downloader = downloader
        self.configuration = configuration
    }

    // MARK: Transport side

    /// Starts [piece]; it is registered when this returns.
    func start(piece: Task, request: URLRequest) -> Bool {
        guard let metadata = rangeChunkMetadata(piece), let limit = rangeStreamLimit(piece),
              let from = Int64(metadata["from"] ?? ""), let to = Int64(metadata["to"] ?? "") else { return false }
        let file = downloader().store.streamURL(piece.taskId)
        guard FileManager.default.createFile(atPath: file.path, contents: nil),
              let output = try? FileHandle(forWritingTo: file) else {
            os_log("Could not create range stream %{public}@", log: log, type: .error, file.path)
            return false
        }
        let transfer = Transfer(piece: piece, request: request, file: file, output: output,
                                limit: min(limit, to - from + 1), isLast: limit >= to - from + 1)
        transfer.handled.enter()
        lock.withLock {
            let task = session.dataTask(with: request)
            task.taskDescription = piece.taskId
            transfer.task = task
            transfers[piece.taskId] = transfer
            task.resume()
        }
        return true
    }

    /// Ends a transfer; its completion then follows as usual. Returns false when
    /// [pieceTaskId] is not an open-ended piece.
    func stop(_ pieceTaskId: String, _ stop: Stop) -> Bool {
        lock.withLock {
            guard let transfer = transfers[pieceTaskId] else { return false }
            if transfer.stop == nil || stop == .canceled { transfer.stop = stop }
            transfer.task?.cancel()
            return true
        }
    }

    func transfer(_ pieceTaskId: String) -> Transfer? { lock.withLock { transfers[pieceTaskId] } }

    var liveTaskIds: Set<String> { lock.withLock { Set(transfers.keys) } }

    /// Blocks until the end of every current transfer has been handled.
    func waitForTransfers() {
        lock.withLock { Array(transfers.values) }.forEach { $0.handled.wait() }
    }

    // MARK: URLSession side

    private func transfer(of task: URLSessionTask) -> Transfer? { task.taskDescription.flatMap { transfer($0) } }

    private func isStopped(_ transfer: Transfer) -> Bool { lock.withLock { transfer.stop != nil } }

    func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive response: URLResponse,
                    completionHandler: @escaping (URLSession.ResponseDisposition) -> Void) {
        // An HTTP error is reported at the end, with its body.
        if let transfer = transfer(of: dataTask), let http = response as? HTTPURLResponse, http.statusCode < 400 {
            // Rejects an unusable response before its body.
            _ = downloader().handleProgress(piece: transfer.piece, response: http, totalBytesWritten: 0)
        }
        completionHandler(.allow)
    }

    func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
        // Blocks still queued after a failed write would leave a gap in the file.
        guard let transfer = transfer(of: dataTask), transfer.failure == nil, !isStopped(transfer) else { return }
        if transfer.isLast, transfer.received + Int64(data.count) > transfer.limit, !isHttpError(dataTask) {
            // More bytes than the file has left: none of them can be trusted.
            transfer.failure = URLError(.cannotParseResponse)
            _ = stop(transfer.piece.taskId, .canceled)
            return
        }
        let kept = data.prefix(Int(min(Int64(data.count), transfer.limit - transfer.received)))
        do {
            try transfer.output.write(contentsOf: kept)
        } catch {
            os_log("Could not write range stream %{public}@: %{public}@", log: log, type: .error, transfer.file.path, "\(error)")
            transfer.failure = error
            dataTask.cancel()
            return
        }
        transfer.received += Int64(kept.count)
        let now = ProcessInfo.processInfo.systemUptime
        let collapsed = transfer.detector.add(kept.count, at: now)
        let full = transfer.received == transfer.limit && !transfer.isLast
        if collapsed || full {
            os_log("Range piece %{public}@ cut after %lld bytes: %{public}@, rate=%lld peak=%lld", log: log, type: .info,
                   transfer.piece.taskId, transfer.received, full ? "piece full" : "speed collapsed",
                   transfer.detector.rate, transfer.detector.peak)
            _ = stop(transfer.piece.taskId, .cut)
        } else if now - transfer.lastProgress >= 0.5, !isHttpError(dataTask) {
            transfer.lastProgress = now
            _ = downloader().handleProgress(piece: transfer.piece, response: dataTask.response as? HTTPURLResponse,
                                            totalBytesWritten: transfer.received)
        }
    }

    /// The single end of a transfer, whatever ended it: its connection is closed.
    func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        guard let transfer = transfer(of: task) else { return }
        try? transfer.output.close()
        let piece = transfer.piece
        let stop = lock.withLock { transfer.stop }
        let error = transfer.failure ?? error
        os_log("Range piece %{public}@ ended after %lld bytes: stop=%{public}@ error=%{public}@", log: log, type: .info,
               piece.taskId, transfer.received, "\(String(describing: stop))", "\(String(describing: error))")
        downloader().streamEnded(piece, peak: transfer.detector.peak,
                                 tooShort: stop == .interrupted && transfer.received < RangeStreamSession.minimumKept)
        if stop == .canceled {
            _ = downloader().handleCompleted(piece: piece, error: error)
        } else if stop == .cut || transfer.received == transfer.limit || transfer.received >= RangeStreamSession.minimumKept || isHttpError(task) {
            // Same order as a download task: file, then completion.
            _ = downloader().handleFinished(piece: piece, response: task.response as? HTTPURLResponse, location: transfer.file)
            _ = downloader().handleCompleted(piece: piece, error: nil)
        } else if stop == .interrupted {
            downloader().restartPiece(piece)
        } else {
            _ = downloader().handleCompleted(piece: piece, error: error ?? URLError(.networkConnectionLost))
        }
        try? FileManager.default.removeItem(at: transfer.file)
        lock.withLock { _ = transfers.removeValue(forKey: piece.taskId) }
        transfer.handled.leave()
    }

    private func isHttpError(_ task: URLSessionTask) -> Bool {
        ((task.response as? HTTPURLResponse)?.statusCode ?? 0) >= 400
    }
}
