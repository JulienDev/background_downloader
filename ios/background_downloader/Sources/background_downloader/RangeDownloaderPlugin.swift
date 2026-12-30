//
//  RangeDownloaderPlugin.swift
//  background_downloader (IPTV local patch, see LOCAL_PATCHES.md)
//
//  Connects RangeDownloader to the plugin's background URLSession, Dart
//  updates, notifications, holding queue and application lifecycle.
//

import Foundation
import UIKit
import os.log

/// Resolves a provider redirect in the app process, which uses the app's DNS
/// settings (its encrypted DNS), unlike nsurlsessiond. Each request stops at
/// its final response, without reading the body.
final class RangePrepareSession: NSObject, URLSessionDataDelegate {
    static let shared = RangePrepareSession()
    private let lock = NSLock()
    private var handlers = [Int: (HTTPURLResponse?, Error?) -> Void]()
    private lazy var session: URLSession = {
        let configuration = URLSessionConfiguration.ephemeral
        configuration.timeoutIntervalForRequest = 30
        return URLSession(configuration: configuration, delegate: self, delegateQueue: nil)
    }()

    func resolve(_ request: URLRequest, completion: @escaping (HTTPURLResponse?, Error?) -> Void) -> URLSessionDataTask {
        let task = session.dataTask(with: request)
        lock.withLock { handlers[task.taskIdentifier] = completion }
        task.resume()
        return task
    }

    private func finish(_ task: URLSessionTask, _ response: HTTPURLResponse?, _ error: Error?) {
        guard let handler = lock.withLock({ handlers.removeValue(forKey: task.taskIdentifier) }) else { return }
        handler(response, error)
    }

    func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive response: URLResponse,
                    completionHandler: @escaping (URLSession.ResponseDisposition) -> Void) {
        completionHandler(.cancel)
        finish(dataTask, response as? HTTPURLResponse, nil)
    }

    func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        finish(task, nil, error ?? URLError(.badServerResponse))
    }
}

/// Keeps the app running while a piece is prepared in the background.
private final class RangeBackgroundAssertion {
    private let lock = NSLock()
    private var identifier = UIBackgroundTaskIdentifier.invalid

    init(name: String) {
        identifier = UIApplication.shared.beginBackgroundTask(withName: name) { [weak self] in self?.end() }
    }

    func end() {
        lock.withLock {
            guard identifier != .invalid else { return }
            UIApplication.shared.endBackgroundTask(identifier)
            identifier = .invalid
        }
    }
}

extension RangeStreamSession {
    static let shared = RangeStreamSession(downloader: { .shared }, configuration: {
        let configuration = URLSessionConfiguration.ephemeral
        // Same proxy as the other pieces.
        configuration.connectionProxyDictionary = UrlSessionDelegate.urlSession?.configuration.connectionProxyDictionary
        return configuration
    })
}

/// Runs piece transfers on the plugin's background URLSession, and open-ended
/// pieces in the app.
final class URLSessionRangeTransport: RangeTransport {
    private let lock = NSLock()
    private var tasks = [String: URLSessionDownloadTask]()
    /// Prepared pieces still resolving their URL (nil while waiting to start).
    private var preparing = [String: URLSessionDataTask?]()

    func start(piece: Task, earliestBegin: Date?) -> Bool {
        if rangeStreamLimit(piece) != nil {
            // The app resolves names itself here: no preparation needed.
            guard let request = request(piece: piece, url: rangePiecePrepareUrl(piece) ?? piece.url) else { return false }
            return RangeStreamSession.shared.start(piece: piece, request: request)
        }
        if let prepareUrl = rangePiecePrepareUrl(piece) {
            return startPrepared(piece: piece, prepareUrl: prepareUrl, earliestBegin: earliestBegin)
        }
        return startTransfer(piece: piece, url: piece.url, earliestBegin: earliestBegin)
    }

    /// Resolves the provider redirect in the app, then transfers the final URL
    /// at once: its token may expire within seconds. The wait for
    /// [earliestBegin] happens before resolving, for the same reason.
    private func startPrepared(piece: Task, prepareUrl: String, earliestBegin: Date?) -> Bool {
        guard let url = URL(string: prepareUrl), let from = rangeChunkMetadata(piece)?["from"] else { return false }
        lock.withLock { preparing[piece.taskId] = .some(nil) }
        let assertion = RangeBackgroundAssertion(name: "range-prepare-\(piece.taskId)")
        let delay = max(earliestBegin?.timeIntervalSinceNow ?? 0, 0)
        DispatchQueue.global().asyncAfter(deadline: .now() + delay) {
            guard self.lock.withLock({ self.preparing[piece.taskId] != nil }) else {
                assertion.end()
                return
            }
            var request = URLRequest(url: url)
            for (key, value) in piece.headers where key.lowercased() != "range" {
                request.setValue(value, forHTTPHeaderField: key)
            }
            request.setValue("bytes=\(from)-\(from)", forHTTPHeaderField: "Range")
            request.setValue("identity", forHTTPHeaderField: "Accept-Encoding")
            request.allowsCellularAccess = !taskRequiresWiFi(task: piece)
            os_log("Range piece %{public}@ preparing %{public}@ headers=%{public}@", log: log, type: .info,
                   piece.taskId, prepareUrl, "\(request.allHTTPHeaderFields ?? [:])")
            let task = RangePrepareSession.shared.resolve(request) { response, error in
                defer { assertion.end() }
                guard self.lock.withLock({ self.preparing.removeValue(forKey: piece.taskId) != nil }) else { return }
                guard let response = response, let finalUrl = response.url else {
                    _ = RangeDownloader.shared.handlePrepareFailed(
                        piece: piece, reason: "\(error?.localizedDescription ?? "no response") error=\(String(describing: error))",
                        httpCode: nil)
                    return
                }
                let contentRange = response.value(forHTTPHeaderField: "Content-Range")?.lowercased() ?? ""
                guard response.statusCode == 206, contentRange.hasPrefix("bytes \(from)-") else {
                    _ = RangeDownloader.shared.handlePrepareFailed(
                        piece: piece, reason: "HTTP \(response.statusCode) final=\(finalUrl) headers=\(response.allHeaderFields)",
                        httpCode: response.statusCode)
                    return
                }
                os_log("Range piece %{public}@ prepared %{public}@ -> %{public}@", log: log, type: .info,
                       piece.taskId, prepareUrl, finalUrl.absoluteString)
                if !self.startTransfer(piece: piece, url: finalUrl.absoluteString, earliestBegin: nil) {
                    _ = RangeDownloader.shared.handlePrepareFailed(
                        piece: piece, reason: "Could not start the transfer of \(finalUrl)", httpCode: nil)
                }
            }
            self.lock.withLock {
                if self.preparing[piece.taskId] != nil { self.preparing[piece.taskId] = task }
            }
        }
        return true
    }

    private func startTransfer(piece: Task, url: String, earliestBegin: Date?) -> Bool {
        UrlSessionDelegate.createUrlSession()
        guard let session = UrlSessionDelegate.urlSession, let request = request(piece: piece, url: url) else { return false }
        let task = session.downloadTask(with: request)
        task.taskDescription = jsonStringFor(task: piece)
        task.priority = 1 - Float(piece.priority) / 10
        if let earliestBegin = earliestBegin {
            task.earliestBeginDate = earliestBegin
        }
        lock.withLock {
            // Forget finished transfers so their objects are not retained.
            tasks = tasks.filter { $0.value.state != .completed }
            tasks[piece.taskId] = task
        }
        task.resume()
        return true
    }

    private func request(piece: Task, url: String) -> URLRequest? {
        guard let url = URL(string: url) else { return nil }
        var request = URLRequest(url: url)
        for (key, value) in piece.headers {
            request.setValue(value, forHTTPHeaderField: key)
        }
        if taskRequiresWiFi(task: piece) {
            request.allowsCellularAccess = false
        }
        // A stalled piece must fail quickly so a fresh attempt replaces it; the
        // session-wide request timeout can be much longer.
        request.timeoutInterval = 120
        return request
    }

    func cutStream(pieceTaskId: String) -> Bool {
        RangeStreamSession.shared.stop(pieceTaskId, .interrupted)
    }

    func cancel(pieceTaskId: String) {
        if RangeStreamSession.shared.stop(pieceTaskId, .canceled) { return }
        if let entry = lock.withLock({ preparing.removeValue(forKey: pieceTaskId) }) {
            entry?.cancel()
            return
        }
        if let task = lock.withLock({ tasks.removeValue(forKey: pieceTaskId) }) {
            task.cancel()
            return
        }
        UrlSessionDelegate.createUrlSession()
        UrlSessionDelegate.urlSession?.getAllTasks { sessionTasks in
            sessionTasks.filter { getTaskFrom(urlSessionTask: $0)?.taskId == pieceTaskId }.forEach { $0.cancel() }
        }
    }

    func liveTaskIds(_ completion: @escaping (Set<String>) -> Void) {
        UrlSessionDelegate.createUrlSession()
        // A piece resolving its URL is in flight too, and so is an open-ended one.
        let resolving = Set(lock.withLock { preparing.keys }).union(RangeStreamSession.shared.liveTaskIds)
        guard let session = UrlSessionDelegate.urlSession else {
            completion(resolving)
            return
        }
        session.getAllTasks { sessionTasks in
            var live = resolving
            for case let task as URLSessionDownloadTask in sessionTasks where task.state == .running || task.state == .suspended {
                guard let piece = getTaskFrom(urlSessionTask: task), rangeChunkMetadata(piece) != nil else { continue }
                live.insert(piece.taskId)
                self.lock.withLock { self.tasks[piece.taskId] = task }
            }
            completion(live)
        }
    }

    func violatesWiFiPolicy(pieceTaskId: String) -> Bool {
        if let stream = RangeStreamSession.shared.transfer(pieceTaskId) {
            return stream.request.allowsCellularAccess == taskRequiresWiFi(task: stream.piece)
        }
        guard let task = lock.withLock({ tasks[pieceTaskId] }), task.state != .completed,
              let piece = getTaskFrom(urlSessionTask: task) else { return false }
        // Cellular access must be off exactly when WiFi is required.
        return (task.originalRequest?.allowsCellularAccess ?? true) == taskRequiresWiFi(task: piece)
    }
}

/// Reports parent changes through the plugin's normal channels.
final class PluginRangeEvents: RangeEvents {
    func status(_ parent: Task, _ status: TaskStatus, exception: TaskException?, responseStatusCode: Int?) {
        if status == .running {
            // Range parents can always resume: completes Dart's canResume
            // completer and offers Pause on the running notification.
            processCanResume(task: parent, taskCanResume: true)
            if parent.allowPause {
                BDPlugin.propertyLock.withLock { _ = BDPlugin.taskIdsThatCanResume.insert(parent.taskId) }
            }
        }
        processStatusUpdate(task: parent, status: status, taskException: exception, responseStatusCode: responseStatusCode)
    }

    func progress(_ parent: Task, done: Int64, total: Int64) {
        updateProgress(task: parent, totalBytesExpected: total, totalBytesDone: done)
    }

    func resumable(_ parent: Task) {
        // Dart keeps this marker as the parent's ResumeData; resuming re-enqueues
        // the parent, which continues from the persisted committed length.
        _ = processResumeData(task: parent, resumeData: Data("range".utf8))
    }

    func notice(_ parent: Task, _ notice: RangeNotice, notificationConfig: String?) {
        guard let json = notificationConfig, let config = notificationConfigFrom(jsonString: json) else { return }
        let type: NotificationType
        switch notice {
        case .running: type = .running
        case .complete: type = .complete
        case .error: type = .error
        case .paused: type = .paused
        case .canceled: type = .canceled
        }
        updateNotification(task: parent, notificationType: type, notificationConfig: config)
    }

    func finished(_ parent: Task) {
        guard let queue = BDPlugin.holdingQueue else { return }
        _Concurrency.Task {
            await queue.stateLock.lock()
            let held = queue.enqueuedTaskIds.contains(parent.taskId)
            await queue.stateLock.unlock()
            if held {
                await queue.taskFinished(parent)
            }
        }
    }

    func destination(for parent: Task) -> URL? {
        getFilePath(for: parent).map { URL(fileURLWithPath: $0) }
    }

    func published(_ file: URL) {
        guard UserDefaults.standard.bool(forKey: BDPlugin.keyConfigExcludeFromCloudBackup) else { return }
        var file = file
        do {
            try file.setCloudBackup(exclude: true)
        } catch {
            os_log("Could not exclude from iCloud backup: %{public}@ - %{public}@", log: log, type: .info, file.path, error.localizedDescription)
        }
    }
}

/// Tracks whether the app is active, since pieces created otherwise are
/// discretionary, and on screen (active, or only interrupted), where the app keeps
/// running and can receive open-ended pieces.
private final class RangeAppState {
    static let shared = RangeAppState()
    private let lock = NSLock()
    private var active = false
    private var onScreen = false
    var isActive: Bool { lock.withLock { active } }
    var isOnScreen: Bool { lock.withLock { onScreen } }

    func install() {
        let center = NotificationCenter.default
        center.addObserver(forName: UIApplication.didBecomeActiveNotification, object: nil, queue: .main) { _ in
            self.lock.withLock {
                self.active = true
                self.onScreen = true
            }
            // Off the main thread: the controller may be busy with file work.
            DispatchQueue.global().async { RangeDownloader.shared.promoteOnForeground() }
        }
        for name in [UIApplication.willResignActiveNotification, UIApplication.didEnterBackgroundNotification] {
            center.addObserver(forName: name, object: nil, queue: .main) { _ in
                self.lock.withLock { self.active = false }
            }
        }
        center.addObserver(forName: UIApplication.didEnterBackgroundNotification, object: nil, queue: .main) { _ in
            self.lock.withLock { self.onScreen = false }
            // Keeps the app running until the open-ended pieces are cut, their bytes
            // appended and the bounded pieces handed to the session.
            let assertion = RangeBackgroundAssertion(name: "range-stream-handover")
            DispatchQueue.global().async {
                RangeDownloader.shared.enterBackground()
                RangeStreamSession.shared.waitForTransfers()
                assertion.end()
            }
        }
        DispatchQueue.main.async {
            let state = UIApplication.shared.applicationState
            self.lock.withLock {
                self.active = state == .active
                self.onScreen = state != .background
            }
        }
    }
}

private var rangeDownloaderInstalled = false

/// Called when the plugin registers; later registrations (other engines) keep
/// the first installation.
func installRangeDownloader() {
    guard !rangeDownloaderInstalled else { return }
    rangeDownloaderInstalled = true
    let downloader = RangeDownloader.shared
    downloader.transport = URLSessionRangeTransport()
    downloader.events = PluginRangeEvents()
    downloader.isAppActive = { RangeAppState.shared.isActive }
    downloader.isOnScreen = { RangeAppState.shared.isOnScreen }
    RangeAppState.shared.install()
    if downloader.hasDownloads {
        // Reconnect the session so persisted downloads continue after a relaunch.
        UrlSessionDelegate.createUrlSession()
    }
}
