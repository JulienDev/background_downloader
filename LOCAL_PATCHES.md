# Range-download compatibility patches

This branch (`iptv/range-recovery-9.5.6`) is `background_downloader` 9.5.6
(upstream commit `f522f7d`) plus the IPTV range-download recovery patch. The
IPTV Flutter apps depend on it by git commit. Upstream files, including
`example/`, are otherwise unchanged; the git history is the provenance.

Patched files:

- iOS, under `ios/background_downloader/Sources/background_downloader/`: new
  `RangeDownloader.swift`, `RangeStreamSession.swift` and `RangeDownloaderPlugin.swift`, with hooks in
  `BDPlugin.swift`, `UrlSessionDelegate.swift`, `HoldingQueue.swift` and
  `WiFi.swift`. `ParallelDownloader.swift` is upstream.
- macOS/Windows: `lib/src/desktop/download_isolate.dart` and
  `lib/src/desktop/desktop_downloader.dart`.
- Android: `android/src/main/kotlin/com/bbflight/background_downloader/DownloadTaskRunner.kt`
  and `TaskRunner.kt` (`openTaskConnection`, which also opens each range piece).
- Android removable volumes (below): `DownloadTaskRunner.kt`, `Helpers.kt`, `BDPlugin.kt` and `TaskRunner.kt`.
- Shared Dart: `lib/src/base_downloader.dart` (progress preservation, retry
  budget, retained failures, cancellation), `lib/src/chunk.dart`,
  `lib/src/native_downloader.dart` and `lib/src/file_downloader.dart`
  (`retainRangeDownloads`).
- Startup and record storage: `lib/src/persistent_storage.dart`,
  `lib/src/localstore/utils/io.dart`, `lib/src/utils.dart`, `lib/src/task.dart`,
  `lib/src/base_downloader.dart` and `lib/src/file_downloader.dart`.

The native/Dart message format and unmarked task behavior remain upstream.

## Startup and record storage

`FileDownloader.ready` completes even when storage cannot be opened: each later
request tries to open it again. A failed migration is retried at the next launch and does not prevent
opening.

On Windows the `Documents` lookup is a synchronous system call that can block
for a long time (redirected or unreachable folder). It runs in its own isolate
and fails after 10 s; a late answer is used by later calls.

A record that cannot be read is logged and skipped; the others stay available. Its
next update replaces it if its content is damaged, not if the file is locked. Records are written to `<file>.tmp`,
flushed and renamed over the previous version, so an interrupted write keeps it.

A resume that fails keeps its ResumeData. A killed task that cannot be enqueued
again becomes `failed` instead of stopping the others.

## Android redirects that change scheme

`HttpURLConnection` never follows a redirect from https to http or back, so a
provider answering such a 302 failed every download with that status.
`TaskRunner.followRedirects` follows 301, 302, 303, 307 and 308 to an http(s)
target, at most five times, for the first download request and every range piece
(download tasks without a POST body, GET or HEAD; upload, data and parallel
parent tasks are unchanged). Each target is opened like the original request
(proxy, timeout, method and headers, Range included). `Authorization` and
`Cookie` are dropped when the host changes or the scheme goes from https to
http, an explicit `Host` when the host changes. A cancel or pause seen during a
redirect requests no target. The app must allow cleartext traffic for an http
target.

## Android downloads to a removable volume

`DownloadTaskRunner.kt`: when the destination is not on the volume of the app's
internal storage (`st_dev` of its closest existing folder), the temporary file is
written in the destination folder, under a hidden name, instead of the internal
cache or support directory: a box with little internal storage can then download
to a USB drive or SD card. Resume data carries that path, so pause, retry, system
restarts and deletion work unchanged. An unplugged drive makes the task fail.
`Config.checkAvailableSpace` measures the volume of the temporary file
(`Helpers.kt`, `insufficientSpace`) and counts only what the other downloads
still write on that volume (`BDPlugin.downloadVolumes`). A response of unknown
length is checked every 16 MiB while it is written: under the reserve, counting
what the other downloads of its volume still write, the task
fails with the same insufficient-space error, without retries, and its temporary
file is deleted. Below API 26, where there is no
`Files.move`, a temporary file next to its destination is renamed instead of
copied, so it needs its space only once. Internal destinations keep the upstream
behaviour.

## Why

The tested Xtream provider redirects each request to a CDN URL with a token
that expires within seconds when unused and within 30 s after a transfer stops;
a reused token returns HTTP 406. Its `Accept-Ranges` header is malformed
(`0-<size>`), HEAD returns no length, and there is no ETag or Last-Modified.
Recovery therefore always restarts from the provider URL, so each attempt gets a
fresh redirect, and requests an exact byte range validated by the response.

Providers also slow down long responses: on 2026-10-22 one served about 330 MB
of a 1.1 GB catch-up programme at 15-30 MB/s on a single connection, then
1.0 MB/s until the end (over 13 minutes), while iOS pieces, each a new request,
took 30-50 s. Every platform therefore downloads in pieces, one request at a
time, since these accounts allow a single connection.

Other providers serve only a share of the *requested* range at full speed (13 to
33 %), then 0.1-1.4 MB/s, so a bounded piece is mostly slow. Measured on
2026-12-30, a 754 MB episode averaged 1.25 MB/s in bounded pieces and 14 MB/s
with requests for the whole rest of the file, closed after 64 MiB or as soon as
the speed collapses. macOS, Windows and Android use the latter, and iOS while the
app is on screen; iOS background pieces stay bounded.

## iOS

The app proves range support with a bounded GET `Range: bytes=0-0`,
`Accept-Encoding: identity`: a valid 206, an exact one-byte body and a positive
Content-Range total. It then enqueues a `ParallelDownloadTask` marked with
metadata `rangeChunks: true`, `rangePieceBytes` (64 MiB) and header
`Known-Content-Length: N`. Only this marked parent bypasses native
HEAD/Accept-Ranges checks.

`RangeDownloader` runs the marked parent natively, with no Dart round trip, one
request at a time of the parent's URL with an exact `Range` and identity
encoding. Bounded pieces, described first, are background URLSession downloads;
open-ended pieces (below) replace them on screen. `nsurlsessiond` reconnects to the redirected URL
by itself after a cut and then gets 406; a new piece always starts again from the
provider URL. A piece is committed only after a 206 with its Content-Range end
and total, identity encoding, a matching Content-Length and the exact planned
file size. A 200 ignoring Range is rejected on its first data. When the session
resumed a piece itself, its last response starts later in the planned range; it
is accepted only if the delivered file has the exact planned size. Committed
pieces are appended to one partial file under Application Support (excluded from
backup); the first piece is moved rather than copied, so disk use peaks at the
file size plus one piece. Appending runs outside the controller's lock, so the
main thread never waits for a copy; a cancellation meanwhile removes the file,
and a pause meanwhile still keeps the verified bytes. The final file is
published by a move only when its size equals the probed total; an existing
destination is replaced and the configured iCloud exclusion applies.

Pieces created while the app is active are 64 MiB. A piece created while the app
is inactive is four times larger (256 MiB), so iOS, which starts such transfers
at its discretion, schedules fewer of them while a lost piece stays bounded.
Each consecutive failure halves the piece, down to 1 MiB, so a provider that
cuts often still lets small pieces through; a committed piece restores the
normal size. Each piece request has a 120 s timeout, so a stalled transfer is
replaced quickly whatever the session-wide timeout. Displayed progress never decreases, so
after a lost piece it pauses until the new attempt passes it again. A failed piece is retried with a bounded range after 2, 4,
8 ... s through `earliestBeginDate`, with no app timer. The parent's `retries`
budget applies per piece and is refilled after each committed piece. Retries keep
the parent `running`, and reporting `running` also tells Dart the parent can
resume.

While the app is not in the background, pieces are open-ended instead
(`RangeStreamSession.swift`): an in-app data task requests `bytes=N-` and the app
closes it after `rangePieceBytes`, or earlier when the speed collapses
(`SpeedCollapseDetector`, the rule described for macOS and Windows). The first
piece stays bounded unless the download is prepared, which keeps the detection of
names the system DNS cannot resolve; it is only 1 MiB, since a throttled provider
sends most of it slowly. A piece that follows a failure is bounded too;
its commit restores streaming. The response must start exactly at N and announce
the whole rest. Bytes go to `<piece id>.stream` next to the partial file, then
through the same append and commit as a bounded piece, whose size may here be any
prefix of the rest. The next request starts only once the previous task has
completed. A lost connection keeps a prefix of at least 1 MiB as a normal piece;
with less, it is a failure. A changed WiFi requirement cuts the piece in the same
way, without a failure. Pause and cancel drop the piece in flight, like a bounded
one. The request goes to the provider: the source URL without `Host` for a
prepared download, else the parent URL and headers. Name failures in the app do not
switch to prepared pieces, and the 45 s stall check below skips these pieces.

On `didEnterBackground` (not `willResignActive`: Control Center or an alert does
not interrupt), open-ended pieces are cut under a background task assertion, their
bytes committed (under 1 MiB they are dropped, without consuming a retry) and
bounded background pieces started. iOS may delay such a piece, created in the
background, more than one started before leaving the app. Back in the app, that
piece is kept while it receives data, and the following one is open-ended.
Leftover `.stream` files are deleted at load.

Prepared pieces cover providers that `nsurlsessiond` cannot reach itself. The
daemon resolves names with the system DNS, which may block the provider or its
CDN, and it cannot send a provider-only `Host`. A parent marked
`rangePrepare: true` resolves the provider redirect in the app before each
piece: an ephemeral URLSession, which follows the app's DNS settings (its
encrypted DNS), requests one byte of the piece from the provider URL recorded as
`rangeSourceUrl` (else the parent URL) and stops at the final response. The
piece then transfers that final URL at once, without the provider `Host`,
because its token may expire within seconds. Retry delays elapse before
resolving, under a background task assertion, for the same reason. A
preparation failure counts as a piece failure, and 404 is not found. Without the
marker, a piece that fails with a name resolution error, or a piece started in
the foreground that receives no response within 45 s (the daemon waits instead
of failing when it cannot resolve a name), switches the download to prepared
pieces for good, without consuming a retry. Prepared pieces depend on the app
running when each piece starts: in the background, iOS may start a prepared
transfer late, after its token expired; the piece then fails and is prepared
again.

When a piece exhausts its budget, returns 404, or publication fails, the
download halts as `failed`/`notFound` but keeps its state and partial file and
posts a resume marker first. Dart keeps that marker as ResumeData, so a user
retry (resume, or tapping download again) continues from the committed bytes.
Pause drops only the piece in flight and posts the same marker. Cancel, in any
state (including a resumed parent still in the holding queue), deletes the state
and partial file. At app start the app calls
`retainRangeDownloads` with every tracked record, and native downloads without a
record are discarded silently, except downloads started by the current process,
which Dart may not have recorded yet.

Progress never decreases: the controller keeps the highest displayed byte count,
sends it as soon as a download continues, and Dart keeps the record's progress
for range parents while they are enqueued or running. Notifications follow the
running, paused, complete, error and canceled states; their Pause and Cancel
actions are routed to the controller, and Pause is offered while running.

The state is persisted at each piece and every 5 s of progress; states saved by
earlier versions decode with defaults for fields added since. Each state carries a generation, so bytes appended for a download that was
canceled and restarted meanwhile are never committed to the new one. If the
partial file is shorter than the committed length, the commit before the latest
piece is used. A `publishing` flag
is saved before the final move: after a termination, a file already at its
destination completes the download, otherwise publication runs again. Unreadable
states and partial files without a state are removed at load, and a restored
download abandons its lost attempt before starting a new one. After any
relaunch, including a background relaunch by the session or a rescheduled
enqueue from Dart, it is reloaded; an interrupted append is truncated to the
committed length and a piece the session no longer owns is restarted. Native
`allTasks` reports active parents instead of their pieces, so Dart's killed-task
rescheduling does not duplicate them. When the app becomes active, a piece
created while inactive that reports no data within 3 s is recreated in the
foreground. A piece receiving data is left alone, unless it is throttled: under
30 % of the peak (of 10 MB/s for a faster peak) that the latest open-ended piece
of this download reached, less than half received and more than 30 s left. It is then
canceled and, once its connection has ended, replaced by an open-ended piece
without consuming a retry. This check runs once per activation; without an
earlier open-ended piece in this process, or after a failed attempt, the piece is
left alone.

Range pieces bypass the holding queue. The parent holds its slot until it
pauses, halts or finishes; the queue's periodic recount counts each active
parent once instead of its pieces, since an open-ended or preparing piece is not in
the background session, and only tasks the queue started release a slot, with
counts never below zero. A WiFi requirement change restarts pieces started under
the old policy, and `reset(group)` cancels that group's range downloads. Events
to Dart and notifications are queued under the controller's lock and delivered
after it is released, because posting to Dart can wait for the main thread,
which may itself need that lock.

`test/native/run_minimal_range_fixtures.sh` compiles the real Task, Auth,
RangeDownloader and RangeStreamSession sources with a fake transport, and a stubbed
URL protocol for open-ended pieces, and runs 259 assertions, including
a probe that fails if an event is delivered under the lock. URLSession behavior
was checked on the iOS 27 simulator against the real provider for bounded pieces,
and on 2026-12-30 against a local redirecting and throttling server for open-ended
ones (cuts, hand-over to the background and return, exact files, one open transfer
at a time); physical-device background timing still needs device runs.

## macOS and Windows

After the same probe, the app keeps a normal `DownloadTask` with pause and five
retries. It requests `Range: bytes=0-` with identity encoding and marks metadata
`rangeResume: true`, `rangeTotal: N`. A 206 activates the existing Dart resume
path even when Accept-Ranges is malformed. Both platforms use `DesktopDownloader`
and this patched Dart engine; Windows drive-letter and UNC destinations continue
through the plugin's existing path handling.

With `rangePieceBytes` (64 MiB from the app, at least 1 MiB), one run of the
task requests the file in pieces, one after another. Each request asks for the
whole rest of the file, `bytes=start-`, and the engine closes it after
`rangePieceBytes`, or earlier when the speed collapses (`SpeedCollapseDetector`):
the bytes of the last second stay under 30 % of the request's peak (of 10 MB/s
for a faster peak) for two seconds, with a peak of at least 1 MB/s. The rule is
evaluated only when bytes arrive and a silence counts for one second at most, so a
stalled network is not a collapse. Such a
cut consumes no retry. Each piece is a new request (`Connection: close`) to the task URL, so the
provider redirect is resolved again, and starts only after the previous body
ended or was closed. Every piece response is validated like the first (exact 206, Content-Range
start, end and total, identity encoding, matching Content-Length) before its
body is read. Bytes are appended to the
same partial file, so a failed piece keeps everything received: a lost
connection, a short body, an HTTP error or a transport error fails the task with that prefix as
ResumeData, and the retry starts a piece at the exact offset. A 404 of a later piece keeps the prefix too. A piece that contradicts the prefix keeps it
only while retries remain. Pause or cancel between pieces leaves the next body
unread. Unlike a resume, a piece is not compared with the first response's ETag,
because each redirect may lead to another CDN node (iOS pieces ignore it too).
Progress and the retry budget cover the whole file. A task without
`rangePieceBytes` (enqueued by an earlier app version) keeps one open-ended
request.

Marked responses require an exact 206/Content-Range start, end and total,
identity encoding, and Content-Length when present. With `rangePieceBytes`, a
response may end before the file (a provider that caps each response), after
1 MiB at least: the next request continues from there. The body cannot exceed the
remaining length, and the final file must contain exactly N bytes before
publication. Every retry asks the provider URL with the retained offset.
ResumeData consumed at admission is restored if a valid partial file survives an
error before body transfer, including HTTP 406 and transport errors. A valid
prefix is kept whatever the remaining retries, after a final failure and after a
404. A response with an invalid range keeps it only while retries remain; a
changed or weak ETag drops it at once, since the prefix belongs to another
version of the file. Cancellation and oversized bodies remove it. Existing ETag checks remain.
Without a validator, ranges and length are verified, not that the provider never
replaced the resource with different bytes of the same length.

Canceled queued marked resumes delete their retained prefix before the final
status clears ResumeData. All targets of a batch are removed from admission
before cleanup awaits. No cold-launch or process-termination guarantee is added.
A Windows app build and native runtime test remain unverified.

## Android

For ordinary file destinations, the same probe enables a normal `DownloadTask`
with the `rangeResume`/`rangeTotal` marker, identity encoding, pause and five
retries. Android URI destinations keep their upstream direct stream; they cannot
retain a temporary file for this recovery path.

The native runner requests the original task URL on every attempt, replacing
only the byte offset in Range. Marked responses require an exact 206,
Content-Range start/end/total, identity encoding and a matching Content-Length
when present. With pieces, a response may end before the file as on desktop. Body writes reject surplus bytes; publication requires the exact
probed total size. Existing strong ETag checks still apply on resume.

With `rangePieceBytes` (64 MiB from the app, at least 1 MiB), the runner
requests pieces one after another within one run of the work. As on desktop, each
asks for the whole rest of the file, `bytes=start-`, and is closed after
`rangePieceBytes` or when the speed collapses (`RangePieceInput`, same rule). Each piece opens a new connection to the task URL, configured like the
first request (`openTaskConnection`: proxy, timeout, method and headers), so the
provider redirect is resolved again; it starts only after the previous
connection was closed. Each piece response is validated
like the first, and a body that ends before the end of the file without a cut
fails. All bytes go to the same partial file: a failure of any piece
(lost connection, short body, HTTP 406, transport error) keeps the validated
prefix through the rules below, a 404 keeps it for a user retry, and the retry
starts a piece at the exact offset. Between pieces, a user pause posts the prefix as
ResumeData, a cancel deletes it, and a system stop keeps it for WorkManager's
next run, as during a transfer. A piece is not compared with the first
response's ETag: each redirect may lead to another CDN node, as on iOS. Progress
and notifications cover the whole file. A task without `rangePieceBytes` keeps
one open-ended request. URI destinations are unchanged (classic path).

A valid partial file survives cuts, short bodies and errors before body
transfer, including HTTP 406, whatever the remaining retries, and also a final
failure or a 404, for a user retry. A response with an invalid range keeps it
only while retries remain; a changed or weak ETag drops it at once (upstream). The runner republishes the same offset and
input ETag after a rejected response without altering the file. Cancellation and
invalid oversized bodies delete owned partial files. A pause before any byte
stays a pause with an empty resume point (resuming starts at byte 0) instead of
a failure that would be retried automatically; cancellation during retry
backoff or after a final failure deletes the retained file in Dart, since no
native runner owns it then.

When WorkManager stops a marked download because its network constraint is no
longer met (for example WiFi lost), upstream reported it canceled, deleted the
partial file and then ran the same work again from byte 0. The runner now keeps
the validated prefix, records its path in preferences, posts it as ResumeData
and reports `enqueued`. When WorkManager runs the work again, that prefix takes
precedence over the work's input resume point (which may be older) and the
download continues from it. A user cancel still deletes it. Foreground services
and the native/Dart message format are unchanged.

No additional guarantee is made for process termination, cache eviction or a cold
launch. The connected suite in `test/native/` runs the real Android plugin on an
emulator, pieces included; physical-device timing remains unverified.

## Retry budget, retained failures and cancellation (shared Dart)

For marked `rangeResume` tasks, `BaseDownloader` remembers the retained offset
from each ResumeData. When a failure arrives after the offset advanced since the
previous failure, the full `retries` budget is restored before the upstream
retry logic runs, so long downloads survive any number of separate cuts. A final
`failed` or `notFound` of a range task (`rangeResume` or `rangeChunks`) keeps its
ResumeData, so `taskCanResume` is true and a resume continues from the kept
bytes; ResumeData whose prefix file the platform deleted is forgotten.
`rescheduleKilledTasks` resumes a range task that has ResumeData instead of
enqueuing it from byte 0. Cancelling such a failed Android/desktop task deletes its kept file in
Dart after the platform cancellation; paused or failed iOS range parents are
always cancelled by the platform, which owns their bytes. Unmarked tasks keep
the upstream behavior. `common/test/download/range_retry_budget_test.dart` in
the Flutter repository covers these rules; `desktop_range_resume_test.dart` and
`desktop_range_pieces_test.dart` there run the desktop engine itself.
