package com.bbflight.background_downloader

import android.content.Context
import android.net.Uri
import android.os.Build
import android.os.storage.StorageManager
import android.util.Log
import androidx.core.net.toFile
import androidx.documentfile.provider.DocumentFile
import androidx.preference.PreferenceManager
import com.bbflight.background_downloader.UriUtils.unpack
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.io.BufferedInputStream
import java.io.File
import java.io.FileOutputStream
import java.io.FilterOutputStream
import java.io.IOException
import java.io.RandomAccessFile
import java.net.HttpURLConnection
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import android.system.Os
import android.system.ErrnoException
import kotlin.math.absoluteValue
import kotlin.random.Random

/** Prefix of the preference holding a range prefix kept across a system stop. */
private const val keyStoppedRangePrefix = "com.bbflight.background_downloader.rangeStoppedPrefix."

/** Smallest range piece, whatever the app requests (as on iOS). */
private const val minimumRangePieceBytes = 1L shl 20

/** Bytes written between two checks of the room left. */
private const val spaceCheckInterval = 16 shl 20

class DownloadTaskRunner(context: TaskJobContext) : TaskRunner(context) {

    private var eTagHeader: String? = null
    private var serverAcceptsRanges = false // if true, send resume data on fail
    private var tempFilePath = ""
    private var requiredStartByte = 0L // required start byte within the task range
    private var taskRangeStartByte = 0L // Start of the Task's download range
    private var eTag: String? = null
    private var rangeBodyStarted = false
    private var invalidRangeBody = false
    // The server answered with a range or identity contradicting the prefix.
    private var rejectedRangeResponse = false
    private var publishedRangeFile: File? = null
    private var interruptedBeforeResponse = false // canceled or paused during a redirect

    // Only app-probed, full-file ranges opt into this local recovery path.
    private val rangeTotal: Long? by lazy {
        val metadata = try {
            Json.parseToJsonElement(task.metaData) as? JsonObject
        } catch (_: Exception) {
            null
        }
        if (metadata?.get("rangeResume") != JsonPrimitive(true)) null
        else {
            val total = (metadata["rangeTotal"] as? JsonPrimitive)?.content?.toLongOrNull()
            if (total == null || total <= 0) throw IOException("Invalid rangeTotal: ${task.metaData}")
            total
        }
    }

    // Last byte of the current range response.
    private var rangeResponseEnd = -1L

    // Most bytes read from one request (`rangePieceBytes`), null for a single
    // request. Every request asks for the whole rest of the file, because some
    // providers serve only a share of the requested range at full speed; it is
    // cut after this many bytes, or once its speed collapses ([RangePieceInput]),
    // and the next one, to the task URL again, continues from there.
    private val rangePieceBytes: Long? by lazy {
        if (rangeTotal == null) null
        else {
            val metadata = Json.parseToJsonElement(task.metaData) as JsonObject
            (metadata["rangePieceBytes"] as? JsonPrimitive)?.content?.toLongOrNull()
                ?.coerceAtLeast(minimumRangePieceBytes)
        }
    }

    /**
     * Make the request to the [connection] and process the [Task]
     *
     * Returns the [TaskStatus]
     * */
    override suspend fun connectAndProcess(connection: HttpURLConnection): TaskStatus {
        val total = rangeTotal
        if (total != null) {
            val start = if (isResume) requiredStartByte else 0
            connection.setRequestProperty("Range", "bytes=$start-")
            connection.setRequestProperty("Accept-Encoding", "identity")
            Log.i(TAG, "Range request ${task.taskId}: ${task.url}, headers=${connection.requestProperties}")
        } else if (isResume) {
            val taskRangeHeader = task.headers["Range"] ?: ""
            val taskRange = parseRange(taskRangeHeader)
            taskRangeStartByte = taskRange.first
            val resumeRange = Pair(taskRangeStartByte + requiredStartByte, taskRange.second)
            val newRangeString = "bytes=${resumeRange.first}-${resumeRange.second ?: ""}"
            connection.setRequestProperty("Range", newRangeString)
        }
        try {
            var result = super.connectAndProcess(connection)
            if (rangeTotal != null && result == TaskStatus.canceled && context.isTaskStopped &&
                !BDPlugin.canceledTaskIds.contains(task.taskId)) {
                // Stopped by the system (lost WiFi or network constraint), not by
                // the user: WorkManager runs this work again later.
                result = keepPrefixForSystemRestart()
            }
            if (result == TaskStatus.paused &&
                ((rangeTotal != null && !rangeBodyStarted) || interruptedBeforeResponse)) {
                BDPlugin.pausedTaskIds.remove(task.taskId)
                if (isResume && File(tempFilePath).length() == requiredStartByte) {
                    processResumeData(ResumeData(task, tempFilePath, requiredStartByte, eTag), prefs)
                } else {
                    // Paused before any byte: stay paused with an empty resume
                    // point (a failure here would be retried automatically).
                    // Resuming finds no prefix and starts at byte 0.
                    Log.i(TAG, "Paused task ${task.taskId} before any data; resume starts at 0")
                    processResumeData(ResumeData(task, "", 0, null), prefs)
                }
            }
            if (result == TaskStatus.canceled ||
                (rangeTotal != null && BDPlugin.canceledTaskIds.contains(task.taskId))) {
                deleteTempFile()
                deletePublishedRangeFile()
                if (rangeTotal != null && BDPlugin.canceledTaskIds.contains(task.taskId)) result = TaskStatus.canceled
            } else if (result == TaskStatus.failed || (rangeTotal != null && result == TaskStatus.notFound)) {
                // A marked prefix survives a final failure or 404 for a user retry.
                prepResumeAfterFailure()
            }
            return result
        } finally {
            // Rejected headers must not leave an unread video response active.
            if (rangeTotal != null) {
                connection.disconnect()
                // Local patch: the connection of a redirect target.
                activeConnection?.disconnect()
                if (BDPlugin.canceledTaskIds.contains(task.taskId)) {
                    deleteTempFile()
                    deletePublishedRangeFile()
                }
            }
        }
    }

    /** Process the response to the GET or POST request on this [connection]
     *
     * Returns the [TaskStatus]
     */
    override suspend fun process(
        connection: HttpURLConnection,
    ): TaskStatus {
        // Check if the file should be skipped
        val skipThreshold = prefs.getInt(BDPlugin.keyConfigSkipExistingFiles, -1)
        if (rangeTotal == null && skipThreshold != -1) {
            val filePath = task.filePath(context.appContext)
            val file = File(filePath)
            if (file.exists()) {
                val fileSize = file.length()
                if (fileSize > skipThreshold * 1024L * 1024L) {
                    responseStatusCode = 304
                    return TaskStatus.complete
                }
            }
        }

        // Local patch: from here on, the response after any redirect.
        @Suppress("NAME_SHADOWING")
        val connection = try {
            followRedirects(connection)
        } catch (e: RedirectInterruptedException) {
            interruptedBeforeResponse = true
            throw e
        }
        responseStatusCode = connection.responseCode
        val total = rangeTotal
        if (total != null) {
            Log.i(TAG, "Range response ${task.taskId}: ${connection.url}, status=$responseStatusCode, headers=${connection.headerFields}")
            if (UriUtils.containsUri(task.directory) || UriUtils.containsUri(task.filename)) {
                throw IOException("Range recovery requires a file destination: ${task.directory}/${task.filename}")
            }
            if (connection.responseCode in 200..206) {
                val start = if (isResume) requiredStartByte else 0L
                validateRangeResponse(connection, start, total)
            }
        }
        if (connection.responseCode in 200..206) {
            // determine if we are using Uri or not.  Uri means pause/resume not allowed
            val directoryUri = UriUtils.uriFromStringValue(task.directory)
            val usesUri = directoryUri != null
            eTagHeader = if (total == null) connection.headerFields["ETag"]?.first()
                else rangeHeader(connection, "ETag")
            val acceptRangesHeader = connection.headerFields["Accept-Ranges"]
            serverAcceptsRanges =
                acceptRangesHeader?.first() == "bytes" || connection.responseCode == 206
            if (task.allowPause && !usesUri) {
                taskCanResume = serverAcceptsRanges
                processCanResume(
                    task,
                    taskCanResume
                )
            }
            isResume = isResume && connection.responseCode == 206  // confirm resume response
            if (isResume && !prepareResume(connection)) {
                deleteTempFile()
                return TaskStatus.failed
            }
            if (isResume && (eTagHeader != eTag || eTag?.startsWith("W/") == true)) {
                deleteTempFile()
                Log.i(TAG, "Cannot resume: ETag is not identical, or is weak")
                taskException = TaskException(
                    ExceptionType.resume,
                    description = "Cannot resume: ETag is not identical, or is weak"
                )
                return TaskStatus.failed
            }
            // Determine destination - either [destFilePath] or [destUri]
            // If no filename is set, get from headers or url, and update the task
            var destFilePath = task.filePath(context.appContext)
            var (uriFilename, destUri) = unpack(task.filename)
            if (!task.hasFilename()) {
                // If no filename is set, get from headers or url, and update the task
                if (usesUri) {
                    uriFilename = suggestFilename(connection.headerFields, task.url)
                    if (uriFilename.isEmpty()) {
                        uriFilename = "${Random.nextInt().absoluteValue}"
                    }
                    task = task.copyWith(
                        filename = if (destUri == null) uriFilename else UriUtils.pack(
                            uriFilename,
                            destUri
                        )
                    )
                } else {
                    destFilePath = destFilePath(connection)
                }
            }
            extractResponseHeaders(connection.headerFields)
            extractContentType(connection.headerFields)
            val contentLength = if (total == null) getContentLength(connection.headerFields, task)
                else total - startByte
            // determine tempFile, or set to null if Uri is used
            val tempFile = if (!usesUri) {
                val applicationSupportPath =
                    baseDirPath(context.appContext, BaseDirectory.applicationSupport)
                val cachePath = baseDirPath(context.appContext, BaseDirectory.temporary)
                if (applicationSupportPath == null || cachePath == null) {
                    throw IllegalStateException("External storage is requested but not available")
                }
                // Local patch: a file bound for a USB drive or SD card is written
                // there, not in the small internal storage it would fill.
                val destDir = File(destFilePath).parentFile
                val otherVolumeDir = destDir?.takeIf { isOnOtherVolume(it) }
                val tempDir = otherVolumeDir ?:
                    when (PreferenceManager.getDefaultSharedPreferences(context.appContext)
                        .getInt(BDPlugin.keyConfigUseCacheDir, -2)) {
                        0 -> File(cachePath) // 'always'
                        -1 -> File(applicationSupportPath) // 'never'
                        else -> {
                            // 'whenAble' -> determine based on cache quota
                            val storageManager =
                                context.appContext.getSystemService(Context.STORAGE_SERVICE) as StorageManager
                            val cacheQuota = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                                storageManager.getCacheQuotaBytes(
                                    storageManager.getUuidForPath(
                                        File(cachePath)
                                    )
                                )
                            } else {
                                50L shl (20)  // for older OS versions, assume 50MB
                            }
                            if (contentLength < cacheQuota / 2) File(cachePath) else File(
                                applicationSupportPath
                            )
                        }
                    }
                if (!tempDir.exists()) {
                    tempDir.mkdirs()
                }
                val tempPrefix = if (otherVolumeDir != null) "." else ""
                tempFilePath =
                    tempFilePath.ifEmpty { "${tempDir.absolutePath}/${tempPrefix}com.bbflight.background_downloader${Random.nextInt()}" }

                // confirm enough storage space for download
                // Local patch: measured on the volume that receives the file.
                if (insufficientSpace(context.appContext, contentLength, File(tempFilePath).parentFile)) {
                    Log.i(
                        TAG,
                        "Insufficient space to store the file to be downloaded for taskId ${task.taskId}"
                    )
                    taskException = TaskException(
                        ExceptionType.fileSystem,
                        description = "Insufficient space to store the file to be downloaded"
                    )
                    return TaskStatus.failed
                }
                File(tempFilePath)
            } else {
                null
            }
            val outputStream: java.io.OutputStream = if (tempFile != null) {
                FileOutputStream(tempFile, isResume)
            } else {
                // no tempFile, because we have a Uri
                uriFilename = uriFilename ?: "unknown"
                if (directoryUri!!.scheme == "file") {
                    // fileUri is converted to a File, then to a FileOutputStream
                    if (destUri == null) {
                        // need to create file at directory
                        val dirObject = directoryUri.toFile()
                        val destFile = File(dirObject, uriFilename)
                        destUri = Uri.fromFile(destFile)
                        // Store destination Uri in task
                        task = task.copyWith(filename = UriUtils.pack(uriFilename, destUri))
                        FileOutputStream(destFile) // return outputStream
                    } else {
                        // use destination Uri that was set in previous attempt
                        FileOutputStream(destUri.toFile())
                    }
                } else {
                    // other URL scheme will be attempted to resolve using content resolver
                    val resolver = context.appContext.contentResolver
                    // create destination Uri if not already exists
                    val documentFile = DocumentFile.fromTreeUri(context.appContext, directoryUri)
                    destUri = destUri ?: documentFile?.createFile(task.mimeType, uriFilename)?.uri
                    if (destUri == null) {
                        val message =
                            "Failed to create document within directory with URI: $directoryUri"
                        Log.e(TAG, message)
                        taskException = TaskException(
                            ExceptionType.fileSystem,
                            description = message
                        )
                        return TaskStatus.failed
                    }
                    val newFilename = getFilenameFromUri(destUri)
                    if (newFilename.isNotEmpty()) {
                        uriFilename = newFilename
                    }
                    task = task.copyWith(filename = UriUtils.pack(uriFilename, destUri))
                    val os = resolver.openOutputStream(destUri)
                    if (os == null) {
                        val message = "Failed to open output stream for URI: $destUri"
                        Log.e(TAG, message)
                        taskException = TaskException(
                            ExceptionType.fileSystem,
                            description = message
                        )
                        return TaskStatus.failed
                    } else os
                }
            }
            BDPlugin.downloadVolumes[task.taskId] = volumeOf(tempFile?.parentFile)
            BDPlugin.remainingBytesToDownload[task.taskId] = contentLength
            determineRunInForeground(task, contentLength) // sets 'runInForeground'
            context.updateEstimatedNetworkBytes(contentLength, 0L)
            // transfer the bytes from the server to the output stream
            var transferBytesResult = TaskStatus.failed
            if (total == null) {
                // Local patch: nothing announced how much comes, so the room
                // left is checked while it is written.
                val directory = tempFile?.parentFile
                var spaceExhausted = false
                val output = if (contentLength > 0 || directory == null) outputStream else
                    object : FilterOutputStream(outputStream) {
                        private var unchecked = spaceCheckInterval

                        override fun write(buffer: ByteArray, offset: Int, length: Int) {
                            unchecked += length
                            if (unchecked >= spaceCheckInterval) {
                                unchecked = 0
                                if (belowReservedSpace(context.appContext, directory, task.taskId)) {
                                    spaceExhausted = true
                                    throw IOException("Insufficient space")
                                }
                            }
                            out.write(buffer, offset, length)
                        }
                    }
                // Closed even when canceled: an open file keeps its space.
                output.use {
                    BufferedInputStream(connection.inputStream).use { inputStream ->
                        transferBytesResult = transferBytes(inputStream, it, contentLength, task)
                    }
                    it.flush()
                }
                if (spaceExhausted) {
                    Log.i(
                        TAG,
                        "Insufficient space to store the file to be downloaded for taskId ${task.taskId}"
                    )
                    deleteTempFile()
                    // A retry would download it all again, to the same end.
                    task = task.copyWith(retriesRemaining = 0)
                    taskException = TaskException(
                        ExceptionType.fileSystem,
                        description = "Insufficient space to store the file to be downloaded"
                    )
                    return TaskStatus.failed
                }
            } else {
                rangeBodyStarted = true
                // Reject excess bytes before writing them into a reusable prefix.
                val checkedOutput = object : FilterOutputStream(outputStream) {
                    override fun write(buffer: ByteArray, offset: Int, length: Int) {
                        if (length.toLong() > rangeResponseEnd + 1 - startByte - bytesTotal) {
                            invalidRangeBody = true
                            throw IOException("Range body exceeds byte $rangeResponseEnd for ${task.url}")
                        }
                        out.write(buffer, offset, length)
                    }
                }
                var pieceConnection = connection
                try {
                    checkedOutput.use { output ->
                        while (true) {
                            // The last bytes of a response are read to the end of the body.
                            val piece = rangePieceBytes?.let {
                                val remaining = rangeResponseEnd + 1 - startByte - bytesTotal
                                RangePieceInput(pieceConnection.inputStream, if (remaining > it) it else Long.MAX_VALUE)
                            }
                            BufferedInputStream(piece ?: pieceConnection.inputStream).use { input ->
                                transferBytesResult = transferBytes(input, output, contentLength, task)
                                // Before closing the body, which would read more of it.
                                if (piece?.cut != null) pieceConnection.disconnect()
                            }
                            val received = startByte + bytesTotal
                            if (piece?.cut != null) {
                                Log.i(TAG, "Range piece cut ${task.taskId}: ${pieceConnection.url}, reason=${piece.cut}, received=$received of $total, rate=${piece.detector.rate} B/s, peak=${piece.detector.peak} B/s")
                            }
                            if (transferBytesResult != TaskStatus.complete || rangePieceBytes == null ||
                                received == total) {
                                break
                            }
                            if (piece?.cut == null && received != rangeResponseEnd + 1) {
                                throw IOException("Range body ended at byte $received of $total for ${task.url}")
                            }
                            // Between pieces no transfer watches for these signals.
                            if (BDPlugin.canceledTaskIds.contains(task.taskId)) {
                                transferBytesResult = TaskStatus.canceled
                                break
                            }
                            if (context.isTaskStopped) {
                                // Reported like a stop during a transfer: canceled, then kept for
                                // WorkManager's next run in connectAndProcess.
                                throw IOException("Range task ${task.taskId} stopped between pieces at byte $received")
                            }
                            if (BDPlugin.pausedTaskIds.contains(task.taskId)) {
                                transferBytesResult = TaskStatus.paused
                                break
                            }
                            // One connection at a time.
                            pieceConnection.disconnect()
                            pieceConnection = try {
                                requestRangePiece(received, total)
                                    ?: return if (responseStatusCode == 404) TaskStatus.notFound else TaskStatus.failed
                            } catch (e: RedirectInterruptedException) {
                                // A stop is handled like one between pieces.
                                if (context.isTaskStopped) throw e
                                transferBytesResult = e.status
                                break
                            }
                        }
                        output.flush()
                    }
                } finally {
                    if (pieceConnection !== connection) pieceConnection.disconnect()
                }
            }
            // act on the result of the bytes transfer
            when (transferBytesResult) {
                TaskStatus.complete -> {
                    if (total != null && tempFile?.length() != total) {
                        throw IOException("Incomplete range file: ${tempFile?.length()} of $total bytes for ${task.url}")
                    }
                    if (total != null && BDPlugin.canceledTaskIds.contains(task.taskId)) {
                        deleteTempFile()
                        return TaskStatus.canceled
                    }
                    if (tempFile == null) {
                        Log.i(
                            TAG, "Successfully downloaded taskId ${task.taskId} to URI $destUri"
                        )
                    } else {
                        // move file from its temp location to the destination
                        val destFile = File(destFilePath)
                        val dir = destFile.parentFile!!
                        if (!dir.exists()) {
                            dir.mkdirs()
                        }
                        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                            withContext(Dispatchers.IO) {
                                Files.move(
                                    tempFile.toPath(),
                                    destFile.toPath(),
                                    StandardCopyOption.REPLACE_EXISTING
                                )
                                if (total != null) publishedRangeFile = destFile
                            }
                            setFileOwnership(destFile)
                        } else {
                            // Local patch: a temporary file next to its
                            // destination is renamed, not copied, so that it
                            // needs its space only once.
                            if (tempFile.parentFile != dir || !tempFile.renameTo(destFile)) {
                                tempFile.copyTo(destFile, overwrite = true)
                                deleteTempFile()
                            }
                            if (total != null) publishedRangeFile = destFile
                            setFileOwnership(destFile)
                        }
                        Log.i(
                            TAG, "Successfully downloaded taskId ${task.taskId} to $destFilePath"
                        )
                    }
                    return TaskStatus.complete
                }

                TaskStatus.canceled -> {
                    cleanup(usesUri, destUri)
                    Log.i(TAG, "Canceled taskId ${task.taskId}")
                    return TaskStatus.canceled
                }

                TaskStatus.paused -> {
                    BDPlugin.pausedTaskIds.remove(task.taskId)
                    if (taskCanResume) {
                        Log.i(TAG, "Task ${task.taskId} paused")
                        processResumeData(
                            ResumeData(
                                task, tempFilePath, bytesTotal + startByte, eTagHeader
                            ), prefs
                        )
                        return TaskStatus.paused
                    }
                    if (BDPlugin.tasksToReEnqueue.contains(task) && serverAcceptsRanges) {
                        // pause was triggered by re-enqueue request due to WiFi requirement change
                        // so we only store local resumeData without posting it
                        Log.i(TAG, "Task ${task.taskId} paused in order to re-enqueue")
                        BDPlugin.localResumeData[task.taskId] = ResumeData(
                            task, tempFilePath, bytesTotal + startByte, eTagHeader
                        )
                        return TaskStatus.paused
                    }
                    Log.i(TAG, "Task ${task.taskId} cannot resume, therefore pause failed")
                    taskException = TaskException(
                        ExceptionType.resume,
                        description = "Task was paused but cannot resume"
                    )
                    cleanup(usesUri, destUri)
                    return TaskStatus.failed
                }

                TaskStatus.enqueued -> {
                    // Special status, in this context means that the task timed out
                    // so if allowed, pause it and schedule the resume task immediately
                    if (!task.allowPause) {
                        Log.i(TAG, "Task ${task.taskId} timed out")
                        taskException =
                            TaskException(
                                ExceptionType.connection,
                                description = "Task timed out"
                            )
                        return TaskStatus.failed
                    }
                    if (taskCanResume) {
                        Log.i(
                            TAG,
                            "Task ${task.taskId} paused due to timeout, will resume in 1 second"
                        )
                        val start = bytesTotal + startByte
                        BDPlugin.doEnqueue(
                            context.appContext,
                            task,
                            notificationConfigJsonString,
                            ResumeData(task, tempFilePath, start, eTagHeader),
                            1000
                        )
                        return TaskStatus.paused
                    }
                    Log.i(TAG, "Task ${task.taskId} timed out and cannot pause/resume")
                    taskException =
                        TaskException(ExceptionType.connection, description = "Task timed out")
                    cleanup(usesUri, destUri)
                    return TaskStatus.failed
                }

                TaskStatus.failed -> {
                    if (total == null) prepResumeAfterFailure()
                    return TaskStatus.failed
                }

                else -> {
                    Log.e(TAG, "Unknown transferBytesResult $transferBytesResult")
                    cleanup(usesUri, destUri)
                    return TaskStatus.failed
                }
            }
        } else {
            // HTTP response code not OK
            Log.i(
                TAG,
                "Response code ${connection.responseCode} for taskId ${task.taskId}"
            )
            val errorContent = responseErrorContent(connection)
            taskException = TaskException(
                ExceptionType.httpResponse, httpResponseCode = connection.responseCode,
                description = if (errorContent?.isNotEmpty() == true) errorContent else connection.responseMessage
            )
            return if (connection.responseCode == 404) {
                responseBody = errorContent
                TaskStatus.notFound
            } else {
                TaskStatus.failed
            }
        }
    }

    /**
     * Local patch: true when [directory], or its closest existing parent, is
     * not on the volume of the app's internal storage. An unplugged drive
     * counts too: the download then fails instead of filling internal storage.
     */
    private fun isOnOtherVolume(directory: File): Boolean {
        val volume = volumeOf(directory) ?: return false
        return volume != volumeOf(context.appContext.filesDir)
    }

    /**
     * Return destination filePath where the filename is set based on response headers, and
     * update the [task] accordingly
     */
    private fun destFilePath(connection: HttpURLConnection): String {
        val destFilePath = task.filePath(context.appContext)
        task = task.withSuggestedFilenameFromResponseHeaders(
            context.appContext,
            connection.headerFields,
            unique = true
        )
        val dirName = File(destFilePath).parent ?: ""
        return if (dirName.isEmpty()) task.filename else "$dirName/${task.filename}"
    }


    /**
     * Return true if this is a resume, and resume is possible,
     * given [tempFilePath] and [requiredStartByte]
     * */
    override fun determineIfResume(): Boolean {
        // A prefix kept at a system stop is newer than this work's input, which
        // may hold the resume point of an earlier attempt.
        if (resumeAfterSystemStop()) {
            return true
        }
        // set tempFilePath from resume data, or "" if a new tempFile is needed
        requiredStartByte = context.getInputLong(keyStartByte, 0)
        if (requiredStartByte == 0L) {
            return false
        }
        eTag = context.getInputString(keyETag)
        tempFilePath = if (requiredStartByte > 0) context.getInputString(keyResumeDataData) ?: ""
        else ""
        val tempFile = File(tempFilePath)
        val total = rangeTotal
        if (total != null) {
            if (requiredStartByte in 1 until total && tempFile.isFile && tempFile.length() == requiredStartByte) {
                return true
            }
            Log.i(TAG, "Cannot resume range file $tempFilePath: length=${tempFile.length()}, offset=$requiredStartByte, total=$total")
            deleteTempFile()
            tempFilePath = ""
            requiredStartByte = 0
            return false
        }
        if (tempFile.exists()) {
            val tempFileLength = tempFile.length()
            if (tempFileLength == requiredStartByte) {
                return true
            } else {
                // attempt to truncate the file to the expected size
                Log.d(
                    TAG,
                    "File length = ${tempFile.length()} vs requiredStartByte = $requiredStartByte"
                )
                if (tempFileLength > requiredStartByte && Build.VERSION.SDK_INT >= 26) {
                    try {
                        val fileChannel =
                            FileChannel.open(tempFile.toPath(), StandardOpenOption.WRITE)
                        fileChannel.truncate(requiredStartByte)
                        fileChannel.close()
                        Log.d(TAG, "Truncated temp file to desired length")
                        return true
                    } catch (e: IOException) {
                        e.printStackTrace()
                    }
                }
                Log.i(TAG, "Partially downloaded file is corrupted, resume not possible")
            }
        } else {
            Log.i(TAG, "Partially downloaded file not available, resume not possible")
        }
        return false
    }

    /** Prepare for resume if possible
     *
     * Returns true if task can continue, false if task failed.
     * Extracts and parses Range headers, and truncates temp file
     */
    private fun prepareResume(connection: HttpURLConnection): Boolean {
        if (tempFilePath.isEmpty()) {
            return false
        }
        if (rangeTotal != null) {
            // The exact response was already checked before opening the file.
            if (File(tempFilePath).length() != requiredStartByte) return false
            startByte = requiredStartByte
            return true
        }
        val contentRanges = connection.headerFields["Content-Range"]
        if (contentRanges == null || contentRanges.size > 1) {
            Log.i(
                TAG, "Could not " +
                        "process partial response Content-Range"
            )
            return false
        }
        val range = contentRanges.first()
        val contentRangeRegEx = Regex("(\\d+)-(\\d+)/(\\d+)")
        val matchResult = contentRangeRegEx.find(range)
        if (matchResult == null) {
            Log.i(TAG, "Could not process partial response Content-Range $range")
            taskException = TaskException(
                ExceptionType.resume,
                description = "Could not process partial response Content-Range $range"
            )
            return false
        }
        val start = matchResult.groups[1]?.value?.toLong()!!
        val tempFile = File(tempFilePath)
        val tempFileLength = tempFile.length()
        startByte = start - taskRangeStartByte // relative to start of range
        if (startByte > tempFileLength) {
            Log.i(TAG, "Offered range not feasible: $range with startByte $startByte")
            taskException = TaskException(
                ExceptionType.resume,
                description = "Offered range not feasible: $range with startByte $startByte"
            )
            return false
        }
        // resume possible, set start conditions
        try {
            RandomAccessFile(tempFilePath, "rw").use { it.setLength(startByte) }
        } catch (_: IOException) {
            Log.i(TAG, "Could not truncate temp file")
            taskException =
                TaskException(
                    ExceptionType.resume,
                    description = "Could not truncate temp file"
                )
            return false
        }
        return true
    }

    /**
     * Keeps a validated prefix when the system stops the work: WorkManager runs
     * the same work again with its original input, which [resumeAfterSystemStop]
     * completes with the prefix recorded here. Reports [TaskStatus.enqueued]
     * rather than canceled, since the download continues by itself.
     */
    private suspend fun keepPrefixForSystemRestart(): TaskStatus {
        val total = rangeTotal ?: return TaskStatus.canceled
        val file = File(tempFilePath)
        val length = file.length()
        val validPrefix = if (rangeBodyStarted) !invalidRangeBody && length == startByte + bytesTotal
            else isResume && length == requiredStartByte
        if (tempFilePath.isNotEmpty() && file.isFile && length in 1 until total && validPrefix) {
            prefs.edit().putString(keyStoppedRangePrefix + task.taskId, tempFilePath).apply()
            val retainedETag = if (rangeBodyStarted) eTagHeader else eTag
            processResumeData(ResumeData(task, tempFilePath, length, retainedETag), prefs)
            Log.i(TAG, "Range task ${task.taskId} stopped by the system; keeping $tempFilePath at $length of $total")
        } else {
            Log.i(TAG, "Range task ${task.taskId} stopped by the system without a valid prefix (length=$length)")
            deleteTempFile()
        }
        return TaskStatus.enqueued
    }

    /** Continues from the prefix kept by [keepPrefixForSystemRestart], if any. */
    private fun resumeAfterSystemStop(): Boolean {
        val total = rangeTotal ?: return false
        val key = keyStoppedRangePrefix + task.taskId
        val path = prefs.getString(key, null) ?: return false
        prefs.edit().remove(key).apply()
        val file = File(path)
        if (file.isFile && file.length() in 1 until total) {
            tempFilePath = path
            requiredStartByte = file.length()
            eTag = null
            Log.i(TAG, "Resuming range task ${task.taskId} after a system stop from $path at $requiredStartByte")
            return true
        }
        Log.i(TAG, "Cannot resume range task ${task.taskId} after a system stop: $path length=${file.length()}")
        file.delete()
        return false
    }

    /**
     * Attempt to allow resume after failure by sending resume data
     * back to Dart
     *
     * If this is not possible, the temp file will be deleted
     */
    private suspend fun prepResumeAfterFailure() {
        val total = rangeTotal
        if (total != null) {
            val file = File(tempFilePath)
            val length = file.length()
            val validPrefix = if (rangeBodyStarted) !invalidRangeBody && length == startByte + bytesTotal
                else isResume && length == requiredStartByte
            // Kept whatever the remaining retries after cuts and HTTP errors: Dart
            // refills the budget after progress and keeps the ResumeData after a
            // final failure. A final response contradicting the prefix drops it.
            val contradicted = rejectedRangeResponse && task.retriesRemaining <= 0
            if (!contradicted && file.isFile && length in 1 until total && validPrefix) {
                val retainedETag = if (rangeBodyStarted) eTagHeader else eTag
                Log.i(TAG, "Retaining range file ${task.taskId}: $tempFilePath, offset=$length, total=$total, ETag=$retainedETag")
                processResumeData(ResumeData(task, tempFilePath, length, retainedETag), prefs)
            } else {
                deleteTempFile()
            }
        } else if (serverAcceptsRanges && bytesTotal + startByte > 1 shl 20) {
            // if failure can be resumed, post resume data
            processResumeData(
                ResumeData(
                    task, tempFilePath, bytesTotal + startByte, eTagHeader
                ), prefs
            )
        } else {
            // if it cannot be resumed, delete the temp file
            deleteTempFile()
        }
    }

    /**
     * Requests the file from [start] from the task URL on a new connection,
     * configured like the first request, so a provider redirect is resolved
     * again for each piece (including one changing scheme, [followRedirects]).
     * Returns the connection once its response is validated, or null after an HTTP error, with [responseStatusCode] and
     * [taskException] set.
     *
     * Unlike a resume, a piece is not compared with the first response's ETag:
     * each redirect may lead to another CDN node, as with iOS pieces.
     */
    private suspend fun requestRangePiece(start: Long, total: Long): HttpURLConnection? {
        var connection = openTaskConnection()
        activeConnection = connection
        connection.setRequestProperty("Range", "bytes=$start-")
        connection.setRequestProperty("Accept-Encoding", "identity")
        Log.i(TAG, "Range piece request ${task.taskId}: ${task.url}, headers=${connection.requestProperties}")
        connection = followRedirects(connection)
        responseStatusCode = connection.responseCode
        Log.i(TAG, "Range piece response ${task.taskId}: ${connection.url}, status=$responseStatusCode, headers=${connection.headerFields}")
        if (connection.responseCode !in 200..206) {
            val errorContent = responseErrorContent(connection)
            taskException = TaskException(
                ExceptionType.httpResponse, httpResponseCode = connection.responseCode,
                description = if (errorContent?.isNotEmpty() == true) errorContent else connection.responseMessage
            )
            if (connection.responseCode == 404) responseBody = errorContent
            connection.disconnect()
            return null
        }
        try {
            validateRangeResponse(connection, start, total)
        } catch (e: IOException) {
            connection.disconnect()
            throw e
        }
        return connection
    }

    /**
     * Sets [rangeResponseEnd]. The response must reach the end of the file; between
     * pieces a provider may stop earlier, after 1 MiB at least, and the next piece
     * continues from there. A rejected response must never alter an already
     * validated prefix.
     */
    private fun validateRangeResponse(connection: HttpURLConnection, start: Long, total: Long) {
        val expectedRange = "bytes $start-${total - 1}/$total"
        val contentRange = rangeHeader(connection, "Content-Range")
        val end = contentRange?.removePrefix("bytes $start-")?.removeSuffix("/$total")?.toLongOrNull() ?: -1
        val acceptedEnd = end == total - 1 || (rangePieceBytes != null && end < total && end + 1 - start >= 1 shl 20)
        val encoding = rangeHeader(connection, "Content-Encoding")
        val length = rangeHeader(connection, "Content-Length")
        if (connection.responseCode != 206 || contentRange != "bytes $start-$end/$total" || !acceptedEnd ||
            (encoding != null && !encoding.equals("identity", ignoreCase = true)) ||
            (length != null && length.toLongOrNull() != end + 1 - start)) {
            rejectedRangeResponse = true
            throw IOException("Invalid range response for ${task.url}: status=${connection.responseCode}, Content-Range=$contentRange, Content-Encoding=$encoding, Content-Length=$length, expected=$expectedRange")
        }
        rangeResponseEnd = end
    }

    private fun rangeHeader(connection: HttpURLConnection, name: String): String? {
        val values = connection.headerFields.entries
            .filter { it.key?.equals(name, ignoreCase = true) == true }
            .flatMap { it.value }
        if (values.isEmpty()) return null
        if (values.size != 1) throw IOException("Duplicate $name for ${task.url}: $values")
        return values.single().trim()
    }

    private fun deletePublishedRangeFile() {
        // Only delete a final file actually published by this runner.
        publishedRangeFile?.let { file ->
            if (!file.delete() && file.exists()) Log.w(TAG, "Could not delete canceled range file ${file.absolutePath}")
        }
    }

    /**
     * Deletes the temp file associated with this download
     */
    private fun deleteTempFile() {
        if (tempFilePath.isNotEmpty()) {
            try {
                val tempFile = File(tempFilePath)
                tempFile.delete()
            } catch (_: IOException) {
                Log.i(TAG, "Could not delete temp file at $tempFilePath")
            }
        }
    }

    /**
     * Deletes the destination Uri at [uri]
     */
    private fun deleteDestinationUri(uri: Uri) {
        try {
            context.appContext.contentResolver.delete(uri, null, null)
        } catch (_: Exception) {
            Log.i(TAG, "Could not delete file at $uri")
        }
    }

    /**
     * Cleanup by deleting the temp file or destination uri
     */
    private fun cleanup(usesUri: Boolean, destUri: Uri?) {
        if (usesUri && destUri != null) {
            deleteDestinationUri(destUri)
        } else {
            deleteTempFile()
        }
    }

    /**
     * Sets the group ownership of the downloaded file.
     *
     * Determines the app's GID and then calls Os.chown. Logs success or failure.
     * Likely to fail if the file is in external storage.
     *
     * Reason for changing ownership os to unmark file as a cache file (issue #498)
     */
    private fun setFileOwnership(destFile: File) {
        try {
            val finalPath = destFile.absolutePath
            val gid = context.appContext.applicationInfo.uid // App's own GID
            Os.chown(finalPath, -1, gid) // -1 for UID means keep current owner
        } catch (e: ErrnoException) {
            // Log the error, common if the filesystem doesn't support chown or due to permissions.
            // Check OsConstants for specific errno values if needed.
            Log.w(
                TAG,
                "Failed to change group ownership for ${destFile.absolutePath}: ${e.message}"
            )
        }
    }

}
