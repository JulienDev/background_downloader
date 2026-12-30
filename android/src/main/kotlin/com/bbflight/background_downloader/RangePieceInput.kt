package com.bbflight.background_downloader

import java.io.FilterInputStream
import java.io.InputStream

/**
 * Local patch: recognises a provider that throttles the rest of a response.
 *
 * Fed with every read, evaluated only then. All times are monotonic.
 * - [rate]: bytes received in the last second, `(now - 1 s, now]`.
 * - [peak]: highest [rate] since the first byte.
 * - low: [peak] of at least 1 MB/s and [rate] under 30 % of it (of 10 MB/s for
 *   a faster peak).
 * - collapsed: 2 s of low time in a row. The first low read counts for nothing,
 *   each following one for the time since the previous read, at most 1 s: a
 *   stall is not low time, one burst per second is.
 */
internal class SpeedCollapseDetector {
    var rate = 0L
        private set
    var peak = 0L
        private set
    private val window = ArrayDeque<Pair<Long, Int>>() // time and bytes of each read
    private var previousNanos = 0L
    private var lowNanos: Long? = null // null while the speed is not low

    /** Records [bytes] received at [nowNanos]; true once the speed has collapsed. */
    fun onBytes(bytes: Int, nowNanos: Long): Boolean {
        window.addLast(Pair(nowNanos, bytes))
        rate += bytes
        while (nowNanos - window.first().first >= WINDOW_NANOS) rate -= window.removeFirst().second
        peak = maxOf(peak, rate)
        val low = peak >= MIN_PEAK && rate < LOW_RATIO * minOf(peak, MAX_PEAK)
        lowNanos = if (!low) null
            else lowNanos?.plus(minOf(nowNanos - previousNanos, WINDOW_NANOS)) ?: 0L
        previousNanos = nowNanos
        return (lowNanos ?: 0L) >= LOW_NANOS
    }

    private companion object {
        const val WINDOW_NANOS = 1_000_000_000L
        const val LOW_NANOS = 2_000_000_000L
        const val MIN_PEAK = 1_000_000L // bytes per second
        const val MAX_PEAK = 10_000_000L
        const val LOW_RATIO = 0.3
    }
}

/**
 * Local patch: the body of one range piece. Ends after [maxBytes], or once its
 * speed has collapsed, with the reason in [cut]; a body that ends by itself
 * leaves [cut] null. Only for bulk reads, as [java.io.BufferedInputStream] does.
 */
internal class RangePieceInput(
    input: InputStream,
    private val maxBytes: Long,
    private val nanoTime: () -> Long = System::nanoTime
) : FilterInputStream(input) {
    val detector = SpeedCollapseDetector()
    var cut: String? = null
        private set
    private var received = 0L

    override fun read(buffer: ByteArray, offset: Int, length: Int): Int {
        if (cut != null) return -1
        val count = super.read(buffer, offset, minOf(length.toLong(), maxBytes - received).toInt())
        if (count > 0) {
            received += count
            val collapsed = detector.onBytes(count, nanoTime())
            if (received == maxBytes) cut = "piece full"
            else if (collapsed) cut = "speed collapsed"
        }
        return count
    }
}
