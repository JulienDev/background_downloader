package com.bbflight.background_downloader

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.BufferedInputStream
import java.io.ByteArrayInputStream

/** Local patch: when a range piece is cut. */
class RangePieceInputTest {
    private val detector = SpeedCollapseDetector()
    private var now = -5_000_000_000L // a monotonic clock may be negative

    /**
     * Receives one chunk every [every] ms for [millis] ms at [rate] bytes per
     * second. Returns the ms after which the speed collapsed, or null.
     */
    private fun receive(rate: Int, millis: Int, every: Int = 10): Int? {
        for (elapsed in every..millis step every) {
            now += every * 1_000_000L
            if (detector.onBytes((rate.toLong() * every / 1000).toInt(), now)) return elapsed
        }
        return null
    }

    private fun silence(millis: Int) {
        now += millis * 1_000_000L
    }

    @Test
    fun steadyRateIsNotCut() {
        assertNull(receive(5_000_000, 30_000))
        assertEquals(5_000_000L, detector.peak)
    }

    @Test
    fun collapseIsCutAfterTwoSeconds() {
        assertNull(receive(10_000_000, 3_000))
        val cut = receive(500_000, 10_000)
        assertNotNull(cut)
        // The window needs about 0.75 s to show the drop, then 2 s of low speed.
        assertTrue("cut after $cut ms", cut!! in 2_600..2_900)
    }

    @Test
    fun collapseAfterABurstShorterThanTheWindowIsCut() {
        assertNull(receive(10_000_000, 300)) // 3 MB
        val cut = receive(100_000, 10_000)
        assertNotNull(cut)
        assertTrue("cut after $cut ms", cut!! in 2_800..3_000)
    }

    @Test
    fun peakBelowOneMegabytePerSecondIsNotCut() {
        assertNull(receive(900_000, 3_000))
        assertNull(receive(10_000, 20_000))
    }

    @Test
    fun oneBurstPerSecondAfterAFastPhaseIsCut() {
        for (period in listOf(950, 1_000, 1_050)) {
            val detector = SpeedCollapseDetector()
            now = 0
            repeat(300) {
                now += 10_000_000L
                assertTrue(!detector.onBytes(100_000, now))
            }
            // Each burst arrives as several reads.
            var bursts = 0
            var cut = false
            while (!cut && bursts < 10) {
                now += period * 1_000_000L
                bursts++
                repeat(50) { if (!cut) cut = detector.onBytes(8_192, now + it * 10_000L) }
            }
            assertTrue("period $period: cut=$cut after $bursts bursts", cut && bursts in 3..4)
        }
    }

    @Test
    fun stallThenRecoveryIsNotCut() {
        assertNull(receive(10_000_000, 3_000))
        silence(20_000)
        assertNull(receive(10_000_000, 5_000))
    }

    @Test
    fun loneChunkInsideAStallIsNotCut() {
        assertNull(receive(10_000_000, 3_000))
        silence(5_000)
        assertNull(receive(100_000, 10))
        silence(5_000)
        assertNull(receive(10_000_000, 5_000))
    }

    @Test
    fun thirtyToEightMegabytesPerSecondIsNotCut() {
        assertNull(receive(30_000_000, 3_000))
        assertNull(receive(8_000_000, 20_000))
    }

    @Test
    fun pieceEndsAtItsLastByte() {
        val body = ByteArray(100_000) { it.toByte() }
        val source = ByteArrayInputStream(body)
        val piece = RangePieceInput(source, 50_001)
        assertArrayEquals(body.copyOf(50_001), BufferedInputStream(piece).readBytes())
        assertEquals("piece full", piece.cut)
        assertEquals(49_999, source.available())
    }

    @Test
    fun collapsedPieceKeepsWhatItRead() {
        val body = ByteArray(8_000_000)
        val source = ByteArrayInputStream(body)
        var elapsed = 0L
        // 8 KiB every ms, then every 100 ms from 4 MB on.
        val piece = RangePieceInput(source, Long.MAX_VALUE) {
            elapsed += if (body.size - source.available() < 4_000_000) 1_000_000L else 100_000_000L
            elapsed
        }
        val read = piece.readBytes().size
        assertEquals("speed collapsed", piece.cut)
        assertEquals(body.size - source.available(), read)
        assertTrue("read $read", read in 4_000_000..4_500_000)
    }

    @Test
    fun bodyThatEndsByItselfIsNotACut() {
        val piece = RangePieceInput(ByteArrayInputStream(ByteArray(1_000)), 2_000)
        assertEquals(1_000, piece.readBytes().size)
        assertNull(piece.cut)
    }
}
