package com.bbflight.background_downloader

import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Test
import java.net.HttpURLConnection
import java.net.InetAddress
import java.net.ServerSocket
import java.net.URL
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.concurrent.thread

/** Local patch: redirects followed by the Android downloader. */
class RedirectTest {
    private val servers = mutableListOf<ServerSocket>()
    private val requests = CopyOnWriteArrayList<String>()

    @After
    fun closeServers() = servers.forEach { it.close() }

    private val base = URL("https://provider.test/movie/1.mp4?u=a")
    private val headers = mapOf(
        "authorization" to listOf("Basic a"), "Cookie" to listOf("c=1"),
        "Host" to listOf("provider.test"), "Range" to listOf("bytes=0-")
    )

    @Test
    fun resolvesTargets() {
        assertEquals(
            URL("http://cdn.test:8080/v?t=1"),
            redirectTarget(base, 302, "http://cdn.test:8080/v?t=1")
        )
        for (status in listOf(301, 303, 307, 308)) {
            assertEquals(URL("https://provider.test/v"), redirectTarget(base, status, "/v"))
        }
        assertEquals(URL("https://provider.test/movie/2.mp4"), redirectTarget(base, 302, "2.mp4"))
        assertEquals(URL("https://cdn.test/v"), redirectTarget(base, 302, "//cdn.test/v"))
    }

    @Test
    fun ignoresOtherResponses() {
        assertNull(redirectTarget(base, 200, "http://cdn.test/v"))
        assertNull(redirectTarget(base, 304, "http://cdn.test/v"))
        assertNull(redirectTarget(base, 302, null))
        assertNull(redirectTarget(base, 302, " "))
        assertNull(redirectTarget(base, 302, "rtsp://cdn.test/v"))
        assertNull(redirectTarget(base, 302, "file:///etc/hosts"))
    }

    @Test
    fun stripsCredentials() {
        assertEquals(headers, redirectHeaders(headers, base, URL("https://PROVIDER.test/v")))
        assertEquals(
            setOf("Host", "Range"),
            redirectHeaders(headers, base, URL("http://provider.test/v")).keys
        )
        assertEquals(
            setOf("Range"),
            redirectHeaders(headers, base, URL("https://cdn.test/v")).keys
        )
        val cleartext = URL("http://provider.test/v")
        assertEquals(headers, redirectHeaders(headers, cleartext, base))
    }

    /** A server answering every request with [response], recording the request head. */
    private fun server(response: () -> String): String {
        val socket = ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
        servers.add(socket)
        thread(isDaemon = true) {
            while (!socket.isClosed) {
                val client = try {
                    socket.accept()
                } catch (_: Exception) {
                    break
                }
                client.use {
                    val reader = it.getInputStream().bufferedReader()
                    val head = generateSequence { reader.readLine() }.takeWhile { l -> l.isNotEmpty() }
                    requests.add(head.joinToString("\n"))
                    it.getOutputStream().write(response().toByteArray())
                }
            }
        }
        return "127.0.0.1:${socket.localPort}"
    }

    private fun open(url: URL, headers: Map<String, List<String>>) =
        (url.openConnection() as HttpURLConnection).apply {
            instanceFollowRedirects = false // exercise every hop here
            headers.forEach { (name, values) -> values.forEach { addRequestProperty(name, it) } }
        }

    private fun follow(
        url: String, taskHeaders: Map<String, String>, interruption: () -> TaskStatus? = { null }
    ) = runBlocking {
        val connection = open(URL(url), taskHeaders.mapValues { listOf(it.value) })
        // Set on the connection only, like the Range of a piece.
        connection.setRequestProperty("Range", "bytes=0-1")
        followRedirects(connection, URL(url), taskHeaders, interruption, open = ::open)
    }

    private fun redirect(location: String) =
        "HTTP/1.1 302 Found\r\nLocation: $location\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"

    @Test
    fun followsToAnotherHostWithoutCredentials() {
        val target = server { "HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok" }
        val port = target.substringAfter(':')
        val source = server { redirect("http://localhost:$port/file") }
        val result = follow(
            "http://$source/movie",
            mapOf("Authorization" to "Basic a", "Cookie" to "c=1", "User-Agent" to "agent")
        )
        assertEquals(206, result.responseCode)
        assertEquals("ok", result.inputStream.bufferedReader().readText())
        val sent = requests[1]
        assertEquals("GET /file HTTP/1.1", sent.lineSequence().first())
        assertEquals(true, sent.contains("Range: bytes=0-1"))
        assertEquals(true, sent.contains("User-Agent: agent"))
        assertEquals(false, sent.contains("Authorization"))
        assertEquals(false, sent.contains("Cookie"))
    }

    @Test
    fun keepsCredentialsOnTheSameHost() {
        var first = true
        val source = server {
            if (first) redirect("/file").also { first = false }
            else "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        }
        assertEquals(200, follow("http://$source/movie", mapOf("Authorization" to "Basic a")).responseCode)
        assertEquals(true, requests[1].contains("Authorization: Basic a"))
    }

    @Test
    fun stopsAfterFiveRedirects() {
        val source = server { redirect("/again") }
        assertEquals(302, follow("http://$source/movie", emptyMap()).responseCode)
        assertEquals(6, requests.size)
    }

    @Test
    fun requestsNoTargetOnceInterrupted() {
        val source = server { redirect("/file") }
        val error = assertThrows(RedirectInterruptedException::class.java) {
            follow("http://$source/movie", emptyMap()) { TaskStatus.paused }
        }
        assertEquals(TaskStatus.paused, error.status)
        assertEquals(1, requests.size)
    }
}
