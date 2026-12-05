package cloud.filecoin.foc.cache

import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okio.Buffer
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File
import java.nio.file.Files
import java.time.Duration
import java.util.concurrent.TimeUnit

/**
 * [FocCache.streamLive] must emit the contiguous prefix while the fanout transfer is
 * still running — unlike [FocCache.stream], which waits for verify + install.
 */
class StreamLiveTest {

    private lateinit var mockSp: MockWebServer
    private lateinit var tmpDir: File
    private var cache: FocCache? = null

    @Before
    fun setUp() {
        mockSp = MockWebServer().apply { start() }
        tmpDir = Files.createTempDirectory("foc-live-test").toFile()
    }

    @After
    fun tearDown() {
        cache?.close()
        mockSp.shutdown()
        tmpDir.deleteRecursively()
    }

    private fun makeCache(): FocCache = FocCache.forJvmTest(
        Config(
            cacheDir = tmpDir,
            quotaBytes = 1L shl 22,
            blockTtl = Duration.ofDays(1),
            chunkSize = 32,
            fetchTimeout = Duration.ofSeconds(10),
            maxParallelFetches = 2,
            hedgeDelay = Duration.ofMillis(50),
            enableProviderLookup = false,
            enableChainProviderResolution = false,
        ),
    ).also { cache = it }

    @Test
    fun `first bytes are emitted long before a throttled download completes`() = runBlocking {
        val payload = ByteArray(256 * 1024) { ((it * 31) % 253).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        // ~16 KiB every 150 ms: the full body needs seconds; the head must not.
        mockSp.enqueue(
            MockResponse().setResponseCode(200)
                .setBody(Buffer().apply { write(payload) })
                .throttleBody(16 * 1024L, 150, TimeUnit.MILLISECONDS),
        )
        val ref = PieceRef(
            pieceCid = cid,
            size = payload.size.toLong(),
            providerServiceUrls = listOf(mockSp.url("/").toString().trimEnd('/')),
        )
        val c = makeCache()

        val startedAt = System.nanoTime()
        var firstChunkAtMs = -1L
        val chunks = mutableListOf<ByteArray>()
        withTimeout(15_000) {
            c.streamLive(ref).collect { chunk ->
                if (firstChunkAtMs < 0) firstChunkAtMs = (System.nanoTime() - startedAt) / 1_000_000
                chunks += chunk
            }
        }
        val totalMs = (System.nanoTime() - startedAt) / 1_000_000

        assertTrue("first chunk should arrive early (was ${firstChunkAtMs}ms of ${totalMs}ms)", firstChunkAtMs in 0 until totalMs)
        assertTrue("first chunk at ${firstChunkAtMs}ms, total ${totalMs}ms", firstChunkAtMs < totalMs / 2)
        val joined = chunks.fold(ByteArray(0)) { acc, b -> acc + b }
        assertArrayEquals(payload, joined)
        assertEquals(payload.size, joined.size)
    }

    @Test
    fun `a cached piece streams live from disk with no network`() = runBlocking {
        val payload = "already here".toByteArray()
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        mockSp.enqueue(
            MockResponse().setResponseCode(200).setBody(Buffer().apply { write(payload) }),
        )
        val ref = PieceRef(
            pieceCid = cid,
            size = payload.size.toLong(),
            providerServiceUrls = listOf(mockSp.url("/").toString().trimEnd('/')),
        )
        val c = makeCache()
        assertArrayEquals(payload, c.get(ref))

        val chunks = withTimeout(5_000) { c.streamLive(ref).toList() }
        assertArrayEquals(payload, chunks.fold(ByteArray(0)) { acc, b -> acc + b })
        assertEquals(1, mockSp.requestCount)
    }
}
