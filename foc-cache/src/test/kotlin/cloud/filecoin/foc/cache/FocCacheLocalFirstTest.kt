package cloud.filecoin.foc.cache

import kotlinx.coroutines.test.runTest
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okio.Buffer
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File
import java.nio.file.Files
import java.time.Duration

/**
 * Smoke tests for the local-first behavior in [NetworkStore] paired with [LocalStore],
 * and for the hedged-race behavior in [RemoteStore].
 *
 * Uses [FocCache.forJvmTest] ([InMemoryPieceMetaStore]) so orchestration runs on the host JVM;
 * Android SQLite SQL coverage remains separate.
 */
class FocCacheLocalFirstTest {

    private lateinit var mockSpA: MockWebServer
    private lateinit var mockSpB: MockWebServer
    private lateinit var tmpDir: File
    private var cache: FocCache? = null

    @Before
    fun setUp() {
        mockSpA = MockWebServer().apply { start() }
        mockSpB = MockWebServer().apply { start() }
        tmpDir = Files.createTempDirectory("foc-test").toFile()
    }

    @After
    fun tearDown() {
        cache?.close()
        mockSpA.shutdown()
        mockSpB.shutdown()
        tmpDir.deleteRecursively()
    }

    private fun makeCache(): FocCache = FocCache.forJvmTest(
        Config(
            cacheDir = tmpDir,
            quotaBytes = 1L shl 20,
            blockTtl = Duration.ofDays(1),
            chunkSize = 32,
            fetchTimeout = Duration.ofSeconds(5),
            maxParallelFetches = 2,
            hedgeDelay = Duration.ofMillis(50),
            enableProviderLookup = false,
            enableChainProviderResolution = false,
        ),
    ).also { cache = it }

    @Test
    fun `miss then hit — second read is served from local cache`() = runTest {
        val payload = "hello filecoin".toByteArray()
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        // Enqueue ONE 200 on SP-A only. Second read must not hit the network.
        mockSpA.enqueue(
            MockResponse().setResponseCode(200).setBody(Buffer().apply { write(payload) }),
        )

        val ref = PieceRef(
            pieceCid = cid,
            size = payload.size.toLong(),
            providerServiceUrls = listOf(mockSpA.url("/").toString().trimEnd('/')),
        )
        val c = makeCache()

        val first = c.get(ref)
        assertArrayEquals(payload, first)

        val second = c.get(ref)
        assertArrayEquals(payload, second)

        assertEquals(1, mockSpA.requestCount) // no second network hit
        assertTrue(c.exists(ref.pieceCid))
    }

    @Test
    fun `hedged race — slow primary is beaten by fast secondary`() = runTest {
        val payload = "won by secondary".toByteArray()
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        // SP-A is slow (500 ms headers delay). SP-B is fast (immediate 200).
        mockSpA.enqueue(
            MockResponse()
                .setHeadersDelay(500, java.util.concurrent.TimeUnit.MILLISECONDS)
                .setResponseCode(200)
                .setBody(Buffer().apply { write(payload) }),
        )
        mockSpB.enqueue(
            MockResponse().setResponseCode(200).setBody(Buffer().apply { write(payload) }),
        )

        val ref = PieceRef(
            pieceCid = cid,
            size = payload.size.toLong(),
            providerServiceUrls = listOf(
                mockSpA.url("/").toString().trimEnd('/'),
                mockSpB.url("/").toString().trimEnd('/'),
            ),
        )
        val c = makeCache()

        val started = System.nanoTime()
        val got = c.get(ref)
        val elapsedMs = (System.nanoTime() - started) / 1_000_000

        assertArrayEquals(payload, got)
        assertTrue(
            "Hedge failed: elapsed=${elapsedMs}ms exceeded slow-primary window",
            elapsedMs < 400,
        )
    }

    @Test
    fun `all providers fail — throws PieceUnavailableException with diagnostics`() = runTest {
        val cid = PieceCidVerifier.computePieceCidV2("missing".toByteArray())
        mockSpA.enqueue(MockResponse().setResponseCode(500))
        mockSpB.enqueue(MockResponse().setResponseCode(404))

        val ref = PieceRef(
            pieceCid = cid,
            size = 7,
            providerServiceUrls = listOf(
                mockSpA.url("/").toString().trimEnd('/'),
                mockSpB.url("/").toString().trimEnd('/'),
            ),
        )
        val c = makeCache()

        val err = runCatching { c.get(ref) }.exceptionOrNull()
        assertNotNull(err)
        assertTrue(err is PieceUnavailableException)
        val msg = err?.message ?: ""
        assertTrue(msg.contains("non-2xx"))
        assertTrue(msg.contains(ref.pieceCid))
    }
}
