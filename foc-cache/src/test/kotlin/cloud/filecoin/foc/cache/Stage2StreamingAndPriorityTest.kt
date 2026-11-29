package cloud.filecoin.foc.cache

import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
import okio.Buffer
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File
import java.nio.file.Files
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/**
 * Stage 2 verification suite covering:
 *  - Zero-barrier streaming provider discovery (`discoverProviders`) eliminating the 8-second
 *    `MIN_FETCH_PROVIDERS = 2` stall when only 1 SP serves a piece while another SP hangs.
 *  - Live multi-source scale-out as streaming discovery emits a second SP mid-transfer.
 *  - [EndpointStats] probe ordering, `404` neutrality, `5xx` backoff, and `onNetworkChanged()`.
 */
class Stage2StreamingAndPriorityTest {

    private lateinit var rpc: MockWebServer
    private lateinit var spFast: MockWebServer
    private lateinit var spSecond: MockWebServer
    private lateinit var spHanging: MockWebServer
    private lateinit var hangLatch: CountDownLatch
    private lateinit var tmpDir: File

    @Before
    fun setUp() {
        hangLatch = CountDownLatch(1)
        rpc = MockWebServer().apply { start() }
        spFast = MockWebServer().apply { start() }
        spSecond = MockWebServer().apply { start() }
        spHanging = MockWebServer().apply { start() }
        tmpDir = Files.createTempDirectory("foc-stage2").toFile()
        FilecoinNetworks.rpcUrlForTest(FocChain.CALIBRATION, rpc.url("/").toString())
    }

    @After
    fun tearDown() {
        hangLatch.countDown()
        FilecoinNetworks.clearForTest()
        runCatching { rpc.close() }
        runCatching { spFast.close() }
        runCatching { spSecond.close() }
        runCatching { spHanging.close() }
        tmpDir.deleteRecursively()
    }

    private fun rpcResult(hex: String): MockResponse =
        MockResponse().setResponseCode(200).setBody("""{"jsonrpc":"2.0","id":1,"result":"$hex"}""")

    private fun baseUrl(server: MockWebServer): String = server.url("/").toString().trimEnd('/')

    private fun rangeServingDispatcher(
        payload: ByteArray,
        headDelayMs: Long = 0L,
        throttleBytesPerStep: Long = 0L,
        throttleStepMs: Long = 0L,
    ): Dispatcher = object : Dispatcher() {
        override fun dispatch(request: RecordedRequest): MockResponse {
            if (request.method == "HEAD") {
                return MockResponse()
                    .setHeadersDelay(headDelayMs, TimeUnit.MILLISECONDS)
                    .setResponseCode(200)
                    .setHeader("Content-Type", "application/octet-stream")
                    .setHeader("Content-Length", payload.size)
            }
            val rangeHeader = request.getHeader("Range")
            if (rangeHeader != null && rangeHeader.startsWith("bytes=")) {
                val parts = rangeHeader.removePrefix("bytes=").split('-')
                val start = parts[0].toInt()
                val end = parts[1].takeIf { it.isNotEmpty() }?.toInt() ?: (payload.size - 1)
                val slice = payload.copyOfRange(start, end + 1)
                val resp = MockResponse()
                    .setResponseCode(206)
                    .setHeader("Content-Type", "application/octet-stream")
                    .setHeader("Accept-Ranges", "bytes")
                    .setHeader("Content-Range", "bytes $start-$end/${payload.size}")
                    .setHeader("Content-Length", slice.size)
                    .setBody(Buffer().write(slice))
                if (throttleBytesPerStep > 0L && throttleStepMs > 0L) {
                    resp.throttleBody(throttleBytesPerStep, throttleStepMs, TimeUnit.MILLISECONDS)
                }
                return resp
            }
            val resp = MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/octet-stream")
                .setHeader("Content-Length", payload.size)
                .setBody(Buffer().write(payload))
            if (throttleBytesPerStep > 0L && throttleStepMs > 0L) {
                resp.throttleBody(throttleBytesPerStep, throttleStepMs, TimeUnit.MILLISECONDS)
            }
            return resp
        }
    }

    @Test
    fun `1 fast SP plus 1 hanging SP completes in milliseconds without 8-second probeTimeout stall`() = runBlocking {
        val payload = ByteArray(4096) { (it * 19 and 0xFF).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        rpc.enqueue(
            rpcResult(
                PageBuilder.page(
                    listOf(
                        PageBuilder.provider(1, baseUrl(spFast), "fast-sp"),
                        PageBuilder.provider(2, baseUrl(spHanging), "hanging-sp"),
                    ),
                ),
            ),
        )
        spFast.dispatcher = rangeServingDispatcher(payload, headDelayMs = 20L)
        spHanging.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                hangLatch.await(30, TimeUnit.SECONDS)
                return MockResponse().setResponseCode(504)
            }
        }

        // Use production 8-second probeTimeout: previously this stalled for >= 8,000ms!
        val cache = FocCache.forJvmTest(
            Config(
                cacheDir = tmpDir,
                probeTimeout = Duration.ofSeconds(8),
                fetchTimeout = Duration.ofSeconds(10),
                enableProviderLookup = false,
                enableChainProviderResolution = true,
            ),
        )
        try {
            val ref = PieceRef(
                pieceCid = cid,
                size = payload.size.toLong(),
                providerServiceUrls = emptyList(),
                chain = FocChain.CALIBRATION,
            )
            val startNs = System.nanoTime()
            val got = cache.get(ref)
            val elapsedMs = (System.nanoTime() - startNs) / 1_000_000L

            assertArrayEquals(payload, got)
            assertTrue(
                "Expected zero-barrier download in < 1500ms despite 8s probeTimeout, took ${elapsedMs}ms",
                elapsedMs < 1_500L,
            )
        } finally {
            cache.close()
        }
    }

    @Test
    fun `multi-source streaming discovery starts immediately on first SP and splits into second SP without waiting for hanging third SP`() = runBlocking {
        // logicalBlockShift = 6 -> 127 * 64 = 8,128 bytes/block; 6 blocks = 48,768 bytes
        val shift = 6
        val blockBytes = 127 * (1 shl shift)
        val payload = ByteArray(blockBytes * 6) { (it * 29 and 0xFF).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        rpc.enqueue(
            rpcResult(
                PageBuilder.page(
                    listOf(
                        PageBuilder.provider(1, baseUrl(spFast), "sp-1"),
                        PageBuilder.provider(2, baseUrl(spSecond), "sp-2"),
                        PageBuilder.provider(3, baseUrl(spHanging), "hanging-sp-3"),
                    ),
                ),
            ),
        )
        // spFast answers HEAD in 10ms, streams at 1 block per 80ms (~480ms solo)
        spFast.dispatcher = rangeServingDispatcher(
            payload = payload,
            headDelayMs = 10L,
            throttleBytesPerStep = blockBytes.toLong(),
            throttleStepMs = 80L,
        )
        // spSecond answers HEAD at 70ms and streams unthrottled!
        spSecond.dispatcher = rangeServingDispatcher(
            payload = payload,
            headDelayMs = 70L,
        )
        spHanging.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                hangLatch.await(30, TimeUnit.SECONDS)
                return MockResponse().setResponseCode(504)
            }
        }

        val config = Config(
            cacheDir = tmpDir,
            probeTimeout = Duration.ofSeconds(8),
            enableProviderLookup = false,
            enableChainProviderResolution = true,
            enableMultiSource = true,
            logicalBlockShift = shift,
            minStripeBytes = blockBytes.toLong(),
            splitBenefitMargin = Duration.ofMillis(30),
        )
        val remote = RemoteStore(config)
        val cache = FocCache.forJvmTest(config, retriever = remote)
        try {
            val ref = PieceRef(
                pieceCid = cid,
                size = payload.size.toLong(),
                providerServiceUrls = emptyList(),
                chain = FocChain.CALIBRATION,
            )
            val startNs = System.nanoTime()
            val got = cache.get(ref)
            val elapsedMs = (System.nanoTime() - startNs) / 1_000_000L

            assertArrayEquals(payload, got)
            assertTrue("Expected < 2000ms despite 8s probeTimeout, took ${elapsedMs}ms", elapsedMs < 2_000L)
            val summary = remote.lastMultiSourceSummary!!
            assertEquals("Both discovered SPs should contribute blocks", 2, summary.contributors.size)
            assertTrue("Late-arriving fast SP should trigger suffix split", summary.splitsPerformed >= 1)
        } finally {
            cache.close()
        }
    }

    @Test
    fun `EndpointStats orders healthy providers ahead of 503 backoff providers while keeping 404 neutral`() = runBlocking {
        var nowMs = 1_000_000L
        val stats = EndpointStats(clockMs = { nowMs })

        val sp404Url = baseUrl(spFast)
        val sp503Url = baseUrl(spSecond)

        val config = Config(
            cacheDir = tmpDir,
            probeConcurrency = 1, // Force sequential probe execution to observe exact probe order!
            probeTimeout = Duration.ofSeconds(2),
            enableChainProviderResolution = true,
        )
        val registry = FilecoinRegistry(config, endpointStats = stats)

        rpc.enqueue(
            rpcResult(
                PageBuilder.page(
                    listOf(
                        PageBuilder.provider(1, sp503Url, "sp-503"),
                        PageBuilder.provider(2, sp404Url, "sp-404"),
                    ),
                ),
            ),
        )

        // Probe piece 1: sp503 returns 503 (penalized), sp404 returns 404 (neutral!)
        spSecond.enqueue(MockResponse().setResponseCode(503))
        spFast.enqueue(MockResponse().setResponseCode(404))
        val firstRun = registry.discoverProviders(FocChain.CALIBRATION, "bafkzcibpiece1", maxProviders = 2).toList()
        assertTrue(firstRun.isEmpty())

        assertTrue("503 provider must enter backoff", stats.snapshot(sp503Url).inBackoff)
        assertFalse("404 provider must NOT enter backoff", stats.snapshot(sp404Url).inBackoff)
        assertEquals(0, stats.snapshot(sp404Url).consecutiveFailures)

        // Probe piece 2 with maxProviders = 1 and probeConcurrency = 1:
        // Because sp404Url is healthy and sp503Url is in backoff, sp404Url MUST be probed FIRST
        // and win without touching sp503Url!
        spFast.enqueue(MockResponse().setResponseCode(200))
        val secondRun = registry.discoverProviders(FocChain.CALIBRATION, "bafkzcibpiece2", maxProviders = 1).toList()
        assertEquals(listOf(sp404Url), secondRun.map { it.serviceUrl })
        assertEquals("Penalized 503 SP should not be probed ahead of healthy SP", 1, spSecond.requestCount)
    }

    @Test
    fun `onNetworkChanged resets transient throughput and backoff while preserving solo corruption probation`() {
        var nowMs = 5_000L
        val stats = EndpointStats(clockMs = { nowMs })

        stats.recordTransferSuccess("https://fast.sp", bytes = 4_000_000L, headerRttMs = 20L, bodyDurationMs = 100L)
        stats.recordTransientFailure("https://flaky.sp")
        stats.recordSoloCorruption("https://corrupt.sp")

        assertTrue(stats.snapshot("https://flaky.sp").inBackoff)
        assertTrue(stats.snapshot("https://corrupt.sp").inBackoff)

        nowMs += 100L
        stats.onNetworkChanged()

        assertEquals(EndpointStats.DEFAULT_GOODPUT_BPS, stats.snapshot("https://fast.sp").predictedGoodputBps, 1.0)
        assertFalse("Transient network failure backoff resets on network switch", stats.snapshot("https://flaky.sp").inBackoff)
        assertTrue("Attributable solo-corruption probation must survive network switch", stats.snapshot("https://corrupt.sp").inBackoff)
    }
}
