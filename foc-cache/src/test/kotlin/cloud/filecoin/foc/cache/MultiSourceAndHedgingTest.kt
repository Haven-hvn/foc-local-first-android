package cloud.filecoin.foc.cache

import kotlinx.coroutines.runBlocking
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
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
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random

/**
 * Stages 3 & 4 multi-source retrieval, adaptive goodput scaling, selective hedging,
 * range-ignoring server safety, and corrupt-SP fault-injection benchmark suite.
 */
class MultiSourceAndHedgingTest {

    private val servers = ArrayList<MockWebServer>()
    private lateinit var tmpDir: File

    @Before
    fun setUp() {
        tmpDir = Files.createTempDirectory("foc-multisource").toFile()
    }

    @After
    fun tearDown() {
        for (s in servers) {
            runCatching { s.close() }
        }
        servers.clear()
        tmpDir.deleteRecursively()
    }

    private fun newServer(dispatcher: Dispatcher): MockWebServer =
        MockWebServer().apply {
            this.dispatcher = dispatcher
            start()
            servers += this
        }

    private fun urlOf(server: MockWebServer): String = server.url("/").toString().trimEnd('/')

    private fun rangeDispatcher(
        payload: ByteArray,
        throttleBytesPerPeriod: Long = 0L,
        throttlePeriodMs: Long = 0L,
        corruptPayload: Boolean = false,
    ): Dispatcher = object : Dispatcher() {
        override fun dispatch(request: RecordedRequest): MockResponse {
            val source = if (!corruptPayload) {
                payload
            } else {
                payload.copyOf().also { copy ->
                    val flipIdx = copy.size / 2
                    copy[flipIdx] = (copy[flipIdx].toInt() xor 0x5A).toByte()
                }
            }
            val rangeHeader = request.getHeader("Range")
            val resp = if (rangeHeader != null && rangeHeader.startsWith("bytes=")) {
                val bounds = rangeHeader.removePrefix("bytes=").split('-')
                val start = bounds[0].toInt()
                val end = bounds[1].takeIf { it.isNotEmpty() }?.toInt() ?: (source.size - 1)
                val slice = source.copyOfRange(start, end + 1)
                MockResponse()
                    .setResponseCode(206)
                    .setHeader("Content-Type", "application/octet-stream")
                    .setHeader("Accept-Ranges", "bytes")
                    .setHeader("Content-Range", "bytes $start-$end/${source.size}")
                    .setHeader("Content-Length", slice.size)
                    .setBody(Buffer().write(slice))
            } else {
                MockResponse()
                    .setResponseCode(200)
                    .setHeader("Content-Type", "application/octet-stream")
                    .setHeader("Content-Length", source.size)
                    .setBody(Buffer().write(source))
            }
            if (throttleBytesPerPeriod > 0L && throttlePeriodMs > 0L) {
                resp.throttleBody(throttleBytesPerPeriod, throttlePeriodMs, TimeUnit.MILLISECONDS)
            }
            return resp
        }
    }

    @Test
    fun `3-provider multi-source striping beats single-source baseline with zero duplicate bytes`() = runBlocking {
        // logicalBlockShift = 7 -> 127 * 128 = 16,256 bytes/block; 9 blocks = 146,304 bytes
        val shift = 7
        val blockBytes = 127 * (1 shl shift)
        val payload = Random(42).nextBytes(blockBytes * 9)
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        // Each SP is capped at 1 block per 55ms -> 9 blocks solo takes ~495ms; 3-way stripe takes ~165ms!
        val sp1 = newServer(rangeDispatcher(payload, blockBytes.toLong(), 55L))
        val sp2 = newServer(rangeDispatcher(payload, blockBytes.toLong(), 55L))
        val sp3 = newServer(rangeDispatcher(payload, blockBytes.toLong(), 55L))
        val urls = listOf(urlOf(sp1), urlOf(sp2), urlOf(sp3))
        val ref = PieceRef(pieceCid = cid, size = payload.size.toLong(), providerServiceUrls = urls)

        // 1. Stage 1 Single-Source Baseline (enableMultiSource = false)
        val singleDir = File(tmpDir, "single")
        val singleCache = FocCache.forJvmTest(
            Config(
                cacheDir = singleDir,
                enableProviderLookup = false,
                enableChainProviderResolution = false,
                enableMultiSource = false,
            ),
        )
        val singleElapsedMs: Long
        try {
            val t0 = System.nanoTime()
            val gotSingle = singleCache.get(ref)
            singleElapsedMs = (System.nanoTime() - t0) / 1_000_000L
            assertArrayEquals(payload, gotSingle)
        } finally {
            singleCache.close()
        }

        // 2. Stage 3 Multi-Source Striped Engine (enableMultiSource = true, initialActiveStreams = 3)
        val multiDir = File(tmpDir, "multi")
        val multiConfig = Config(
            cacheDir = multiDir,
            enableProviderLookup = false,
            enableChainProviderResolution = false,
            enableMultiSource = true,
            logicalBlockShift = shift,
            minStripeBytes = blockBytes.toLong(),
            initialActiveStreams = 3,
            maxStreamsPerPiece = 3,
        )
        val multiRemote = RemoteStore(multiConfig)
        val multiCache = FocCache.forJvmTest(multiConfig, retriever = multiRemote)
        try {
            val t0 = System.nanoTime()
            val gotMulti = multiCache.get(ref)
            val multiElapsedMs = (System.nanoTime() - t0) / 1_000_000L

            assertArrayEquals(payload, gotMulti)
            val summary = multiRemote.lastMultiSourceSummary!!
            assertEquals("All 3 SPs must contribute contiguous extents", 3, summary.contributors.size)
            assertEquals("Clean non-overlapping extents should waste 0 bytes", 0L, summary.duplicateBytes)
            assertTrue(
                "Expected multi-source (${multiElapsedMs}ms) to be significantly faster than single-source (${singleElapsedMs}ms)",
                multiElapsedMs < (singleElapsedMs * 0.72).toLong(),
            )
        } finally {
            multiCache.close()
        }
    }

    @Test
    fun `200 OK range-ignoring server is rejected on sub-ranges without corrupting piece, and all-200 pool falls back cleanly`() = runBlocking {
        val shift = 5 // 127 * 32 = 4,064 bytes/block; 4 blocks = 16,256 bytes
        val blockBytes = 127 * (1 shl shift)
        val payload = Random(77).nextBytes(blockBytes * 4)
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        // Server that completely ignores Range and ALWAYS answers 200 OK with full payload from byte 0
        val rangeIgnorer = newServer(
            object : Dispatcher() {
                override fun dispatch(request: RecordedRequest): MockResponse =
                    MockResponse()
                        .setResponseCode(200)
                        .setHeader("Content-Type", "application/octet-stream")
                        .setHeader("Content-Length", payload.size)
                        .setBody(Buffer().write(payload))
            },
        )
        val honestRangeSp = newServer(rangeDispatcher(payload))

        // Case A: Mixed pool (rangeIgnorer + honestRangeSp) -> rangeIgnorer marked UNSUPPORTED_200, honestRangeSp finishes!
        val mixedConfig = Config(
            cacheDir = File(tmpDir, "mixed"),
            enableProviderLookup = false,
            enableChainProviderResolution = false,
            enableMultiSource = true,
            logicalBlockShift = shift,
            minStripeBytes = blockBytes.toLong(),
            initialActiveStreams = 2,
        )
        val mixedRemote = RemoteStore(mixedConfig)
        val mixedCache = FocCache.forJvmTest(mixedConfig, retriever = mixedRemote)
        try {
            val ref = PieceRef(
                pieceCid = cid,
                size = payload.size.toLong(),
                providerServiceUrls = listOf(urlOf(rangeIgnorer), urlOf(honestRangeSp)),
            )
            assertArrayEquals(payload, mixedCache.get(ref))
            assertEquals(
                RangeCapability.UNSUPPORTED_200,
                mixedRemote.endpointStats.snapshot(urlOf(rangeIgnorer)).rangeCapability,
            )
            assertEquals(
                RangeCapability.VERIFIED_206,
                mixedRemote.endpointStats.snapshot(urlOf(honestRangeSp)).rangeCapability,
            )
        } finally {
            mixedCache.close()
        }

        // Case B: ONLY rangeIgnorer exists -> RemoteStore falls back to verified whole-piece 200 OK!
        val solo200Config = Config(
            cacheDir = File(tmpDir, "solo200"),
            enableProviderLookup = false,
            enableChainProviderResolution = false,
            enableMultiSource = true,
            logicalBlockShift = shift,
            minStripeBytes = blockBytes.toLong(),
        )
        val solo200Cache = FocCache.forJvmTest(solo200Config)
        try {
            val refSolo = PieceRef(
                pieceCid = cid,
                size = payload.size.toLong(),
                providerServiceUrls = listOf(urlOf(rangeIgnorer)),
            )
            assertArrayEquals(payload, solo200Cache.get(refSolo))
        } finally {
            solo200Cache.close()
        }
    }

    @Test
    fun `empirical marginal-goodput controller stops adding streams when shared bottleneck saturates`() = runBlocking {
        // 16 blocks of 8,128 bytes = 130,048 bytes
        val shift = 6
        val blockBytes = 127 * (1 shl shift)
        val payload = Random(101).nextBytes(blockBytes * 16)
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        // Shared bottleneck lock across all 5 servers: serializes chunk emission so aggregate throughput
        // is strictly capped at 1 block per 35ms regardless of whether 1, 2, or 5 streams are open!
        val sharedBottleneckLock = Any()
        fun sharedBottleneckDispatcher(): Dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                val rangeHeader = request.getHeader("Range")!!
                val bounds = rangeHeader.removePrefix("bytes=").split('-')
                val start = bounds[0].toInt()
                val end = bounds[1].toInt()
                val slice = payload.copyOfRange(start, end + 1)
                val blocksInReq = (slice.size + blockBytes - 1) / blockBytes
                synchronized(sharedBottleneckLock) {
                    Thread.sleep(blocksInReq * 35L)
                }
                return MockResponse()
                    .setResponseCode(206)
                    .setHeader("Content-Type", "application/octet-stream")
                    .setHeader("Content-Range", "bytes $start-$end/${payload.size}")
                    .setHeader("Content-Length", slice.size)
                    .setBody(Buffer().write(slice))
            }
        }

        val sps = (1..5).map { newServer(sharedBottleneckDispatcher()) }
        val config = Config(
            cacheDir = File(tmpDir, "saturated"),
            enableProviderLookup = false,
            enableChainProviderResolution = false,
            enableMultiSource = true,
            logicalBlockShift = shift,
            minStripeBytes = blockBytes.toLong(),
            initialActiveStreams = 1,
            maxStreamsPerPiece = 5,
        )
        val remote = RemoteStore(config)
        val cache = FocCache.forJvmTest(config, retriever = remote)
        try {
            val ref = PieceRef(
                pieceCid = cid,
                size = payload.size.toLong(),
                providerServiceUrls = sps.map(::urlOf),
            )
            assertArrayEquals(payload, cache.get(ref))
            val summary = remote.lastMultiSourceSummary!!
            // Starts at 1 stream, probes scaling to 2, observes < 12% gain under shared bottleneck, and stops <= 2!
            assertTrue(
                "Expected saturated controller to cap peak streams <= 3 (out of 5 SPs), got ${summary.peakConcurrentStreams}",
                summary.peakConcurrentStreams <= 3,
            )
        } finally {
            cache.close()
        }
    }

    @Test
    fun `selective stall hedging recovers stalled stream within stallTimeout and respects duplicate budget`() = runBlocking {
        val shift = 6 // 8,128 bytes/block; 4 blocks = 32,512 bytes
        val blockBytes = 127 * (1 shl shift)
        val payload = Random(202).nextBytes(blockBytes * 4)
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        val releaseStall = CountDownLatch(1)

        // spStall freezes indefinitely when asked for any range starting at byte 0!
        val spStall = newServer(
            object : Dispatcher() {
                override fun dispatch(request: RecordedRequest): MockResponse {
                    releaseStall.await(10, TimeUnit.SECONDS)
                    return MockResponse().setResponseCode(504)
                }
            },
        )
        val spHealthy = newServer(rangeDispatcher(payload))

        val config = Config(
            cacheDir = File(tmpDir, "stall"),
            fetchTimeout = Duration.ofSeconds(8),
            enableProviderLookup = false,
            enableChainProviderResolution = false,
            enableMultiSource = true,
            logicalBlockShift = shift,
            minStripeBytes = blockBytes.toLong(),
            initialActiveStreams = 2,
            stallTimeout = Duration.ofMillis(160),
            maxDuplicateByteFraction = 0.05,
        )
        val remote = RemoteStore(config)
        val cache = FocCache.forJvmTest(config, retriever = remote)
        try {
            val ref = PieceRef(
                pieceCid = cid,
                size = payload.size.toLong(),
                providerServiceUrls = listOf(urlOf(spStall), urlOf(spHealthy)),
            )
            val t0 = System.nanoTime()
            val got = cache.get(ref)
            val elapsedMs = (System.nanoTime() - t0) / 1_000_000L

            assertArrayEquals(payload, got)
            assertTrue("Stall hedge should recover in < 2000ms (fetchTimeout=8s), took ${elapsedMs}ms", elapsedMs < 2_000L)
            val summary = remote.lastMultiSourceSummary!!
            assertTrue("Expected >= 1 stall hedge, got ${summary.hedgesLaunched}", summary.hedgesLaunched >= 1)
            val maxBudget = maxOf(blockBytes.toLong(), (payload.size * 0.05).toLong())
            assertTrue(
                "Duplicate bytes (${summary.duplicateBytes}) exceeded budget ($maxBudget)",
                summary.duplicateBytes <= maxBudget,
            )
        } finally {
            releaseStall.countDown()
            cache.close()
        }
    }

    @Test
    fun `endgame straggler hedging rescues slow final block using proven fast provider`() = runBlocking {
        val shift = 6 // 8,128 bytes/block; 4 blocks = 32,512 bytes
        val blockBytes = 127 * (1 shl shift)
        val payload = Random(303).nextBytes(blockBytes * 4)
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        val spFast = newServer(rangeDispatcher(payload))
        // spStraggler drips 1 KiB every 120ms (~960ms for 1 block) — not stalled (progresses!), just very slow!
        val spStraggler = newServer(rangeDispatcher(payload, throttleBytesPerPeriod = 1024L, throttlePeriodMs = 120L))

        val config = Config(
            cacheDir = File(tmpDir, "endgame"),
            enableProviderLookup = false,
            enableChainProviderResolution = false,
            enableMultiSource = true,
            logicalBlockShift = shift,
            minStripeBytes = blockBytes.toLong(),
            initialActiveStreams = 2,
            stallTimeout = Duration.ofSeconds(5), // Disable stall detector so ONLY endgame remaining-time hedge fires!
            maxDuplicateByteFraction = 0.05,
        )
        val remote = RemoteStore(config)
        val cache = FocCache.forJvmTest(config, retriever = remote)
        try {
            val ref = PieceRef(
                pieceCid = cid,
                size = payload.size.toLong(),
                providerServiceUrls = listOf(urlOf(spFast), urlOf(spStraggler)),
            )
            val got = cache.get(ref)
            assertArrayEquals(payload, got)
            val summary = remote.lastMultiSourceSummary!!
            assertTrue("Expected endgame hedge or split to assist slow straggler", summary.hedgesLaunched >= 1 || summary.splitsPerformed >= 1)
        } finally {
            cache.close()
        }
    }

    @Test
    fun `corrupt range bytes from 1 of 4 SPs fail multi-source root check, block unverified transform, and recover cleanly`() = runBlocking {
        val shift = 5 // 4,064 bytes/block; 8 blocks = 32,512 bytes
        val blockBytes = 127 * (1 shl shift)
        val payload = Random(404).nextBytes(blockBytes * 8)
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        val sp1 = newServer(rangeDispatcher(payload))
        val sp2 = newServer(rangeDispatcher(payload))
        val sp3Corrupt = newServer(rangeDispatcher(payload, corruptPayload = true))
        val sp4 = newServer(rangeDispatcher(payload))

        val transformRuns = AtomicInteger(0)
        val xorTransform = PieceTransform { _, input, output ->
            transformRuns.incrementAndGet()
            val raw = input.readBytes()
            // Assert inside transform itself that ONLY authentic bytes ever reach PieceTransform!
            assertArrayEquals("Unverified corrupt bytes leaked into PieceTransform!", payload, raw)
            output.write(raw.map { (it.toInt() xor 0x11).toByte() }.toByteArray())
        }

        val config = Config(
            cacheDir = File(tmpDir, "corrupt4"),
            enableProviderLookup = false,
            enableChainProviderResolution = false,
            enableMultiSource = true,
            verifyPieceCid = true,
            logicalBlockShift = shift,
            minStripeBytes = blockBytes.toLong(),
            initialActiveStreams = 4,
            maxStreamsPerPiece = 4,
        )
        val remote = RemoteStore(config)
        val cache = FocCache.forJvmTest(config, retriever = remote)
        try {
            val ref = PieceRef(
                pieceCid = cid,
                size = payload.size.toLong(),
                providerServiceUrls = listOf(urlOf(sp1), urlOf(sp2), urlOf(sp3Corrupt), urlOf(sp4)),
            )
            val got = cache.get(ref, xorTransform)
            val expectedTransformed = payload.map { (it.toInt() xor 0x11).toByte() }.toByteArray()
            assertArrayEquals(expectedTransformed, got)
            assertEquals("PieceTransform must run exactly once on verified recovery payload", 1, transformRuns.get())
            assertEquals("No leftover temp files allowed", 0, File(config.cacheDir, "tmp").listFiles().orEmpty().size)

            // Honest providers must NEVER receive soloCorruptionCount penalties!
            assertEquals(0, remote.endpointStats.snapshot(urlOf(sp1)).soloCorruptionCount)
            assertEquals(0, remote.endpointStats.snapshot(urlOf(sp2)).soloCorruptionCount)
            assertEquals(0, remote.endpointStats.snapshot(urlOf(sp4)).soloCorruptionCount)
        } finally {
            cache.close()
        }
    }
}
