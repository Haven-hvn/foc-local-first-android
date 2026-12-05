package cloud.filecoin.foc.cache

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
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

class SeekablePieceTest {

    private lateinit var fastSp: MockWebServer
    private lateinit var slowSp: MockWebServer
    private lateinit var tmpDir: File
    private var cache: FocCache? = null

    @Before
    fun setUp() {
        fastSp = MockWebServer()
        slowSp = MockWebServer()
        tmpDir = Files.createTempDirectory("foc-seekable-test").toFile()
    }

    @After
    fun tearDown() {
        cache?.close()
        runCatching { fastSp.shutdown() }
        runCatching { slowSp.shutdown() }
        tmpDir.deleteRecursively()
    }

    private fun rangeDispatcher(
        payload: ByteArray,
        bytesPerPeriod: Long? = null,
        periodMs: Long = 100L,
    ): Dispatcher = object : Dispatcher() {
        override fun dispatch(request: RecordedRequest): MockResponse {
            val rangeHeader = request.getHeader("Range")
            if (rangeHeader != null && rangeHeader.startsWith("bytes=")) {
                val parts = rangeHeader.removePrefix("bytes=").split('-')
                val start = parts[0].toLong()
                val end = parts[1].takeIf { it.isNotEmpty() }?.toLong() ?: (payload.size - 1L)
                if (start < 0L || end >= payload.size || start > end) {
                    return MockResponse().setResponseCode(416)
                }
                val slice = payload.copyOfRange(start.toInt(), (end + 1L).toInt())
                val resp = MockResponse()
                    .setResponseCode(206)
                    .setHeader("Accept-Ranges", "bytes")
                    .setHeader("Content-Range", "bytes $start-$end/${payload.size}")
                    .setHeader("Content-Type", "application/octet-stream")
                    .setBody(Buffer().apply { write(slice) })
                if (bytesPerPeriod != null) {
                    resp.throttleBody(bytesPerPeriod, periodMs, TimeUnit.MILLISECONDS)
                }
                return resp
            }
            val resp = MockResponse()
                .setResponseCode(200)
                .setHeader("Accept-Ranges", "bytes")
                .setHeader("Content-Type", "application/octet-stream")
                .setBody(Buffer().apply { write(payload) })
            if (bytesPerPeriod != null) {
                resp.throttleBody(bytesPerPeriod, periodMs, TimeUnit.MILLISECONDS)
            }
            return resp
        }
    }

    @Test
    fun `tail seek (moov) completes out of order long before middle blocks finish, then installs verified piece`() = runBlocking {
        // Use shift=7 -> 127 * 128 = 16,256 B per logical block; 32 blocks (~520 KiB total).
        val blockBytes = 127 * (1 shl 7)
        val payload = ByteArray(blockBytes * 32) { ((it * 37 + 13) and 0xff).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        // Throttled SPs: each block takes ~160 ms per worker, so 32 blocks across 2 SPs takes ~2.5s,
        // whereas head + tail urgent demand should complete in a few hundred milliseconds!
        fastSp.dispatcher = rangeDispatcher(payload, bytesPerPeriod = blockBytes.toLong() / 2L, periodMs = 70L)
        slowSp.dispatcher = rangeDispatcher(payload, bytesPerPeriod = blockBytes.toLong() / 2L, periodMs = 90L)
        fastSp.start()
        slowSp.start()

        val c = FocCache.forJvmTest(
            Config(
                cacheDir = tmpDir,
                quotaBytes = 16L * 1024 * 1024,
                logicalBlockShift = 7,
                minStripeBytes = blockBytes.toLong(),
                initialActiveStreams = 2,
                maxStreamsPerPiece = 4,
                enableProviderLookup = false,
                enableChainProviderResolution = false,
            ),
        ).also { cache = it }

        val ref = PieceRef(
            pieceCid = cid,
            size = payload.size.toLong(),
            providerServiceUrls = listOf(
                fastSp.url("/").toString().trimEnd('/'),
                slowSp.url("/").toString().trimEnd('/'),
            ),
        )

        val completedLatch = CountDownLatch(1)
        c.openSeekable(ref).use { seekable ->
            seekable.onVerifiedComplete { completedLatch.countDown() }
            assertEquals(payload.size.toLong(), seekable.awaitTotalBytes())

            // 1. Read head (ftyp + mdat header)
            val head = withTimeout(5_000) {
                async(Dispatchers.IO) { seekable.readAt(0L, 512) }.await()
            }
            assertArrayEquals(payload.copyOfRange(0, 512), head)

            // 2. Immediately jump to the very tail (MP4 moov atom) BEFORE middle blocks finish!
            val tailOffset = payload.size - 1024L
            val tail = withTimeout(5_000) {
                async(Dispatchers.IO) { seekable.readAt(tailOffset, 1024) }.await()
            }
            assertArrayEquals(payload.copyOfRange(tailOffset.toInt(), payload.size), tail)
            assertTrue(
                "Tail read must succeed out-of-order before whole piece finishes (downloaded=${seekable.downloadedBytes}/${payload.size})",
                seekable.downloadedBytes < payload.size.toLong(),
            )

            // 3. Seek back near start (first video sample at mdat offset 4096)
            val sample0 = withTimeout(5_000) {
                async(Dispatchers.IO) { seekable.readAt(4096L, 2048) }.await()
            }
            assertArrayEquals(payload.copyOfRange(4096, 4096 + 2048), sample0)

            // 4. Keep handle open while background multi-SP striping finishes & installs into LocalStore
            assertTrue(
                "Whole piece should verify and install in background",
                completedLatch.await(15, TimeUnit.SECONDS),
            )
            assertTrue(c.exists(cid))
            assertTrue(seekable.isComplete)

            // 5. Post-install read seamlessly reads from installed cache file
            val middleOffset = (payload.size / 2).toLong()
            val middle = seekable.readAt(middleOffset, 4096)
            assertArrayEquals(payload.copyOfRange(middleOffset.toInt(), middleOffset.toInt() + 4096), middle)
        }
    }

    @Test
    fun `urgent head block hedges onto fast SP when initial SP stalls on block 0`() = runBlocking {
        val blockBytes = 127 * (1 shl 7)
        val payload = ByteArray(blockBytes * 8) { ((it * 19 + 5) and 0xff).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        // slowSp stalls heavily (1 KB per 600ms), while fastSp serves unthrottled!
        slowSp.dispatcher = rangeDispatcher(payload, bytesPerPeriod = 1024L, periodMs = 600L)
        fastSp.dispatcher = rangeDispatcher(payload, bytesPerPeriod = null)
        slowSp.start()
        fastSp.start()

        val c = FocCache.forJvmTest(
            Config(
                cacheDir = tmpDir,
                quotaBytes = 16L * 1024 * 1024,
                logicalBlockShift = 7,
                minStripeBytes = blockBytes.toLong(),
                initialActiveStreams = 2,
                maxStreamsPerPiece = 4,
                stallTimeout = Duration.ofSeconds(2),
                enableProviderLookup = false,
                enableChainProviderResolution = false,
            ),
        ).also { cache = it }

        val ref = PieceRef(
            pieceCid = cid,
            size = payload.size.toLong(),
            // Put slowSp FIRST so worker 1 claims block 0 on slowSp!
            providerServiceUrls = listOf(
                slowSp.url("/").toString().trimEnd('/'),
                fastSp.url("/").toString().trimEnd('/'),
            ),
        )

        val startedMs = System.currentTimeMillis()
        c.openSeekable(ref).use { seekable ->
            val head = withTimeout(5_000) {
                async(Dispatchers.IO) { seekable.readAt(0L, 1024) }.await()
            }
            val elapsedMs = System.currentTimeMillis() - startedMs
            assertArrayEquals(payload.copyOfRange(0, 1024), head)
            assertTrue("Urgent demand hedge should rescue block 0 quickly (took ${elapsedMs}ms)", elapsedMs < 2_500L)
        }
    }

    @Test
    fun `overlapping SeekablePiece handles share single transfer across close and reopen`() = runBlocking {
        val blockBytes = 127 * (1 shl 7)
        val payload = ByteArray(blockBytes * 6) { ((it * 7 + 3) and 0xff).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        fastSp.dispatcher = rangeDispatcher(payload, bytesPerPeriod = blockBytes.toLong() / 2L, periodMs = 80L)
        fastSp.start()

        val remote = RemoteStore(
            Config(
                cacheDir = tmpDir,
                quotaBytes = 16L * 1024 * 1024,
                logicalBlockShift = 7,
                minStripeBytes = blockBytes.toLong(),
                initialActiveStreams = 1,
                maxStreamsPerPiece = 1,
                enableProviderLookup = false,
                enableChainProviderResolution = false,
            ),
        )
        val c = FocCache.forJvmTest(
            Config(
                cacheDir = tmpDir,
                quotaBytes = 16L * 1024 * 1024,
                logicalBlockShift = 7,
                minStripeBytes = blockBytes.toLong(),
                initialActiveStreams = 1,
                maxStreamsPerPiece = 1,
                enableProviderLookup = false,
                enableChainProviderResolution = false,
            ),
            retriever = remote,
        ).also { cache = it }

        val ref = PieceRef(
            pieceCid = cid,
            size = payload.size.toLong(),
            providerServiceUrls = listOf(fastSp.url("/").toString().trimEnd('/')),
        )

        // Simulates a session anchor keeping one SeekablePiece open while DataSource instances
        // open/close child handles across ExoPlayer RESULT_SEEK cycles:
        val doneLatch = CountDownLatch(1)
        val sessionHandle = c.openSeekable(ref)
        sessionHandle.onVerifiedComplete { doneLatch.countDown() }
        try {
            c.openSeekable(ref).use { ds1 ->
                assertArrayEquals(payload.copyOfRange(0, 256), ds1.readAt(0L, 256))
            }
            val downloadedAfterFirstClose = sessionHandle.downloadedBytes
            assertTrue("First block should already be committed", downloadedAfterFirstClose >= blockBytes)
            delay(40)
            c.openSeekable(ref).use { ds2 ->
                // Block 0 is never re-downloaded because the shared transfer stayed alive across ds1.close()!
                assertTrue(ds2.downloadedBytes >= downloadedAfterFirstClose)
                val endOff = payload.size - 256L
                assertArrayEquals(payload.copyOfRange(endOff.toInt(), payload.size), ds2.readAt(endOff, 256))
            }
            // Wait for completion & verification via sessionHandle
            val all = withTimeout(10_000) {
                async(Dispatchers.IO) { sessionHandle.readAt(0L, payload.size) }.await()
            }
            assertArrayEquals(payload, all)
            assertTrue(doneLatch.await(5, TimeUnit.SECONDS))
            // Zero duplicate bytes wasted across close/reopen cycles, and single shared transfer installed!
            assertEquals(0L, remote.lastMultiSourceSummary!!.duplicateBytes)
            assertTrue(c.exists(cid))
        } finally {
            sessionHandle.close()
        }
    }
}
