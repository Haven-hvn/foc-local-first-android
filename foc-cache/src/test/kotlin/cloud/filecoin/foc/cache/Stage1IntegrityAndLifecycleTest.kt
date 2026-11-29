package cloud.filecoin.foc.cache

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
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
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File
import java.nio.file.Files
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/**
 * Stage 1 integration suite covering:
 *  1. Cryptographic verification gate (`verify -> transform -> install`), fail-closed CID handling,
 *     explicit `Accept-Encoding: identity`, and [CdnPolicy] fallback semantics.
 *  2. Cache-owned [InflightTransfer] lifecycle: cancellation isolation, final-consumer cancellation,
 *     priority promotion of queued background transfers, race-free registry cleanup, and `close()`.
 *
 * Uses [InMemoryPieceMetaStore] so full `FocCache` -> `NetworkStore` -> `RemoteStore` -> `LocalStore`
 * orchestration runs on the host JVM; this does not replace Android SQLite driver coverage.
 */
class Stage1IntegrityAndLifecycleTest {

    private lateinit var spA: MockWebServer
    private lateinit var spB: MockWebServer
    private lateinit var cdn: MockWebServer
    private lateinit var tmpDir: File

    @Before
    fun setUp() {
        spA = MockWebServer().apply { start() }
        spB = MockWebServer().apply { start() }
        cdn = MockWebServer().apply { start() }
        tmpDir = Files.createTempDirectory("foc-stage1").toFile()
    }

    @After
    fun tearDown() {
        FilBeamEndpoints.clearForTest()
        runCatching { spA.shutdown() }
        runCatching { spB.shutdown() }
        runCatching { cdn.shutdown() }
        tmpDir.deleteRecursively()
    }

    private fun makeCache(
        verifyPieceCid: Boolean = true,
        verificationMode: PieceVerificationMode? = null,
        cdnPolicy: CdnPolicy = CdnPolicy.FALLBACK_ONLY,
        maxGlobalStreams: Int = 8,
        reservedForegroundStreams: Int = 2,
        quotaBytes: Long = 10L * 1024 * 1024,
        retriever: Retriever? = null,
    ): FocCache = FocCache.forJvmTest(
        Config(
            cacheDir = tmpDir,
            quotaBytes = quotaBytes,
            fetchTimeout = Duration.ofSeconds(5),
            maxParallelFetches = 2,
            hedgeDelay = Duration.ofMillis(50),
            enableProviderLookup = false,
            enableChainProviderResolution = false,
            verifyPieceCid = verifyPieceCid,
            verificationMode = verificationMode
                ?: if (verifyPieceCid) PieceVerificationMode.STRICT else PieceVerificationMode.OFF,
            cdnPolicy = cdnPolicy,
            maxGlobalStreams = maxGlobalStreams,
            reservedForegroundStreams = reservedForegroundStreams,
        ),
        retriever = retriever,
    )

    private fun spUrl(server: MockWebServer): String = server.url("/").toString().trimEnd('/')

    private fun assertNoTempArtifacts() {
        val tmpFiles = File(tmpDir, "tmp").listFiles().orEmpty()
        assertEquals("Expected empty tmp dir, found: ${tmpFiles.map { it.name }}", 0, tmpFiles.size)
    }

    // ================================================================== 1. Integrity & Installation

    @Test
    fun `valid bytes pass verification, send Accept-Encoding identity, and install cleanly`() = runBlocking {
        val payload = ByteArray(1024) { (it * 7 and 0xFF).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        spA.enqueue(MockResponse().setResponseCode(200).setBody(Buffer().write(payload)))

        val cache = makeCache()
        try {
            val ref = PieceRef(pieceCid = cid, size = payload.size.toLong(), providerServiceUrls = listOf(spUrl(spA)))
            val got = cache.get(ref)
            assertArrayEquals(payload, got)
            assertTrue(cache.exists(cid))
            assertNoTempArtifacts()

            val req = spA.takeRequest(1, TimeUnit.SECONDS)!!
            assertEquals("identity", req.getHeader("Accept-Encoding"))

            // Second read is served locally without touching the network.
            assertArrayEquals(payload, cache.get(ref))
            assertEquals(1, spA.requestCount)
        } finally {
            cache.close()
        }
    }

    @Test
    fun `same-length corrupted bytes fail verification, prevent transform, and never install`() = runBlocking {
        val payload = ByteArray(600) { (it + 3).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        val corrupted = payload.copyOf().also { it[300] = (it[300].toInt() xor 0xFF).toByte() }

        spA.enqueue(MockResponse().setResponseCode(200).setBody(Buffer().write(corrupted)))

        val transformInvoked = AtomicBoolean(false)
        val transform = PieceTransform { _, input, output ->
            transformInvoked.set(true)
            input.copyTo(output)
        }

        val cache = makeCache()
        try {
            val ref = PieceRef(pieceCid = cid, size = payload.size.toLong(), providerServiceUrls = listOf(spUrl(spA)))
            assertThrows(PieceIntegrityMismatchException::class.java) {
                runBlocking { cache.get(ref, transform) }
            }
            assertFalse("Transform must NOT run on unverified corrupt bytes", transformInvoked.get())
            assertFalse(cache.exists(cid))
            assertNoTempArtifacts()
        } finally {
            cache.close()
        }
    }

    @Test
    fun `corrupt primary provider fails over to honest secondary provider`() = runBlocking {
        val payload = ByteArray(900) { (it * 11 and 0xFF).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        val corrupted = payload.copyOf().also { it[0] = (it[0].toInt() xor 0x01).toByte() }

        spA.enqueue(MockResponse().setResponseCode(200).setBody(Buffer().write(corrupted)))
        spB.enqueue(
            MockResponse()
                .setHeadersDelay(80, TimeUnit.MILLISECONDS)
                .setResponseCode(200)
                .setBody(Buffer().write(payload)),
        )

        val cache = makeCache()
        try {
            val ref = PieceRef(
                pieceCid = cid,
                size = payload.size.toLong(),
                providerServiceUrls = listOf(spUrl(spA), spUrl(spB)),
            )
            val got = cache.get(ref)
            assertArrayEquals(payload, got)
            assertTrue(cache.exists(cid))
            assertNoTempArtifacts()
        } finally {
            cache.close()
        }
    }

    @Test
    fun `truncated body fails and leaves no cache entry or temp files`() = runBlocking {
        val payload = ByteArray(1024) { 0x42 }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        val truncated = payload.copyOf(500)

        spA.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Length", payload.size)
                .setBody(Buffer().write(truncated))
                .setSocketPolicy(okhttp3.mockwebserver.SocketPolicy.DISCONNECT_AT_END),
        )

        val cache = makeCache()
        try {
            val ref = PieceRef(pieceCid = cid, size = payload.size.toLong(), providerServiceUrls = listOf(spUrl(spA)))
            assertThrows(PieceUnavailableException::class.java) {
                runBlocking { cache.get(ref) }
            }
            assertFalse(cache.exists(cid))
            assertNoTempArtifacts()
        } finally {
            cache.close()
        }
    }

    @Test
    fun `malformed and unsupported CIDs fail closed BEFORE any network call when verifyPieceCid is true`() = runBlocking {
        val cache = makeCache(verifyPieceCid = true)
        try {
            val malformedRef = PieceRef(
                pieceCid = "bafk-synthetic-not-a-valid-cid",
                size = 10,
                providerServiceUrls = listOf(spUrl(spA)),
            )
            assertThrows(MalformedPieceCidException::class.java) {
                runBlocking { cache.get(malformedRef) }
            }
            assertEquals("Malformed CID must reject before network retrieval", 0, spA.requestCount)

            val commPv1Ref = PieceRef(
                pieceCid = "baga6ea4seaqes3nobte6ezpp4wqan2age2s5yxcatzotcvobhgcmv5wi2xh5mbi",
                size = 508,
                providerServiceUrls = listOf(spUrl(spA)),
            )
            assertThrows(UnsupportedPieceCommitmentException::class.java) {
                runBlocking { cache.get(commPv1Ref) }
            }
            assertEquals("Unsupported commitment must reject before network retrieval", 0, spA.requestCount)
            assertNoTempArtifacts()
        } finally {
            cache.close()
        }
    }

    @Test
    fun `verifyPieceCid false bypasses commitment check only, still enforcing HTTP status and Content-Type`() = runBlocking {
        val payload = "unverified synthetic fixture".toByteArray()
        spA.enqueue(MockResponse().setResponseCode(200).setHeader("Content-Type", "text/html").setBody("<html>err</html>"))
        spB.enqueue(MockResponse().setResponseCode(200).setHeader("Content-Type", "application/octet-stream").setBody(Buffer().write(payload)))

        val cache = makeCache(verifyPieceCid = false)
        try {
            val ref = PieceRef(
                pieceCid = "bafk-synthetic-fixture",
                size = payload.size.toLong(),
                providerServiceUrls = listOf(spUrl(spA), spUrl(spB)),
            )
            val got = cache.get(ref)
            assertArrayEquals(payload, got)
            assertEquals(1, spA.requestCount)
            assertEquals(1, spB.requestCount)
        } finally {
            cache.close()
        }
    }

    @Test
    fun `WHEN_PIECE_CID_V2 retrieves non-v2 refs without commitment verification`() = runBlocking {
        val payload = "clear ipfs-only fixture".toByteArray()
        spA.enqueue(MockResponse().setResponseCode(200).setBody(Buffer().write(payload)))

        val cache = makeCache(verificationMode = PieceVerificationMode.WHEN_PIECE_CID_V2)
        try {
            val ref = PieceRef(
                pieceCid = "bafkreieqpwefkiabpuxof7tiwelfbefwqwc4zxyxw7lc4z75bmvsbzm7me",
                size = payload.size.toLong(),
                providerServiceUrls = listOf(spUrl(spA)),
                ipfsIndexed = true,
                unixFsRoot = "bafkreieqpwefkiabpuxof7tiwelfbefwqwc4zxyxw7lc4z75bmvsbzm7me",
            )
            assertArrayEquals(payload, cache.get(ref))
            assertEquals(1, spA.requestCount)
        } finally {
            cache.close()
        }
    }

    @Test
    fun `WHEN_PIECE_CID_V2 still verifies PieceCIDv2 refs and rejects corrupt bytes`() = runBlocking {
        val payload = ByteArray(600) { (it + 5).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        val corrupted = payload.copyOf().also { it[10] = (it[10].toInt() xor 0xFF).toByte() }
        spA.enqueue(MockResponse().setResponseCode(200).setBody(Buffer().write(corrupted)))

        val cache = makeCache(verificationMode = PieceVerificationMode.WHEN_PIECE_CID_V2)
        try {
            val ref = PieceRef(pieceCid = cid, size = payload.size.toLong(), providerServiceUrls = listOf(spUrl(spA)))
            assertThrows(PieceIntegrityMismatchException::class.java) {
                runBlocking { cache.get(ref) }
            }
            assertFalse(cache.exists(cid))
            assertNoTempArtifacts()
        } finally {
            cache.close()
        }
    }

    @Test
    fun `transform failure prevents installation and cleans up temporary files`() = runBlocking {
        val payload = ByteArray(256) { it.toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        spA.enqueue(MockResponse().setResponseCode(200).setBody(Buffer().write(payload)))

        val badTransform = PieceTransform { _, _, _ -> throw IllegalStateException("decryption MAC failed") }

        val cache = makeCache()
        try {
            val ref = PieceRef(pieceCid = cid, size = payload.size.toLong(), providerServiceUrls = listOf(spUrl(spA)))
            assertThrows(IllegalStateException::class.java) {
                runBlocking { cache.get(ref, badTransform) }
            }
            assertFalse(cache.exists(cid))
            assertNoTempArtifacts()
        } finally {
            cache.close()
        }
    }

    @Test
    fun `CDN fallback policy skips CDN when SP succeeds, uses verified CDN on SP failure`() = runBlocking {
        val payload = ByteArray(300) { (it xor 0x3C).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)

        FilBeamEndpoints.baseUrlForTest(spUrl(cdn))
        // Case 1: SP succeeds -> CDN (FALLBACK_ONLY) must receive 0 requests.
        spA.enqueue(MockResponse().setResponseCode(200).setBody(Buffer().write(payload)))
        val cache = makeCache(cdnPolicy = CdnPolicy.FALLBACK_ONLY)
        try {
            val ref1 = PieceRef(
                pieceCid = cid,
                size = payload.size.toLong(),
                providerServiceUrls = listOf(spUrl(spA)),
                walletAddress = "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed",
                cdnEnabled = true,
            )
            assertArrayEquals(payload, cache.get(ref1))
            assertEquals("Healthy SP must not touch metered CDN under FALLBACK_ONLY", 0, cdn.requestCount)

            // Evict and test Case 2: SP 500s -> CDN fallback serves valid bytes and is verified.
            cache.remove(cid)
            spA.enqueue(MockResponse().setResponseCode(500))
            cdn.enqueue(MockResponse().setResponseCode(200).setBody(Buffer().write(payload)))
            assertArrayEquals(payload, cache.get(ref1))
            assertEquals(1, cdn.requestCount)

            // Evict and test Case 3: SP 500s and CDN returns corrupted bytes -> verification STILL rejects!
            cache.remove(cid)
            val corrupt = payload.copyOf().also { it[10] = (it[10].toInt() xor 0xFF).toByte() }
            spA.enqueue(MockResponse().setResponseCode(500))
            cdn.enqueue(MockResponse().setResponseCode(200).setBody(Buffer().write(corrupt)))
            assertThrows(PieceIntegrityMismatchException::class.java) {
                runBlocking { cache.get(ref1) }
            }
            assertFalse(cache.exists(cid))
        } finally {
            cache.close()
        }
    }

    // ================================================================== 2. Shared-Transfer Lifecycle

    @Test
    fun `cancelling background consumer does not abort or restart attached foreground consumer`() = runBlocking {
        val payload = ByteArray(512) { it.toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        val serverReceivedRequest = CompletableDeferred<Unit>()
        val allowBody = CountDownLatch(1)

        spA.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                serverReceivedRequest.complete(Unit)
                allowBody.await(5, TimeUnit.SECONDS)
                return MockResponse().setResponseCode(200).setBody(Buffer().write(payload))
            }
        }

        val cache = makeCache()
        try {
            val ref = PieceRef(pieceCid = cid, size = payload.size.toLong(), providerServiceUrls = listOf(spUrl(spA)))

            val bgJob = launch(Dispatchers.IO) { cache.fetch(ref) }
            serverReceivedRequest.await()

            val fgDeferred = async(Dispatchers.IO) { cache.get(ref) }
            delay(40) // Ensure foreground consumer is attached to the same InflightTransfer.

            // Cancel background consumer while transfer is in-flight!
            bgJob.cancelAndJoin()

            // Release server response: foreground consumer must complete from the SAME single request.
            allowBody.countDown()
            assertArrayEquals(payload, fgDeferred.await())
            assertEquals("Must not issue a second HTTP request when first consumer cancels", 1, spA.requestCount)
            assertTrue(cache.exists(cid))
            assertNoTempArtifacts()
        } finally {
            allowBody.countDown()
            cache.close()
        }
    }

    @Test
    fun `cancelling one of two foreground consumers leaves the other running`() = runBlocking {
        val payload = ByteArray(512) { (it * 3).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        val started = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)

        spA.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                started.complete(Unit)
                release.await(5, TimeUnit.SECONDS)
                return MockResponse().setResponseCode(200).setBody(Buffer().write(payload))
            }
        }

        val cache = makeCache()
        try {
            val ref = PieceRef(pieceCid = cid, size = payload.size.toLong(), providerServiceUrls = listOf(spUrl(spA)))
            val fg1 = async(Dispatchers.IO) { cache.get(ref) }
            started.await()
            val fg2 = async(Dispatchers.IO) { cache.get(ref) }
            delay(40)

            fg1.cancelAndJoin()
            release.countDown()

            assertArrayEquals(payload, fg2.await())
            assertEquals(1, spA.requestCount)
            assertNoTempArtifacts()
        } finally {
            release.countDown()
            cache.close()
        }
    }

    @Test
    fun `cancelling the final consumer cancels the underlying retrieval and cleans up temp files`() = runBlocking {
        val payload = ByteArray(512) { 1 }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        val retrievalEntered = CompletableDeferred<Unit>()
        val retrievalCancelled = CompletableDeferred<Boolean>()

        val slowRetriever = object : Retriever {
            override suspend fun fetch(ref: PieceRef): ByteArray {
                error("fetchTo should be called")
            }

            override suspend fun fetchTo(ref: PieceRef, target: File, control: TransferControl) {
                retrievalEntered.complete(Unit)
                try {
                    delay(30_000)
                } catch (ce: CancellationException) {
                    retrievalCancelled.complete(true)
                    throw ce
                }
            }
        }

        val cache = makeCache(retriever = slowRetriever)
        try {
            val ref = PieceRef(pieceCid = cid, size = payload.size.toLong(), providerServiceUrls = emptyList())
            val c1 = launch(Dispatchers.IO) { cache.get(ref) }
            retrievalEntered.await()
            val c2 = launch(Dispatchers.IO) { cache.fetch(ref) }
            delay(30)

            c1.cancelAndJoin()
            assertFalse("Transfer must still run while c2 remains", retrievalCancelled.isCompleted)

            c2.cancelAndJoin()
            assertTrue("Transfer must cancel when final consumer cancels", retrievalCancelled.await())
            assertFalse(cache.exists(cid))
            assertNoTempArtifacts()
        } finally {
            cache.close()
        }
    }

    @Test
    fun `foreground attachment promotes queued background transfer into reserved foreground capacity`() = runBlocking {
        val blockerPayload = ByteArray(256) { 0x11 }
        val blockerCid = PieceCidVerifier.computePieceCidV2(blockerPayload)
        val targetPayload = ByteArray(256) { 0x22 }
        val targetCid = PieceCidVerifier.computePieceCidV2(targetPayload)

        val blockerStarted = CompletableDeferred<Unit>()
        val releaseBlocker = CompletableDeferred<Unit>()
        val targetFetchCalls = AtomicInteger(0)

        // maxGlobalStreams = 2, reservedForegroundStreams = 1 -> BACKGROUND gets only 1 permit!
        val scheduler = TransferScheduler(maxGlobalStreams = 2, reservedForegroundStreams = 1)
        val customRetriever = object : Retriever {
            override suspend fun fetch(ref: PieceRef): ByteArray = error("unused")

            override suspend fun fetchTo(ref: PieceRef, target: File, control: TransferControl) {
                scheduler.withPermit(control) {
                    when (ref.pieceCid) {
                        blockerCid -> {
                            blockerStarted.complete(Unit)
                            releaseBlocker.await()
                            target.writeBytes(blockerPayload)
                        }
                        targetCid -> {
                            targetFetchCalls.incrementAndGet()
                            target.writeBytes(targetPayload)
                        }
                    }
                }
            }
        }

        val cache = makeCache(
            maxGlobalStreams = 2,
            reservedForegroundStreams = 1,
            retriever = customRetriever,
        )
        try {
            val blockerRef = PieceRef(pieceCid = blockerCid, size = blockerPayload.size.toLong(), providerServiceUrls = emptyList())
            val targetRef = PieceRef(pieceCid = targetCid, size = targetPayload.size.toLong(), providerServiceUrls = emptyList())

            // 1. Occupy the single BACKGROUND slot with blockerRef.
            val bgBlocker = launch(Dispatchers.IO) { cache.fetch(blockerRef) }
            blockerStarted.await()

            // 2. Start targetRef as BACKGROUND fetch -> must wait behind blockerRef because 0 background slots remain.
            val bgTarget = launch(Dispatchers.IO) { cache.fetch(targetRef) }
            delay(60)
            assertEquals("Background target must still be queued", 0, targetFetchCalls.get())

            // 3. Foreground caller attaches to targetRef -> promotes existing transfer to FOREGROUND,
            //    unlocking the reserved foreground slot WITHOUT releasing blockerRef!
            val fgResult = async(Dispatchers.IO) { cache.get(targetRef) }
            assertArrayEquals(targetPayload, fgResult.await())
            bgTarget.join()
            assertEquals("Must execute exactly one shared retrieval for targetRef", 1, targetFetchCalls.get())

            releaseBlocker.complete(Unit)
            bgBlocker.join()
        } finally {
            releaseBlocker.complete(Unit)
            cache.close()
        }
    }

    @Test
    fun `closing cache cancels active owned transfers`() = runBlocking {
        val payload = ByteArray(256) { 7 }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        val started = CompletableDeferred<Unit>()
        val cancelled = CompletableDeferred<Boolean>()

        val hangingRetriever = object : Retriever {
            override suspend fun fetch(ref: PieceRef): ByteArray = error("unused")
            override suspend fun fetchTo(ref: PieceRef, target: File, control: TransferControl) {
                started.complete(Unit)
                try {
                    delay(60_000)
                } catch (ce: CancellationException) {
                    cancelled.complete(true)
                    throw ce
                }
            }
        }

        val cache = makeCache(retriever = hangingRetriever)
        val ref = PieceRef(pieceCid = cid, size = payload.size.toLong(), providerServiceUrls = emptyList())
        val job = async(Dispatchers.IO) { runCatching { cache.get(ref) } }
        started.await()

        cache.close()
        assertTrue(cancelled.await())
        assertTrue(job.await().isFailure)
        assertNoTempArtifacts()
    }

    @Test
    fun `completion and cancellation racing with new subscribers never causes stale removal or duplicate fetches`() = runBlocking {
        val payload = ByteArray(384) { (it * 5).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        val fetchCount = AtomicInteger(0)

        val fastRetriever = object : Retriever {
            override suspend fun fetch(ref: PieceRef): ByteArray = error("unused")
            override suspend fun fetchTo(ref: PieceRef, target: File, control: TransferControl) {
                fetchCount.incrementAndGet()
                delay(5)
                target.writeBytes(payload)
            }
        }

        val cache = makeCache(retriever = fastRetriever)
        try {
            val ref = PieceRef(pieceCid = cid, size = payload.size.toLong(), providerServiceUrls = emptyList())

            // Stress race: 16 concurrent callers while an earlier wave is completing or cancelling.
            repeat(15) {
                cache.remove(cid)
                fetchCount.set(0)
                val first = launch(Dispatchers.Default) { cache.fetch(ref) }
                delay(2)
                first.cancel() // May cancel right before or right as waves of new subscribers arrive!

                val results = (1..12).map {
                    async(Dispatchers.Default) { cache.get(ref) }
                }.map { it.await() }

                results.forEach { assertArrayEquals(payload, it) }
                // At most 1 fetch if `first` already installed or survived, or 1 replacement fetch if `first` aborted before Wave 2 attached — never N parallel fetches for Wave 2!
                assertTrue("Expected <= 2 fetches across cancellation boundary, got ${fetchCount.get()}", fetchCount.get() in 1..2)
            }
            assertNoTempArtifacts()
        } finally {
            cache.close()
        }
    }
}
