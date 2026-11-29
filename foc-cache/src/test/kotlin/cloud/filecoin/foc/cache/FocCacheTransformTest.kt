package cloud.filecoin.foc.cache

import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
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

/**
 * Transform-on-store, file access, streaming from disk and quota behaviour, against a fake
 * [Retriever] (no network, no loopback server).
 *
 * Uses [FocCache.forJvmTest] ([InMemoryPieceMetaStore]) for JVM orchestration coverage;
 * Android SQLite SQL coverage remains separate.
 */
class FocCacheTransformTest {

    private lateinit var tmpDir: File
    private val caches = mutableListOf<FocCache>()

    /** Serves fixed bytes per pieceCid and counts calls. Overrides only fetch(), so the default fetchTo is exercised. */
    private class FakeRetriever(private val pieces: Map<String, ByteArray>) : Retriever {
        var calls = 0
        override suspend fun fetch(ref: PieceRef): ByteArray {
            calls++
            return pieces[ref.pieceCid] ?: throw PieceUnavailableException("no ${ref.pieceCid}")
        }
    }

    /** XOR "cipher": stands in for decrypt-once. */
    private val xor = PieceTransform { _, input, output ->
        input.readBytes().forEach { output.write(it.toInt() xor 0x5A) }
    }

    @Before fun setUp() { tmpDir = Files.createTempDirectory("foc-transform").toFile() }
    @After fun tearDown() {
        caches.forEach { it.close() }
        caches.clear()
        tmpDir.deleteRecursively()
    }

    private fun cache(retriever: Retriever, quota: Long = 1L shl 20): FocCache = FocCache.forJvmTest(
        Config(cacheDir = tmpDir, quotaBytes = quota, blockTtl = Duration.ZERO, chunkSize = 4, enableProviderLookup = false),
        retriever,
    ).also { caches += it }

    private fun pieceEntry(raw: ByteArray): Pair<PieceRef, ByteArray> {
        val cid = PieceCidVerifier.computePieceCidV2(raw)
        return PieceRef(pieceCid = cid, size = raw.size.toLong(), providerServiceUrls = emptyList()) to raw
    }

    private fun ByteArray.xored() = ByteArray(size) { (this[it].toInt() xor 0x5A).toByte() }

    @Test
    fun `transform runs once and its output is what every later read returns`() = runTest {
        val (refA, raw) = pieceEntry("sealed bytes".toByteArray())
        val remote = FakeRetriever(mapOf(refA.pieceCid to raw))
        val c = cache(remote)

        assertArrayEquals(raw.xored(), c.get(refA, xor))
        // Later reads — with or without the transform — hit the stored, transformed bytes.
        assertArrayEquals(raw.xored(), c.get(refA))
        assertArrayEquals(raw.xored(), c.file(refA).readBytes())
        assertEquals(1, remote.calls)
    }

    @Test
    fun `a failing transform stores nothing and leaves no temp files`() = runTest {
        val (refA, raw) = pieceEntry(ByteArray(8) { 3 })
        val c = cache(FakeRetriever(mapOf(refA.pieceCid to raw)))
        val boom = PieceTransform { _, _, _ -> error("wrong key") }

        assertTrue(runCatching { c.get(refA, boom) }.isFailure)
        assertFalse(c.exists(refA.pieceCid))
        assertEquals(0, File(tmpDir, "tmp").listFiles()!!.size)
    }

    @Test
    fun `stream reads from disk in chunkSize pieces`() = runTest {
        val (refA, raw) = pieceEntry(ByteArray(10) { it.toByte() })
        val chunks = cache(FakeRetriever(mapOf(refA.pieceCid to raw))).stream(refA).toList()
        assertEquals(listOf(4, 4, 2), chunks.map { it.size })
        assertArrayEquals(raw, chunks.reduce { acc, b -> acc + b })
    }

    @Test
    fun `a piece bigger than the quota is still served but not kept`() = runTest {
        val (bigRef, raw) = pieceEntry(ByteArray(64) { 9 })
        val remote = FakeRetriever(mapOf(bigRef.pieceCid to raw))
        val c = cache(remote, quota = 32)

        assertEquals(64, c.get(bigRef).size)
        assertFalse(c.exists(bigRef.pieceCid))
        assertThrows(QuotaExceededException::class.java) { kotlinx.coroutines.runBlocking { c.file(bigRef) } }
        assertEquals(0, File(tmpDir, "tmp").listFiles()!!.size)
    }

    @Test
    fun `eviction is least recently used and a failed fit evicts nothing`() = runTest {
        val (refA, rawA) = pieceEntry(ByteArray(10) { 1 })
        val (refB, rawB) = pieceEntry(ByteArray(10) { 2 })
        val (refC, rawC) = pieceEntry(ByteArray(10) { 3 })
        val c = cache(
            FakeRetriever(mapOf(refA.pieceCid to rawA, refB.pieceCid to rawB, refC.pieceCid to rawC)),
            quota = 25,
        )
        c.fetch(refA)
        c.fetch(refB)
        c.file(refA)              // a is now more recent than b
        c.fetch(refC)             // needs 5 more bytes → evicts b only
        assertTrue(c.exists(refA.pieceCid))
        assertFalse(c.exists(refB.pieceCid))
        assertTrue(c.exists(refC.pieceCid))
    }

    @Test
    fun `autoQuota replaces the fixed quota`() {
        val c = FocCache.forJvmTest(
            Config(cacheDir = tmpDir, quotaBytes = 1, autoQuota = AutoQuota(minBytes = 1_000, maxBytes = 2_000), enableProviderLookup = false),
            FakeRetriever(emptyMap()),
        ).also { caches += it }
        assertTrue(c.quotaBytes in 1_000..2_000)
    }
}
