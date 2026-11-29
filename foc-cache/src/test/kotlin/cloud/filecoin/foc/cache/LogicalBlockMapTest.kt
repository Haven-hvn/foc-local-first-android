package cloud.filecoin.foc.cache

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File
import java.io.RandomAccessFile
import java.nio.file.Files
import kotlin.random.Random

class LogicalBlockMapTest {

    private lateinit var tmpDir: File

    @Before
    fun setUp() {
        tmpDir = Files.createTempDirectory("foc-blockmap").toFile()
    }

    @After
    fun tearDown() {
        tmpDir.deleteRecursively()
    }

    @Test
    fun `out-of-order concurrent subtree commits reconstruct exact PieceCIDv2 root across sizes`() = runBlocking {
        // logicalBlockShift = 4 -> 127 * 16 = 2,032 bytes per block (exact height-6 Fr32 subtree)
        val shift = 4
        val blockBytes = 127 * (1 shl shift)
        val rng = Random(0xF11EC01L)

        val testSizes = listOf(
            1,                          // tiny 1-byte piece (< block subtree height)
            500,                        // sub-block piece (< block subtree height)
            blockBytes,                 // exact 1-block boundary
            blockBytes + 1,             // 2 blocks with 1-byte tail
            blockBytes * 2,             // exact 2-block power-of-2
            blockBytes * 2 + 777,       // 3 blocks (odd block count + Fr32 tail padding)
            blockBytes * 4 + 127,       // 5 blocks (non-power-of-2 + exact 1-quad tail)
            blockBytes * 8,             // exact 8 blocks
        )

        for (size in testSizes) {
            val payload = rng.nextBytes(size)
            val cid = PieceCidVerifier.computePieceCidV2(payload)
            val parsed = PieceCidVerifier.parsePieceCidV2(cid)

            val map = LogicalBlockMap(
                totalBytes = payload.size.toLong(),
                logicalBlockShift = shift,
                pieceTreeHeight = parsed.treeHeight,
                computeSubtreeHashes = true,
            )

            val outFile = File(tmpDir, "assembled-$size.bin")
            val providers = listOf("https://sp1.example", "https://sp2.example", "https://sp3.example")

            RandomAccessFile(outFile, "rw").use { raf ->
                val channel = raf.channel
                val indices = (0 until map.blockCount).shuffled(rng)
                indices.mapIndexed { workerIdx, blockIdx ->
                    async(Dispatchers.Default) {
                        val off = map.blockOffset(blockIdx).toInt()
                        val len = map.blockLength(blockIdx)
                        val slice = payload.copyOfRange(off, off + len)
                        val provider = providers[blockIdx % providers.size]
                        assertTrue(
                            map.tryCommitBlock(
                                channel = channel,
                                blockIndex = blockIdx,
                                data = slice,
                                offset = 0,
                                length = len,
                                workerId = workerIdx + 1,
                                providerUrl = provider,
                            ),
                        )
                    }
                }.awaitAll()
            }

            assertTrue(map.allCommitted())
            assertEquals(payload.size.toLong(), map.committedBytes())
            assertEquals(0L, map.duplicateBytes())
            assertArrayEquals("Disk assembly mismatch for size=$size", payload, outFile.readBytes())

            val reconstructedRoot = map.reconstructPieceRoot(parsed.treeHeight)
            assertArrayEquals(
                "Inline subtree root mismatch vs streaming PieceCidVerifier for size=$size",
                parsed.expectedRoot,
                reconstructedRoot,
            )
        }
    }

    @Test
    fun `concurrent hedge race commits block once and accounts duplicate bytes accurately`() = runBlocking {
        val shift = 3 // 127 * 8 = 1,016 bytes per block
        val blockBytes = 127 * (1 shl shift)
        val payload = ByteArray(blockBytes * 2) { (it * 13 and 0xFF).toByte() }
        val parsed = PieceCidVerifier.parsePieceCidV2(PieceCidVerifier.computePieceCidV2(payload))

        val map = LogicalBlockMap(
            totalBytes = payload.size.toLong(),
            logicalBlockShift = shift,
            pieceTreeHeight = parsed.treeHeight,
            computeSubtreeHashes = true,
        )

        val outFile = File(tmpDir, "race.bin")
        RandomAccessFile(outFile, "rw").use { raf ->
            val channel = raf.channel
            // Commit block 0 normally
            assertTrue(map.tryCommitBlock(channel, 0, payload, 0, blockBytes, 1, "https://sp0.example"))

            // Race 8 workers simultaneously on block 1!
            val block1Slice = payload.copyOfRange(blockBytes, blockBytes * 2)
            val outcomes = (1..8).map { w ->
                async(Dispatchers.Default) {
                    map.tryCommitBlock(channel, 1, block1Slice, 0, blockBytes, w, "https://sp$w.example")
                }
            }.awaitAll()

            assertEquals("Exactly one racing worker may commit block 1", 1, outcomes.count { it })
            assertEquals(7, outcomes.count { !it })
        }

        assertTrue(map.allCommitted())
        assertEquals(payload.size.toLong(), map.committedBytes())
        assertEquals((7 * blockBytes).toLong(), map.duplicateBytes())
        assertArrayEquals(parsed.expectedRoot, map.reconstructPieceRoot(parsed.treeHeight))
    }

    @Test
    fun `suffix transfer hands off unstarted blocks atomically without leaving unclaimed gap`() {
        val map = LogicalBlockMap(
            totalBytes = 127L * 16L * 6L,
            logicalBlockShift = 4,
            computeSubtreeHashes = false,
        )
        val initial = map.claimUnclaimedRun(workerId = 1, providerUrl = "https://sp1.example", maxBlocks = 6)
        assertEquals(0..5, initial)
        assertEquals(false, map.hasUnclaimedBlocks())

        val transferred = map.transferSuffix(
            fromWorkerId = 1,
            toWorkerId = 2,
            toProviderUrl = "https://sp2.example",
            splitBlock = 3,
            endBlockExclusive = 6,
        )
        assertNotNull(transferred)
        assertEquals(3..5, transferred)
        assertEquals(false, map.hasUnclaimedBlocks())

        for (b in 0..2) {
            val st = map.stateOf(b) as LogicalBlockMap.BlockState.InFlight
            assertEquals(1, st.workerId)
        }
        for (b in 3..5) {
            val st = map.stateOf(b) as LogicalBlockMap.BlockState.InFlight
            assertEquals(2, st.workerId)
        }
    }
}
