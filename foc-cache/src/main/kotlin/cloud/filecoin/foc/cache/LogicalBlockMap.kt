package cloud.filecoin.foc.cache

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReferenceArray

/**
 * Thread-safe, Fr32-subtree-aligned logical block map and atomic positional writer for a
 * single multi-source piece download.
 *
 * ### Invariants
 * 1. Each logical block has size `127 * 2^logicalBlockShift` bytes (except possibly a shorter
 *    final block), corresponding to an exact binary Merkle subtree of height `logicalBlockShift + 2`
 *    in FRC-0069 `fr32-sha256-trunc254-padbintree`.
 * 2. Every block transitions through `Unclaimed / InFlight -> Committing -> Committed` via atomic
 *    CAS so **at most one worker** ever writes a given block's offset range on [FileChannel].
 *    Overlapping bytes from suffix splits or tail hedges are dropped in memory and counted in
 *    [duplicateBytes].
 * 3. Blocks in `Committed` state have been written to disk with inline subtree hashes, but the
 *    file is NEVER treated as authenticated until [reconstructPieceRoot] matches the expected
 *    `PieceCIDv2` root across all [blockCount] blocks.
 */
internal class LogicalBlockMap(
    val totalBytes: Long,
    val logicalBlockShift: Int = 13,
    val pieceTreeHeight: Int? = null,
    val computeSubtreeHashes: Boolean = pieceTreeHeight != null,
) {
    init {
        require(totalBytes > 0L) { "totalBytes ($totalBytes) must be > 0" }
        require(logicalBlockShift in 0..14) { "logicalBlockShift ($logicalBlockShift) must be in 0..14" }
        if (computeSubtreeHashes) {
            require(pieceTreeHeight != null && pieceTreeHeight >= 2) {
                "pieceTreeHeight must be >= 2 when computeSubtreeHashes is enabled"
            }
        }
    }

    val blockSize: Int = PieceCidVerifier.IN_BYTES_PER_QUAD * (1 shl logicalBlockShift)
    val blockCount: Int = ((totalBytes + blockSize.toLong() - 1L) / blockSize.toLong()).toInt()

    /**
     * Subtree height computed per logical block:
     *  - When `blockCount == 1` and the piece itself is smaller than one full logical block's
     *    capacity (`pieceTreeHeight < logicalBlockShift + 2`), hash directly to `pieceTreeHeight`.
     *  - Otherwise (`blockCount >= 2` always implies `pieceTreeHeight > logicalBlockShift + 2`),
     *    each block hashes to height `logicalBlockShift + 2` and [reconstructPieceRoot] folds
     *    those block roots up to `pieceTreeHeight`.
     */
    val effectiveSubtreeHeight: Int = run {
        val naturalHeight = logicalBlockShift + 2
        if (pieceTreeHeight != null && blockCount == 1 && pieceTreeHeight < naturalHeight) {
            pieceTreeHeight
        } else {
            if (computeSubtreeHashes && pieceTreeHeight != null) {
                require(pieceTreeHeight >= naturalHeight) {
                    "pieceTreeHeight ($pieceTreeHeight) < block subtree height ($naturalHeight) for multi-block piece ($blockCount blocks)"
                }
            }
            naturalHeight
        }
    }

    internal sealed interface BlockState {
        data object Unclaimed : BlockState
        data class InFlight(val workerId: Int, val providerUrl: String, val claimedAtMs: Long) : BlockState
        data class Committing(val workerId: Int, val providerUrl: String) : BlockState
        class Committed(val providerUrl: String, val subtreeHash: ByteArray?) : BlockState
    }

    private val states = AtomicReferenceArray<BlockState>(blockCount).apply {
        for (i in 0 until blockCount) {
            set(i, BlockState.Unclaimed)
        }
    }

    private val claimLock = Any()
    private val committedBlocksCounter = AtomicInteger(0)
    private val committedBytesCounter = AtomicLong(0L)
    private val duplicateBytesCounter = AtomicLong(0L)

    fun blockOffset(blockIndex: Int): Long {
        require(blockIndex in 0 until blockCount) { "blockIndex $blockIndex out of 0 until $blockCount" }
        return blockIndex.toLong() * blockSize.toLong()
    }

    fun blockLength(blockIndex: Int): Int {
        require(blockIndex in 0 until blockCount) { "blockIndex $blockIndex out of 0 until $blockCount" }
        return if (blockIndex < blockCount - 1) {
            blockSize
        } else {
            (totalBytes - blockOffset(blockIndex)).toInt()
        }
    }

    /** Inclusive HTTP `Range` byte bounds `(startByte, endByteInclusive)` for `[startBlock, endBlockExclusive)`. */
    fun byteRangeForBlocks(startBlock: Int, endBlockExclusive: Int): Pair<Long, Long> {
        require(startBlock in 0 until blockCount && endBlockExclusive in (startBlock + 1)..blockCount) {
            "Invalid block range [$startBlock, $endBlockExclusive) for blockCount=$blockCount"
        }
        val startByte = blockOffset(startBlock)
        val lastBlock = endBlockExclusive - 1
        val endByteInclusive = blockOffset(lastBlock) + blockLength(lastBlock).toLong() - 1L
        return startByte to endByteInclusive
    }

    fun bytesInBlockRange(startBlock: Int, endBlockExclusive: Int): Long {
        if (endBlockExclusive <= startBlock) return 0L
        val (startByte, endByteInclusive) = byteRangeForBlocks(startBlock, endBlockExclusive)
        return endByteInclusive - startByte + 1L
    }

    fun isCommitted(blockIndex: Int): Boolean = states.get(blockIndex) is BlockState.Committed

    fun stateOf(blockIndex: Int): BlockState = states.get(blockIndex)

    fun allCommitted(): Boolean = committedBlocksCounter.get() == blockCount

    fun committedBlocks(): Int = committedBlocksCounter.get()

    fun remainingBlocks(): Int = (blockCount - committedBlocksCounter.get()).coerceAtLeast(0)

    fun committedBytes(): Long = committedBytesCounter.get()

    /** Bytes in the committed run starting at block 0: `[0, return)` is fully on disk. */
    fun contiguousCommittedPrefixBytes(): Long {
        var prefix = 0L
        for (i in 0 until blockCount) {
            if (!isCommitted(i)) break
            prefix += blockLength(i).toLong()
        }
        return prefix
    }

    fun duplicateBytes(): Long = duplicateBytesCounter.get()

    fun hasUnclaimedBlocks(): Boolean {
        for (i in 0 until blockCount) {
            if (states.get(i) === BlockState.Unclaimed) return true
        }
        return false
    }

    fun byteToBlock(byteOffset: Long): Int {
        require(byteOffset in 0 until totalBytes) { "byteOffset $byteOffset out of 0 until $totalBytes" }
        return (byteOffset / blockSize.toLong()).toInt()
    }

    /** True iff every block overlapping `[byteOffset, byteOffset + length)` is in `Committed` state. */
    fun isByteRangeCommitted(byteOffset: Long, length: Int): Boolean {
        if (length == 0) return byteOffset in 0..totalBytes
        if (byteOffset < 0L || length < 0 || byteOffset + length.toLong() > totalBytes) return false
        val first = byteToBlock(byteOffset)
        val last = byteToBlock(byteOffset + length.toLong() - 1L)
        for (b in first..last) {
            if (!isCommitted(b)) return false
        }
        return true
    }

    /**
     * Atomically claims the first contiguous `Unclaimed` block run of up to [maxBlocks] blocks
     * starting from [startFromBlock] (wrapping around `[0, startFromBlock)` if [wrapAround] is true)
     * for [workerId], returning `[startBlock, endBlockExclusive)` as an `IntRange`, or `null` if none.
     */
    fun claimUnclaimedRun(
        workerId: Int,
        providerUrl: String,
        maxBlocks: Int = blockCount,
        nowMs: Long = System.currentTimeMillis(),
        startFromBlock: Int = 0,
        wrapAround: Boolean = true,
    ): IntRange? = synchronized(claimLock) {
        val cap = maxBlocks.coerceAtLeast(1)
        val origin = startFromBlock.coerceIn(0, (blockCount - 1).coerceAtLeast(0))
        var start = -1
        for (i in origin until blockCount) {
            if (states.get(i) === BlockState.Unclaimed) {
                start = i
                break
            }
        }
        if (start < 0 && wrapAround) {
            for (i in 0 until origin) {
                if (states.get(i) === BlockState.Unclaimed) {
                    start = i
                    break
                }
            }
        }
        if (start < 0) return null

        val claimState = BlockState.InFlight(workerId, providerUrl, nowMs)
        states.set(start, claimState)
        var endExclusive = start + 1
        while (endExclusive < blockCount && endExclusive - start < cap) {
            if (states.get(endExclusive) === BlockState.Unclaimed) {
                states.set(endExclusive, claimState)
                endExclusive++
            } else {
                break
            }
        }
        start until endExclusive
    }

    /**
     * Atomically transfers unstarted blocks `[splitBlock, endBlockExclusive)` from [fromWorkerId]
     * to [toWorkerId] during suffix splitting so no third worker sees an unclaimed gap.
     */
    fun transferSuffix(
        fromWorkerId: Int,
        toWorkerId: Int,
        toProviderUrl: String,
        splitBlock: Int,
        endBlockExclusive: Int,
        nowMs: Long = System.currentTimeMillis(),
    ): IntRange? = synchronized(claimLock) {
        if (splitBlock >= endBlockExclusive) return null
        var actualStart = -1
        var actualEndExclusive = splitBlock
        val newState = BlockState.InFlight(toWorkerId, toProviderUrl, nowMs)
        for (i in splitBlock until endBlockExclusive.coerceAtMost(blockCount)) {
            val cur = states.get(i)
            val transferable = cur === BlockState.Unclaimed ||
                (cur is BlockState.InFlight && cur.workerId == fromWorkerId)
            if (transferable) {
                if (actualStart < 0) actualStart = i
                states.set(i, newState)
                actualEndExclusive = i + 1
            } else if (actualStart >= 0) {
                break
            }
        }
        if (actualStart < 0) null else (actualStart until actualEndExclusive)
    }

    /** Release any still-`InFlight` blocks owned by [workerId] back to `Unclaimed` on failure/abort. */
    fun releaseWorkerBlocks(
        workerId: Int,
        fromBlock: Int = 0,
        toBlockExclusive: Int = blockCount,
    ) = synchronized(claimLock) {
        val start = fromBlock.coerceAtLeast(0)
        val end = toBlockExclusive.coerceAtMost(blockCount)
        for (i in start until end) {
            val cur = states.get(i)
            if (cur is BlockState.InFlight && cur.workerId == workerId) {
                states.set(i, BlockState.Unclaimed)
            }
        }
    }

    /**
     * Hashes [data] inline (outside locks), claims exclusive commit ownership for [blockIndex],
     * writes the block positionally via [channel], and marks it `Committed`.
     *
     * Returns `true` if this worker committed the block, or `false` if another worker beat it
     * (in which case disk is untouched and [length] is added to [duplicateBytes]).
     */
    @Throws(IOException::class)
    fun tryCommitBlock(
        channel: FileChannel,
        blockIndex: Int,
        data: ByteArray,
        offset: Int,
        length: Int,
        workerId: Int,
        providerUrl: String,
    ): Boolean {
        val expectedLen = blockLength(blockIndex)
        require(length == expectedLen) {
            "Block $blockIndex length mismatch: got $length, expected $expectedLen"
        }

        // Fast-path check before spending SHA-256 CPU on an already-committed overlap block.
        val initial = states.get(blockIndex)
        if (initial is BlockState.Committed || initial is BlockState.Committing) {
            duplicateBytesCounter.addAndGet(length.toLong())
            return false
        }

        val subtreeHash = if (computeSubtreeHashes) {
            PieceCidVerifier.computeAlignedSubtreeRoot(data, offset, length, effectiveSubtreeHeight)
        } else {
            null
        }

        val committing = BlockState.Committing(workerId, providerUrl)
        while (true) {
            val cur = states.get(blockIndex)
            if (cur is BlockState.Committed || cur is BlockState.Committing) {
                duplicateBytesCounter.addAndGet(length.toLong())
                return false
            }
            if (states.compareAndSet(blockIndex, cur, committing)) {
                break
            }
        }

        try {
            writeAllPositional(channel, ByteBuffer.wrap(data, offset, length), blockOffset(blockIndex))
        } catch (ioe: IOException) {
            states.set(blockIndex, BlockState.Unclaimed)
            throw ioe
        }

        states.set(blockIndex, BlockState.Committed(providerUrl, subtreeHash))
        committedBytesCounter.addAndGet(length.toLong())
        committedBlocksCounter.incrementAndGet()
        return true
    }

    /** Record wasted in-flight bytes dropped mid-block when an overlapping/cancelled stream stops. */
    fun recordDroppedPartialBytes(bytes: Long) {
        if (bytes > 0L) {
            duplicateBytesCounter.addAndGet(bytes)
        }
    }

    fun distinctContributors(): Set<String> {
        val out = LinkedHashSet<String>()
        for (i in 0 until blockCount) {
            val s = states.get(i)
            if (s is BlockState.Committed) {
                out += s.providerUrl
            }
        }
        return out
    }

    fun blocksByProvider(): Map<String, List<Int>> {
        val out = LinkedHashMap<String, MutableList<Int>>()
        for (i in 0 until blockCount) {
            val s = states.get(i)
            if (s is BlockState.Committed) {
                out.getOrPut(s.providerUrl) { ArrayList() }.add(i)
            }
        }
        return out
    }

    /**
     * Reconstructs the full FRC-0069 `fr32-sha256-trunc254-padbintree` piece Merkle root from
     * the inline per-block subtree hashes without re-reading the file from disk.
     */
    fun reconstructPieceRoot(
        expectedTreeHeight: Int = requireNotNull(pieceTreeHeight) { "pieceTreeHeight was not configured" },
    ): ByteArray {
        check(computeSubtreeHashes) { "Subtree hashes were not computed on this LogicalBlockMap" }
        require(expectedTreeHeight >= effectiveSubtreeHeight) {
            "expectedTreeHeight ($expectedTreeHeight) < effectiveSubtreeHeight ($effectiveSubtreeHeight)"
        }

        var levelNodes = ArrayList<ByteArray>(blockCount)
        for (i in 0 until blockCount) {
            val committed = states.get(i) as? BlockState.Committed
                ?: error("Cannot reconstruct piece root: block $i is not Committed (${states.get(i)})")
            levelNodes.add(requireNotNull(committed.subtreeHash) { "Missing subtreeHash on block $i" })
        }

        var h = effectiveSubtreeHeight
        while (h < expectedTreeHeight) {
            val next = ArrayList<ByteArray>((levelNodes.size + 1) / 2)
            var i = 0
            while (i < levelNodes.size) {
                val left = levelNodes[i]
                val right = if (i + 1 < levelNodes.size) {
                    levelNodes[i + 1]
                } else {
                    PieceCidVerifier.zeroTreeHash(h)
                }
                next.add(PieceCidVerifier.hashPair(left, right))
                i += 2
            }
            levelNodes = next
            h++
        }
        return levelNodes.single()
    }

    private fun writeAllPositional(channel: FileChannel, buffer: ByteBuffer, startOffset: Long) {
        var pos = startOffset
        while (buffer.hasRemaining()) {
            val written = channel.write(buffer, pos)
            if (written < 0) {
                throw IOException("Unexpected FileChannel.write result: $written at offset $pos")
            }
            pos += written.toLong()
        }
    }
}
