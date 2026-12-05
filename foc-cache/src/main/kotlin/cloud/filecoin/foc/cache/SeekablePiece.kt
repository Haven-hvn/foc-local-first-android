package cloud.filecoin.foc.cache

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import java.io.Closeable
import java.io.File
import java.io.IOException
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * Random-access handle over a piece that is either already cached locally or actively
 * downloading across multiple storage providers via [FocCache].
 *
 * Unlike [FocCache.streamLive], which only exposes a linear prefix `[0, contiguousPrefixBytes)`,
 * [SeekablePiece] allows media extractors (e.g. Media3 `Mp4Extractor` seeking to a trailing `moov`
 * atom or user timeline scrubbing) to read **any** `[offset, offset + length)` slice on demand:
 *
 *  - When backed by multi-provider [ExtentCoordinator] striping, [readAt] immediately registers
 *    an urgent block-range demand on [TransferControl] so idle/fast SP workers preemptively fetch
 *    the exact Fr32 logical block(s) overlapping `[offset, offset + length)` while continuing
 *    sequential prefetch ahead of the playback cursor.
 *  - When backed by a single-stream transfer (`< minStripeBytes` or IPFS gateway fallback),
 *    [readAt] waits until `[0, offset + length)` has streamed to disk.
 *  - When the piece finishes downloading, passes whole-piece `PieceCIDv2` verification, and
 *    installs into [LocalStore], reads seamlessly continue from the verified cache file (or
 *    surface the verification exception if whole-piece verification failed).
 *
 * Emitted bytes read prior to [isComplete] have **not** yet passed whole-piece `PieceCIDv2`
 * verification; callers consuming bytes before completion should authenticate chunks (e.g.
 * FRC-0120 FEE AES-256-GCM per-chunk tags).
 */
@OptIn(ExperimentalCoroutinesApi::class)
class SeekablePiece internal constructor(
    private val live: NetworkStore.LiveTransfer,
) : Closeable {

    private val closed = AtomicBoolean(false)
    private val waitLock = ReentrantLock()
    private val stateChanged = waitLock.newCondition()

    private val fileLock = ReentrantLock()
    private var openPath: File? = null
    private var openRaf: RandomAccessFile? = null
    private var openChannel: FileChannel? = null
    private var retainedMaterialized: NetworkStore.Materialized? = null

    private val subscriptions = ArrayList<AutoCloseable>(3)

    init {
        val wake: () -> Unit = {
            waitLock.withLock { stateChanged.signalAll() }
        }
        subscriptions += live.control.onContiguousPrefixChanged { wake() }
        subscriptions += live.control.onBlockCommitted { wake() }
        subscriptions += live.control.onKnownTotalBytes { wake() }
        live.file.invokeOnCompletion { wake() }
        live.done.invokeOnCompletion { wake() }
    }

    /** Known total piece size in bytes, or `null` if response headers have not arrived yet. */
    val totalBytes: Long?
        get() {
            live.control.knownTotalBytes?.let { return it }
            if (live.done.isCompleted && !live.done.isCancelled) {
                return runCatching { live.done.getCompleted().file.length() }.getOrNull()
            }
            return null
        }

    /** Contiguous prefix bytes `[0, contiguousPrefixBytes)` currently committed from offset 0. */
    val contiguousPrefixBytes: Long
        get() = live.control.contiguousPrefixBytes

    /** Total bytes committed across all striped blocks (or [contiguousPrefixBytes] in single-stream mode). */
    val downloadedBytes: Long
        get() = live.control.downloadedBytes

    /** True once the underlying transfer has verified and installed (or delivered) the whole piece. */
    val isComplete: Boolean
        get() = live.done.isCompleted && !live.done.isCancelled &&
            runCatching { live.done.getCompleted(); true }.getOrDefault(false)

    /**
     * Blocks until the total piece byte length is known (immediate when `PieceCIDv2` or
     * `PieceRef.size` is set, or as soon as the first HTTP response headers arrive).
     */
    @Throws(IOException::class)
    fun awaitTotalBytes(): Long {
        waitLock.withLock {
            while (true) {
                ensureOpen()
                checkTerminalFailure()
                totalBytes?.let { return it }
                awaitSignalMillis(50L)
            }
        }
    }

    /**
     * Invokes [listener] (at most once) when the piece finishes verifying and installing
     * into [FocCache] without error. If already complete, invokes [listener] immediately.
     */
    fun onVerifiedComplete(listener: () -> Unit): AutoCloseable {
        val fired = AtomicBoolean(false)
        val handle = live.done.invokeOnCompletion { cause ->
            if (cause == null && !closed.get() && fired.compareAndSet(false, true)) {
                listener()
            }
        }
        return AutoCloseable { handle.dispose() }
    }

    /**
     * Blocking positional read of `[offset, offset + length)` from the piece.
     *
     * Waits only for the requested byte range to land on disk (prioritizing its blocks in
     * [ExtentCoordinator] when multi-source striping is active). Throws [IOException] on
     * out-of-bounds reads, transfer/verification failure, or if [close] is called while waiting.
     */
    @Throws(IOException::class)
    fun readAt(offset: Long, length: Int): ByteArray {
        if (offset < 0L || length < 0) {
            throw IOException("Negative read bounds: offset=$offset, length=$length")
        }
        ensureOpen()
        if (length == 0) return ByteArray(0)

        val endExclusive = offset + length.toLong()
        var demandTicket: TransferControl.DemandTicket? = null

        try {
            waitLock.withLock {
                while (true) {
                    ensureOpen()
                    checkTerminalFailure()

                    val knownTotal = totalBytes
                    if (knownTotal != null && endExclusive > knownTotal) {
                        throw IOException(
                            "Read [$offset, $endExclusive) exceeds piece length $knownTotal",
                        )
                    }

                    if (isRangeReady(offset, length)) {
                        break
                    }

                    if (demandTicket == null) {
                        demandTicket = live.control.registerDemand(offset, length)
                        // Re-check right after registering demand to avoid a lost wakeup.
                        if (isRangeReady(offset, length)) {
                            break
                        }
                    }

                    awaitSignalMillis(50L)
                }
            }
        } finally {
            demandTicket?.close()
        }

        return readReadyBytesFromDisk(offset, length)
    }

    private fun isRangeReady(offset: Long, length: Int): Boolean {
        if (live.done.isCompleted && !live.done.isCancelled) {
            val completed = runCatching { live.done.getCompleted() }.getOrNull()
            if (completed != null) return true
        }
        if (!live.file.isCompleted || live.file.isCancelled) return false
        val endExclusive = offset + length.toLong()
        if (live.control.contiguousPrefixBytes >= endExclusive) return true
        val map = live.control.blockMap
        return map != null && map.isByteRangeCommitted(offset, length)
    }

    private fun readReadyBytesFromDisk(offset: Long, length: Int): ByteArray {
        val out = ByteArray(length)
        fileLock.withLock {
            ensureOpen()
            checkTerminalFailure()
            val ch = resolveChannelLocked()
            val buf = ByteBuffer.wrap(out)
            var pos = offset
            while (buf.hasRemaining()) {
                val n = ch.read(buf, pos)
                if (n < 0) {
                    throw IOException(
                        "Unexpected EOF at offset $pos while reading [$offset, ${offset + length})",
                    )
                }
                pos += n.toLong()
            }
        }
        return out
    }

    private fun resolveChannelLocked(): FileChannel {
        val targetFile: File = if (live.done.isCompleted && !live.done.isCancelled) {
            val mat = try {
                live.done.getCompleted()
            } catch (t: Throwable) {
                throw wrapFailure(t)
            }
            if (retainedMaterialized == null) {
                retainedMaterialized = mat
            }
            mat.file
        } else {
            // Keep an open fd on the raw temp file from the first read: on Linux/Android,
            // even if `LocalStore.install` atomically renames `raw` -> `pieces/<cid>` concurrently,
            // the open inode stays valid and readable, and switches to `mat.file` afterwards.
            try {
                live.file.getCompleted()
            } catch (t: Throwable) {
                throw wrapFailure(t)
            }
        }

        val currentChannel = openChannel
        if (currentChannel != null && currentChannel.isOpen && openPath == targetFile) {
            return currentChannel
        }

        closeOpenFileLocked()
        val raf = RandomAccessFile(targetFile, "r")
        openPath = targetFile
        openRaf = raf
        openChannel = raf.channel
        return raf.channel
    }

    private fun checkTerminalFailure() {
        if (live.done.isCompleted) {
            val err = live.done.getCompletionExceptionOrNull()
            if (err != null) {
                throw wrapFailure(err)
            }
        }
    }

    private fun wrapFailure(t: Throwable): IOException = when (t) {
        is IOException -> t
        is CancellationException -> IOException("Seekable piece transfer was cancelled", t)
        else -> IOException(t.message ?: "Seekable piece transfer failed", t)
    }

    private fun ensureOpen() {
        if (closed.get()) {
            throw IOException("SeekablePiece is closed")
        }
    }

    private fun awaitSignalMillis(timeoutMs: Long) {
        try {
            stateChanged.await(timeoutMs, TimeUnit.MILLISECONDS)
        } catch (ie: InterruptedException) {
            Thread.currentThread().interrupt()
            throw IOException("Interrupted while waiting for piece bytes", ie)
        }
    }

    private fun closeOpenFileLocked() {
        runCatching { openChannel?.close() }
        runCatching { openRaf?.close() }
        openChannel = null
        openRaf = null
        openPath = null
    }

    override fun close() {
        if (!closed.compareAndSet(false, true)) return
        for (sub in subscriptions) {
            runCatching { sub.close() }
        }
        subscriptions.clear()
        waitLock.withLock {
            stateChanged.signalAll()
        }
        fileLock.withLock {
            closeOpenFileLocked()
            retainedMaterialized?.release()
            retainedMaterialized = null
        }
        live.close()
    }
}
