package cloud.filecoin.foc.cache

import kotlinx.coroutines.CompletableDeferred
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * Scheduling priority for network transfers.
 *
 * Interactive reads ([FocCache.get], [FocCache.file], [FocCache.stream]) run at [FOREGROUND],
 * while background warm-ups ([FocCache.fetch]) start at [BACKGROUND] and are dynamically
 * promoted to [FOREGROUND] if an interactive caller attaches to the same piece.
 */
enum class TransferPriority {
    BACKGROUND,
    FOREGROUND,
}

/**
 * Live coordination handle passed into [Retriever.fetchTo] for a single shared piece transfer.
 *
 * Tracks the effective [priority] across all currently attached consumers and notifies the
 * scheduler / retriever when a background transfer is promoted to [TransferPriority.FOREGROUND].
 */
class TransferControl(initialPriority: TransferPriority = TransferPriority.FOREGROUND) {
    @Volatile
    var priority: TransferPriority = initialPriority
        private set

    @Volatile
    internal var verifiedByRetriever: Boolean = false

    @Volatile
    internal var multiSourceSummary: MultiSourceSummary? = null

    private val listeners = CopyOnWriteArrayList<(TransferPriority) -> Unit>()

    /** Register a callback invoked whenever [priority] changes (e.g. promotion to [TransferPriority.FOREGROUND]). */
    fun onPriorityChanged(listener: (TransferPriority) -> Unit): AutoCloseable {
        listeners += listener
        return AutoCloseable { listeners.remove(listener) }
    }

    /**
     * Length of the piece's contiguous committed prefix: bytes `[0, contiguousPrefixBytes)`
     * are fully written to the transfer's target file and safe to read while the rest is
     * still downloading. Grows monotonically within one download attempt; a fresh attempt
     * (multi-source recovery, next candidate) resets it to 0. Read by live consumers
     * ([FocCache.streamLive]); it says nothing about whole-piece verification, which still
     * gates transfer completion.
     */
    @Volatile
    var contiguousPrefixBytes: Long = 0L
        private set

    private val prefixListeners = CopyOnWriteArrayList<(Long) -> Unit>()

    /** Register a callback invoked whenever [contiguousPrefixBytes] grows. */
    fun onContiguousPrefixChanged(listener: (Long) -> Unit): AutoCloseable {
        prefixListeners += listener
        return AutoCloseable { prefixListeners.remove(listener) }
    }

    internal fun updateContiguousPrefix(bytes: Long) {
        if (bytes <= contiguousPrefixBytes) return
        contiguousPrefixBytes = bytes
        for (listener in prefixListeners) listener(bytes)
    }

    internal fun resetContiguousPrefix() {
        contiguousPrefixBytes = 0L
        blockMap = null
    }

    /**
     * Known total piece byte length once determined from `PieceCIDv2`, [PieceRef.size], or
     * validated HTTP response headers (`Content-Length` / `Content-Range`). `null` until known.
     */
    @Volatile
    var knownTotalBytes: Long? = null
        private set

    private val totalBytesListeners = CopyOnWriteArrayList<(Long) -> Unit>()

    internal fun updateKnownTotalBytes(bytes: Long) {
        if (bytes <= 0L || knownTotalBytes == bytes) return
        knownTotalBytes = bytes
        for (listener in totalBytesListeners) listener(bytes)
    }

    internal fun onKnownTotalBytes(listener: (Long) -> Unit): AutoCloseable {
        totalBytesListeners += listener
        knownTotalBytes?.let(listener)
        return AutoCloseable { totalBytesListeners.remove(listener) }
    }

    /**
     * Live [LogicalBlockMap] attached while [ExtentCoordinator] is striping this piece across
     * multiple providers, enabling out-of-order range reads and demand prioritization.
     */
    @Volatile
    internal var blockMap: LogicalBlockMap? = null

    private val blockCommitListeners = CopyOnWriteArrayList<(Int) -> Unit>()

    internal fun onBlockCommitted(listener: (Int) -> Unit): AutoCloseable {
        blockCommitListeners += listener
        return AutoCloseable { blockCommitListeners.remove(listener) }
    }

    internal fun notifyBlockCommitted(blockIndex: Int) {
        for (listener in blockCommitListeners) listener(blockIndex)
    }

    internal class DemandTicket(
        val startByte: Long,
        val endByteExclusive: Long,
        private val onRelease: (DemandTicket) -> Unit,
    ) : AutoCloseable {
        private val closed = AtomicBoolean(false)
        override fun close() {
            if (closed.compareAndSet(false, true)) onRelease(this)
        }
    }

    private val activeDemands = CopyOnWriteArrayList<DemandTicket>()
    private val demandListeners = CopyOnWriteArrayList<() -> Unit>()

    /** Playback/read cursor byte offset used to bias sequential prefetch ahead of the reader. */
    @Volatile
    internal var demandCursorByte: Long = 0L
        private set

    internal fun registerDemand(startByte: Long, length: Int): DemandTicket {
        val safeStart = startByte.coerceAtLeast(0L)
        val safeEnd = (safeStart + length.coerceAtLeast(1).toLong())
        demandCursorByte = safeStart
        lateinit var ticket: DemandTicket
        ticket = DemandTicket(safeStart, safeEnd) { removed ->
            activeDemands.remove(removed)
        }
        activeDemands += ticket
        for (listener in demandListeners) listener()
        return ticket
    }

    internal fun snapshotDemands(): List<Pair<Long, Long>> =
        activeDemands.map { it.startByte to it.endByteExclusive }

    internal fun onDemandChanged(listener: () -> Unit): AutoCloseable {
        demandListeners += listener
        return AutoCloseable { demandListeners.remove(listener) }
    }

    /** Total committed bytes across all blocks (or [contiguousPrefixBytes] in single-stream mode). */
    val downloadedBytes: Long
        get() = blockMap?.committedBytes() ?: contiguousPrefixBytes

    internal fun updatePriority(next: TransferPriority) {
        val prev = priority
        if (next != prev) {
            priority = next
            for (listener in listeners) {
                listener(next)
            }
        }
    }
}

/**
 * Cache-wide concurrency gate with reserved foreground capacity and live priority promotion.
 *
 * Background transfers may consume at most `maxGlobalStreams - reservedForegroundStreams`
 * permits (at least 1 when `maxGlobalStreams > reservedForegroundStreams`), guaranteeing that
 * interactive [TransferPriority.FOREGROUND] requests—including an already-queued background
 * transfer that gets promoted when a foreground caller attaches—never wait behind saturated
 * background warming.
 */
internal class TransferScheduler(
    private val maxGlobalStreams: Int,
    private val reservedForegroundStreams: Int,
) {
    init {
        require(maxGlobalStreams >= 1) { "maxGlobalStreams must be >= 1" }
        require(reservedForegroundStreams in 0 until maxGlobalStreams) {
            "reservedForegroundStreams ($reservedForegroundStreams) must be in 0 until maxGlobalStreams ($maxGlobalStreams)"
        }
    }

    private val maxBackgroundStreams: Int = maxGlobalStreams - reservedForegroundStreams
    private val lock = ReentrantLock()
    private var activeTotal = 0
    private var activeBackground = 0

    private val foregroundQueue = ArrayDeque<Waiter>()
    private val backgroundQueue = ArrayDeque<Waiter>()

    private class Waiter(
        var priority: TransferPriority,
        val granted: CompletableDeferred<Permit> = CompletableDeferred(),
    )

    internal inner class Permit(
        @Volatile var countedAsBackground: Boolean,
    ) : AutoCloseable {
        private val released = AtomicBoolean(false)

        fun promoteToForeground() {
            if (released.get() || !countedAsBackground) return
            val toComplete = ArrayList<Pair<CompletableDeferred<Permit>, Permit>>(1)
            lock.withLock {
                if (released.get() || !countedAsBackground) return
                countedAsBackground = false
                activeBackground = (activeBackground - 1).coerceAtLeast(0)
                collectGrantsLocked(toComplete)
            }
            for ((deferred, permit) in toComplete) {
                if (!deferred.complete(permit)) {
                    permit.close()
                }
            }
        }

        override fun close() {
            if (!released.compareAndSet(false, true)) return
            val toComplete = ArrayList<Pair<CompletableDeferred<Permit>, Permit>>(2)
            lock.withLock {
                activeTotal--
                if (countedAsBackground) activeBackground--
                collectGrantsLocked(toComplete)
            }
            for ((deferred, permit) in toComplete) {
                if (!deferred.complete(permit)) {
                    // Waiter raced with cancellation; recycle the permit immediately.
                    permit.close()
                }
            }
        }
    }

    /** Non-blocking permit acquisition for opportunistic multi-source stream scaling (`streams 2..K`). */
    fun tryAcquire(priority: TransferPriority): Permit? = lock.withLock {
        tryGrantImmediateLocked(priority)
    }

    suspend fun acquire(control: TransferControl): Permit {
        val waiter: Waiter
        lock.withLock {
            tryGrantImmediateLocked(control.priority)?.let { return it }
            waiter = Waiter(control.priority)
            if (waiter.priority == TransferPriority.FOREGROUND) {
                foregroundQueue.addLast(waiter)
            } else {
                backgroundQueue.addLast(waiter)
            }
        }

        val subscription = control.onPriorityChanged { newPriority ->
            if (newPriority == TransferPriority.FOREGROUND) {
                promoteWaiter(waiter)
            }
        }
        // Re-check in case promotion happened right before listener registration.
        if (control.priority == TransferPriority.FOREGROUND) {
            promoteWaiter(waiter)
        }

        return try {
            waiter.granted.await()
        } catch (t: Throwable) {
            onWaiterCancelled(waiter)
            throw t
        } finally {
            subscription.close()
        }
    }

    suspend inline fun <T> withPermit(control: TransferControl, crossinline block: suspend () -> T): T {
        val permit = acquire(control)
        val livePromo = control.onPriorityChanged { next ->
            if (next == TransferPriority.FOREGROUND) permit.promoteToForeground()
        }
        if (control.priority == TransferPriority.FOREGROUND) {
            permit.promoteToForeground()
        }
        return try {
            block()
        } finally {
            livePromo.close()
            permit.close()
        }
    }

    private fun tryGrantImmediateLocked(priority: TransferPriority): Permit? {
        return when (priority) {
            TransferPriority.FOREGROUND -> {
                if (foregroundQueue.isEmpty() && activeTotal < maxGlobalStreams) {
                    activeTotal++
                    Permit(countedAsBackground = false)
                } else {
                    null
                }
            }
            TransferPriority.BACKGROUND -> {
                if (foregroundQueue.isEmpty() &&
                    backgroundQueue.isEmpty() &&
                    activeTotal < maxGlobalStreams &&
                    activeBackground < maxBackgroundStreams
                ) {
                    activeTotal++
                    activeBackground++
                    Permit(countedAsBackground = true)
                } else {
                    null
                }
            }
        }
    }

    private fun promoteWaiter(waiter: Waiter) {
        val toComplete = ArrayList<Pair<CompletableDeferred<Permit>, Permit>>(1)
        lock.withLock {
            if (waiter.priority == TransferPriority.FOREGROUND || waiter.granted.isCompleted) return
            if (backgroundQueue.remove(waiter)) {
                waiter.priority = TransferPriority.FOREGROUND
                foregroundQueue.addLast(waiter)
                collectGrantsLocked(toComplete)
            }
        }
        for ((deferred, permit) in toComplete) {
            if (!deferred.complete(permit)) {
                permit.close()
            }
        }
    }

    private fun onWaiterCancelled(waiter: Waiter) {
        val cancelledBeforeGrant = waiter.granted.completeExceptionally(
            kotlinx.coroutines.CancellationException("Waiter cancelled"),
        )
        lock.withLock {
            foregroundQueue.remove(waiter)
            backgroundQueue.remove(waiter)
        }
        if (!cancelledBeforeGrant) {
            // Grant won the race against cancel(); reclaim and release the granted permit.
            @OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
            runCatching { waiter.granted.getCompleted() }.getOrNull()?.close()
        }
    }

    private fun collectGrantsLocked(out: MutableList<Pair<CompletableDeferred<Permit>, Permit>>) {
        while (foregroundQueue.isNotEmpty() && activeTotal < maxGlobalStreams) {
            val next = foregroundQueue.removeFirst()
            activeTotal++
            out += next.granted to Permit(countedAsBackground = false)
        }
        while (backgroundQueue.isNotEmpty() &&
            activeTotal < maxGlobalStreams &&
            activeBackground < maxBackgroundStreams
        ) {
            val next = backgroundQueue.removeFirst()
            activeTotal++
            activeBackground++
            out += next.granted to Permit(countedAsBackground = true)
        }
    }
}
