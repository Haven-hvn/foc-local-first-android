package cloud.filecoin.foc.cache

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import java.io.Closeable
import java.io.File
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/**
 * Local-first orchestrator. Direct analog of
 * `logos-storage-nim/storage/stores/networkstore.nim::NetworkStore.getBlock`:
 *
 *   1. Validate the requested [PieceRef.pieceCid] when [Config.verifyPieceCid] is enabled.
 *   2. Ask the local store first.
 *   3. On miss, coordinate a single cache-owned [InflightTransfer] per `pieceCid` that:
 *        - runs in a cache-owned scope (never the first caller's scope),
 *        - isolates individual consumer cancellations while cancelling when the final consumer leaves,
 *        - promotes background transfers to [TransferPriority.FOREGROUND] when an interactive caller attaches,
 *        - verifies raw bytes against [PieceRef.pieceCid] BEFORE running any [PieceTransform] or [LocalStore.install].
 */
@OptIn(ExperimentalCoroutinesApi::class)
internal class NetworkStore(
    private val local: LocalStore,
    private val remote: Retriever,
    private val config: Config,
) : Closeable {

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val closed = AtomicBoolean(false)

    /** Active cache-owned transfers keyed by `pieceCid`; removals are always identity-checked. */
    private val inflight = ConcurrentHashMap<String, InflightTransfer>()

    /**
     * A piece on disk. When [cached] is false, [file] is an uncached temp file shared across the
     * consumers attached to that transfer; [release] unlinks it once the last consumer finishes.
     */
    class Materialized(
        val file: File,
        val cached: Boolean,
        private val uncachedRefCount: AtomicInteger? = null,
    ) {
        private val released = AtomicBoolean(false)

        fun release() {
            if (cached || !released.compareAndSet(false, true)) return
            if (uncachedRefCount == null || uncachedRefCount.decrementAndGet() <= 0) {
                file.delete()
            }
        }
    }

    /**
     * Local hit, or shared `fetch -> verify -> transform -> install`. Never holds the piece in memory.
     */
    suspend fun materialize(
        ref: PieceRef,
        transform: PieceTransform?,
        priority: TransferPriority = TransferPriority.FOREGROUND,
    ): Materialized {
        ensureOpen()

        // Fail closed BEFORE checking or touching the network when commitment verification is active.
        val parsedCid = if (config.verifyPieceCid) {
            PieceCidVerifier.parsePieceCidV2(ref.pieceCid)
        } else {
            PieceCidVerifier.parsePieceCidV2OrNull(ref.pieceCid)
        }

        local.file(ref.pieceCid)?.let { return Materialized(it, cached = true) }

        while (true) {
            ensureOpen()
            local.file(ref.pieceCid)?.let { return Materialized(it, cached = true) }

            val existing = inflight[ref.pieceCid]
            if (existing != null) {
                val attached = existing.tryAttach(priority)
                if (attached != null) {
                    return attached.awaitAndCleanup()
                }
                continue
            }

            val created = InflightTransfer(ref, parsedCid, transform, priority)
            val prev = inflight.putIfAbsent(ref.pieceCid, created)
            if (prev == null) {
                created.start()
                return created.initialHandle.awaitAndCleanup()
            } else {
                val attached = prev.tryAttach(priority)
                if (attached != null) {
                    return attached.awaitAndCleanup()
                }
            }
        }
    }

    override fun close() {
        if (!closed.compareAndSet(false, true)) return
        val snapshot = inflight.values.toList()
        for (transfer in snapshot) {
            transfer.cancelForCacheClose()
        }
        scope.cancel(CancellationException("FocCache closed"))
    }

    private fun ensureOpen() {
        if (closed.get()) {
            throw CancellationException("FocCache is closed")
        }
    }

    private enum class Phase { ACTIVE, COMPLETED, TERMINATED }

    private class ConsumerSlot(
        val id: Long,
        val priority: TransferPriority,
        val waiter: CompletableDeferred<Materialized> = CompletableDeferred(),
    )

    private inner class ConsumerHandle(
        private val transfer: InflightTransfer,
        private val slot: ConsumerSlot,
    ) {
        suspend fun awaitAndCleanup(): Materialized {
            return try {
                slot.waiter.await()
            } catch (t: Throwable) {
                transfer.onConsumerAborted(slot)
                throw t
            }
        }
    }

    private inner class InflightTransfer(
        private val ref: PieceRef,
        private val parsedCid: ParsedPieceCidV2?,
        private val transform: PieceTransform?,
        initialPriority: TransferPriority,
    ) {
        private val stateLock = Any()
        private var phase: Phase = Phase.ACTIVE
        private var nextId: Long = 1L
        private val consumers = LinkedHashMap<Long, ConsumerSlot>()
        private val control = TransferControl(initialPriority)
        private var job: Job? = null

        val initialHandle: ConsumerHandle

        init {
            val firstSlot = ConsumerSlot(id = 0L, priority = initialPriority)
            consumers[0L] = firstSlot
            initialHandle = ConsumerHandle(this, firstSlot)
        }

        fun start() {
            val launched = scope.launch(start = CoroutineStart.LAZY) {
                runTransfer()
            }
            var cancelImmediately = false
            synchronized(stateLock) {
                if (closed.get() || phase != Phase.ACTIVE) {
                    phase = Phase.TERMINATED
                    inflight.remove(ref.pieceCid, this)
                    cancelImmediately = true
                } else {
                    job = launched
                }
            }
            if (cancelImmediately) {
                launched.cancel(CancellationException("Transfer terminated before start"))
            } else {
                launched.start()
            }
        }

        fun tryAttach(priority: TransferPriority): ConsumerHandle? {
            val slot: ConsumerSlot
            var nextEffectivePriority: TransferPriority? = null
            synchronized(stateLock) {
                if (closed.get() || phase != Phase.ACTIVE) return null
                val id = nextId++
                slot = ConsumerSlot(id = id, priority = priority)
                consumers[id] = slot
                val computed = computeMaxPriorityLocked()
                if (computed != control.priority) {
                    nextEffectivePriority = computed
                }
            }
            nextEffectivePriority?.let { control.updatePriority(it) }
            return ConsumerHandle(this, slot)
        }

        fun onConsumerAborted(slot: ConsumerSlot) {
            // Atomically claim cancellation on this consumer's deferred so we know whether
            // `completeSuccess` already delivered an uncached Materialized handle to it.
            val cancelledBeforeDelivery = slot.waiter.completeExceptionally(
                CancellationException("Consumer cancelled"),
            )
            var jobToCancel: Job? = null
            var updatedPriority: TransferPriority? = null

            synchronized(stateLock) {
                consumers.remove(slot.id)
                if (phase == Phase.ACTIVE) {
                    if (consumers.isEmpty()) {
                        phase = Phase.TERMINATED
                        inflight.remove(ref.pieceCid, this)
                        jobToCancel = job
                    } else {
                        val computed = computeMaxPriorityLocked()
                        if (computed != control.priority) {
                            updatedPriority = computed
                        }
                    }
                }
            }

            updatedPriority?.let { control.updatePriority(it) }
            jobToCancel?.cancel(CancellationException("All consumers cancelled transfer for ${ref.pieceCid}"))

            if (!cancelledBeforeDelivery && !slot.waiter.isCancelled) {
                // `completeSuccess` won the race right as this caller cancelled; release its share.
                runCatching { slot.waiter.getCompleted() }.getOrNull()?.release()
            }
        }

        fun cancelForCacheClose() {
            val slotsToCancel: List<ConsumerSlot>
            val jobToCancel: Job?
            synchronized(stateLock) {
                if (phase != Phase.ACTIVE) return
                phase = Phase.TERMINATED
                inflight.remove(ref.pieceCid, this)
                slotsToCancel = consumers.values.toList()
                consumers.clear()
                jobToCancel = job
            }
            val cause = CancellationException("FocCache closed")
            jobToCancel?.cancel(cause)
            for (slot in slotsToCancel) {
                slot.waiter.completeExceptionally(cause)
            }
        }

        private suspend fun runTransfer() {
            // Double-check local store once inside execution in case a prior transfer just finished.
            local.file(ref.pieceCid)?.let { hit ->
                completeSuccess(hit, cached = true)
                return
            }

            val raw = local.newTempFile()
            var out: File? = null
            var handedOff: File? = null
            try {
                remote.fetchTo(ref, raw, control)

                // Stage 1 Installation Gate: verify commitment over raw bytes BEFORE any transform or install.
                if (config.verifyPieceCid) {
                    val expected = parsedCid ?: PieceCidVerifier.parsePieceCidV2(ref.pieceCid)
                    if (!control.verifiedByRetriever) {
                        PieceCidVerifier.verifyFile(expected, raw)
                    }
                }

                val stored = if (transform == null) {
                    raw
                } else {
                    local.newTempFile().also { file ->
                        out = file
                        raw.inputStream().buffered().use { input ->
                            file.outputStream().buffered().use { output ->
                                transform.transform(ref, input, output)
                            }
                        }
                    }
                }

                try {
                    val installed = local.install(ref.pieceCid, stored)
                    completeSuccess(installed, cached = true)
                } catch (_: QuotaExceededException) {
                    handedOff = stored
                    if (!completeSuccess(stored, cached = false)) {
                        // Every consumer left right before handoff; clean up immediately.
                        stored.delete()
                    }
                }
            } catch (t: Throwable) {
                completeFailure(t)
                if (t is CancellationException) throw t
            } finally {
                if (raw != handedOff) raw.delete()
                out?.let { if (it != handedOff) it.delete() }
            }
        }

        /**
         * Delivers [file] to all active consumers. Returns true if at least one consumer
         * accepted delivery (relevant when `cached == false` so caller knows ownership transferred).
         */
        private fun completeSuccess(file: File, cached: Boolean): Boolean {
            val activeSlots: List<ConsumerSlot>
            synchronized(stateLock) {
                inflight.remove(ref.pieceCid, this)
                if (phase != Phase.ACTIVE) return false
                phase = Phase.COMPLETED
                activeSlots = consumers.values.toList()
                consumers.clear()
            }
            if (activeSlots.isEmpty()) return false

            val sharedUncachedCount = if (cached) null else AtomicInteger(activeSlots.size)
            var deliveredAny = false
            for (slot in activeSlots) {
                val handle = Materialized(file, cached = cached, uncachedRefCount = sharedUncachedCount)
                if (slot.waiter.complete(handle)) {
                    deliveredAny = true
                } else if (!cached) {
                    // Slot cancelled between snapshot and `complete`; drop its reference share.
                    handle.release()
                }
            }
            return deliveredAny
        }

        private fun completeFailure(error: Throwable) {
            val activeSlots: List<ConsumerSlot>
            synchronized(stateLock) {
                inflight.remove(ref.pieceCid, this)
                if (phase != Phase.ACTIVE) return
                phase = Phase.COMPLETED
                activeSlots = consumers.values.toList()
                consumers.clear()
            }
            for (slot in activeSlots) {
                slot.waiter.completeExceptionally(error)
            }
        }

        private fun computeMaxPriorityLocked(): TransferPriority =
            if (consumers.values.any { it.priority == TransferPriority.FOREGROUND }) {
                TransferPriority.FOREGROUND
            } else {
                TransferPriority.BACKGROUND
            }
    }

    /**
     * Availability check for callers about to spend something expensive on this piece.
     * A local hit answers true with no network at all; on a miss the remote is probed
     * on response headers only, so nothing is downloaded, transformed, or installed.
     */
    suspend fun isAvailable(ref: PieceRef): Boolean {
        ensureOpen()
        if (local.hasBlock(ref.pieceCid)) return true
        return remote.probe(ref)
    }

    /** Local-only existence check; never hits the network. */
    fun exists(pieceCid: String): Boolean = local.hasBlock(pieceCid)

    fun remove(pieceCid: String): Boolean = local.remove(pieceCid)

    fun space(): SpaceInfo = local.space()
}
