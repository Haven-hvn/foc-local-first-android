package cloud.filecoin.foc.cache

import android.content.Context
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.withContext
import java.io.Closeable
import java.io.File

/**
 * Public API. This is the class an app calls.
 *
 * Design mirrors the surface of `logos-storage-module`'s `StorageModuleImpl`
 * (`src/storage_module_plugin.h`): synchronous `exists`/`space`, coroutine-based
 * `get` / `stream` / `fetch` for asynchronous work, plus `remove` and [close].
 *
 * Thread-safety: every public method is safe to call from any thread /
 * coroutine dispatcher. Internal serialization is per-piece so concurrent
 * requests for different pieces run in parallel; concurrent requests for the
 * same piece attach to a single cache-owned transfer with priority promotion.
 */
class FocCache private constructor(
    val config: Config,
    private val local: LocalStore,
    private val remote: Retriever,
) : Closeable {

    private var connectivityMonitor: AutoCloseable? = null

    constructor(
        context: Context,
        config: Config,
        retriever: Retriever? = null,
    ) : this(
        config = config,
        local = LocalStore(context, config),
        remote = retriever ?: RemoteStore(config),
    ) {
        if (config.autoMonitorConnectivity) {
            connectivityMonitor = AndroidConnectivityMonitor.register(context) {
                onNetworkChanged()
            }
        }
    }

    private val net = NetworkStore(local, remote, config)
    private val chunkSize: Int = config.chunkSize

    /**
     * Pre-fill the on-chain SP-registry cache for the given [chains], best-effort, off the
     * calling thread. Intended for app start: it does no per-piece probing and never
     * throws — a failed warmup just means the first piece miss pays for the read, as today.
     */
    suspend fun warmupProviders(chains: List<FocChain>) = withContext(Dispatchers.IO) {
        (remote as? RemoteStore)?.warmup(chains)
    }

    /**
     * Local-first retrieval into memory. Returns cached bytes if fresh; otherwise fetches,
     * verifies against [PieceRef.pieceCid] (when [Config.verifyPieceCid] is enabled),
     * optionally transforms, stores locally, and returns the bytes.
     *
     * @param transform applied once when the piece arrives; see [PieceTransform].
     * @throws PieceVerificationException if [Config.verifyPieceCid] is true and the CID is
     *         malformed, unsupported, or retrieved bytes fail commitment verification.
     * @throws PieceUnavailableException on total network failure with an empty cache.
     */
    suspend fun get(ref: PieceRef, transform: PieceTransform? = null): ByteArray =
        withContext(Dispatchers.IO) {
            val m = net.materialize(ref, transform, TransferPriority.FOREGROUND)
            try {
                m.file.readBytes()
            } finally {
                m.release()
            }
        }

    /**
     * The piece as a local file, fetching (and verifying/transforming) it first on a miss.
     *
     * @throws QuotaExceededException if the piece is larger than the whole quota.
     * @throws PieceVerificationException if [Config.verifyPieceCid] is true and verification fails.
     * @throws PieceUnavailableException on total network failure with an empty cache.
     */
    suspend fun file(ref: PieceRef, transform: PieceTransform? = null): File {
        val m = net.materialize(ref, transform, TransferPriority.FOREGROUND)
        if (!m.cached) {
            m.release()
            throw QuotaExceededException("Piece ${ref.pieceCid} doesn't fit in the cache quota ($quotaBytes bytes)")
        }
        return m.file
    }

    /**
     * Streaming variant. Emits nothing until the piece is verified and on disk, then reads
     * the local file in [Config.chunkSize] chunks.
     */
    fun stream(ref: PieceRef, transform: PieceTransform? = null): Flow<ByteArray> = flow {
        val m = net.materialize(ref, transform, TransferPriority.FOREGROUND)
        try {
            m.file.inputStream().use { input ->
                val buf = ByteArray(chunkSize)
                while (true) {
                    val n = input.read(buf)
                    if (n <= 0) break
                    emit(buf.copyOf(n))
                }
            }
        } finally {
            m.release()
        }
    }.flowOn(Dispatchers.IO)

    /**
     * Live streaming variant. Unlike [stream], which emits nothing until the piece is
     * verified and installed, this emits the piece's contiguous committed prefix while
     * the fanout transfer is still running: bytes arrive in order, in [Config.chunkSize]
     * chunks, starting as soon as the first bytes land.
     *
     * Emitted bytes have **not** yet passed whole-piece verification (that still gates
     * transfer completion inside the cache). If the transfer or its verification fails,
     * the flow fails with that error after whatever prefix was already emitted — callers
     * that authenticate what they consume (e.g. per-chunk AEAD) can safely use the
     * prefix; callers that cannot must buffer until completion instead. Cancelling the
     * collecting coroutine detaches this consumer; the underlying transfer continues
     * only while other consumers remain attached.
     */
    fun streamLive(ref: PieceRef): Flow<ByteArray> = flow {
        val live = net.openLive(ref)
        try {
            var readFile = live.file.await()
            var emitted = 0L
            val buffer = ByteArray(chunkSize)

            suspend fun drain(target: Long) {
                if (target <= emitted) return
                java.io.RandomAccessFile(readFile, "r").use { raf ->
                    raf.seek(emitted)
                    while (emitted < target) {
                        val want = minOf(buffer.size.toLong(), target - emitted).toInt()
                        val n = raf.read(buffer, 0, want)
                        if (n <= 0) break
                        emit(buffer.copyOf(n))
                        emitted += n
                    }
                }
            }

            while (!live.done.isCompleted) {
                drain(live.control.contiguousPrefixBytes)
                kotlinx.coroutines.delay(LIVE_POLL_MS)
            }
            // Throws the transfer's failure (including verification) if it failed.
            val installed = live.done.await()
            try {
                readFile = installed.file
                drain(readFile.length())
            } finally {
                installed.release()
            }
        } finally {
            live.close()
        }
    }.flowOn(Dispatchers.IO)

    /**
     * Opens a random-access [SeekablePiece] handle over [ref] for progressive media playback
     * and seeking (e.g. Media3 `Mp4Extractor` reading a trailing `moov` box or user scrubbing).
     *
     *  - On a local cache hit, [SeekablePiece.readAt] serves directly from the cached file
     *    with zero network I/O.
     *  - On a cache miss, attaches to (or starts) [ref]'s shared [TransferPriority.FOREGROUND]
     *    transfer: multi-provider [ExtentCoordinator] striping prioritizes the exact Fr32 logical
     *    blocks requested by [SeekablePiece.readAt] while continuing sequential prefetch ahead of
     *    the read cursor, then verifies the full `PieceCIDv2` Merkle root and installs the piece
     *    into the local cache upon completion.
     *  - Calling [SeekablePiece.close] detaches this handle; if other consumers (or another
     *    [SeekablePiece]) remain attached, the underlying transfer continues uninterrupted.
     */
    fun openSeekable(ref: PieceRef): SeekablePiece =
        SeekablePiece(net.openLive(ref, TransferPriority.FOREGROUND))

    /** Offline-friendly existence check; touches only the local metadata + fs. */
    fun exists(pieceCid: String): Boolean = net.exists(pieceCid)

    /**
     * Whether this piece can be served right now — locally, or by any remote candidate
     * the fetch path would try.
     */
    suspend fun isAvailable(ref: PieceRef): Boolean = net.isAvailable(ref)

    /**
     * Background prefetch of [ref] into the local cache at [TransferPriority.BACKGROUND].
     * Automatically promoted to [TransferPriority.FOREGROUND] if an interactive caller attaches.
     */
    suspend fun fetch(ref: PieceRef, transform: PieceTransform? = null) {
        val m = net.materialize(ref, transform, TransferPriority.BACKGROUND)
        m.release()
    }

    /** Drop the piece from local cache (returns true if it was present). */
    fun remove(pieceCid: String): Boolean = net.remove(pieceCid)

    /** The quota in force — [Config.quotaBytes], or the value [Config.autoQuota] resolved to. */
    val quotaBytes: Long get() = local.quotaBytes

    /** Quota / usage summary. */
    fun space(): SpaceInfo = net.space()

    /** Unregister automatic connectivity monitoring (if active) and cancel cache-owned transfers. */
    override fun close() {
        runCatching { connectivityMonitor?.close() }
        net.close()
    }

    /**
     * Notify the cache that network connectivity changed (e.g. Wi-Fi <-> Cellular).
     *
     * Invoked automatically via [android.net.ConnectivityManager] when [Config.autoMonitorConnectivity]
     * is enabled (default). Resets transient per-endpoint RTT, goodput, and timeout backoffs
     * (preserving solo-corruption probation), evicts stale idle HTTP sockets, and clears
     * negative empty provider-resolution cache entries.
     */
    fun onNetworkChanged() {
        (remote as? RemoteStore)?.onNetworkChanged()
    }

    internal companion object {
        /** Poll interval for [streamLive] prefix growth; transfer progress itself is event-driven. */
        const val LIVE_POLL_MS = 20L

        /**
         * Host-JVM test factory backed by [InMemoryPieceMetaStore] so [FocCache] orchestration
         * can be tested without an Android SQLite runtime.
         */
        fun forJvmTest(config: Config, retriever: Retriever? = null): FocCache = FocCache(
            config = config,
            local = LocalStore(config, InMemoryPieceMetaStore()),
            remote = retriever ?: RemoteStore(config),
        )
    }
}
