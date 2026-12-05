package cloud.filecoin.foc.cache

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.Call
import okhttp3.OkHttpClient
import okhttp3.Request
import java.io.File
import java.io.IOException
import java.io.RandomAccessFile
import java.nio.channels.FileChannel
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import kotlin.math.ceil

/** Summary telemetry produced by a completed [ExtentCoordinator] session. */
internal data class MultiSourceSummary(
    val totalBytes: Long,
    val duplicateBytes: Long,
    val contributors: Set<String>,
    val peakConcurrentStreams: Int,
    val splitsPerformed: Int,
    val hedgesLaunched: Int,
)

/**
 * Thrown when all blocks of a multi-source session committed to disk, but the reconstructed
 * FRC-0069 `PieceCIDv2` root did not match [ParsedPieceCidV2.expectedRoot].
 *
 * Carries [contributors] so [RemoteStore] can apply Stage 3.4 bounded recovery without falsely
 * attributing a multi-provider root mismatch to a single block/provider.
 */
internal class MultiSourceIntegrityFailure(
    val contributors: Set<String>,
    message: String,
) : PieceVerificationException(message)

/**
 * Adaptive multi-source contiguous-extent coordinator (Stages 3 & 4).
 *
 * Coordinates:
 *  - Zero-barrier start from the first available or streamed provider,
 *  - Transport-aware contiguous `Range` extent sizing (HTTP/1.1 bounded clean ranges vs HTTP/2),
 *  - Completion-time-aware suffix splitting when new/idle workers can reduce tail completion time,
 *  - Empirical marginal-goodput stream scaling that stops adding streams once downlink saturates,
 *  - Selective stall and endgame straggler hedging bounded by [Config.maxDuplicateByteFraction],
 *  - Inline subtree hashing via [LogicalBlockMap] + whole-piece root verification before exit.
 */
internal class ExtentCoordinator(
    private val config: Config,
    private val http: OkHttpClient,
    private val scheduler: TransferScheduler,
    private val endpointStats: EndpointStats,
    private val clockMs: () -> Long = System::currentTimeMillis,
) {
    suspend fun download(
        pieceCid: String,
        parsedCid: ParsedPieceCidV2?,
        totalBytes: Long,
        target: File,
        control: TransferControl,
        initialUrls: List<String>,
        discoveryFlow: Flow<String>? = null,
    ): MultiSourceSummary = withContext(Dispatchers.IO) {
        require(totalBytes > 0L) { "ExtentCoordinator requires totalBytes > 0 (got $totalBytes)" }

        val shouldVerify = config.shouldVerify(parsedCid)
        val map = LogicalBlockMap(
            totalBytes = totalBytes,
            logicalBlockShift = config.logicalBlockShift,
            pieceTreeHeight = if (shouldVerify) parsedCid!!.treeHeight else null,
            computeSubtreeHashes = shouldVerify,
        )

        val wakeup = Channel<Unit>(Channel.CONFLATED)
        val knownUrls = LinkedHashSet<String>(initialUrls)
        val urlLock = Any()
        val discoveryDone = AtomicBoolean(discoveryFlow == null)

        val permanentlyExcludedUrls = ConcurrentHashMap.newKeySet<String>()
        val perUrlFailureCounts = ConcurrentHashMap<String, AtomicInteger>()
        val recentErrors = ArrayList<String>()

        val activeWorkers = ConcurrentHashMap<Int, ActiveWorker>()
        val nextWorkerId = AtomicInteger(1)
        val primaryPermitBusy = AtomicBoolean(false)

        val hedgedBlocks = HashSet<Int>()
        var peakStreams = 0
        var splitsPerformed = 0
        var hedgesLaunched = 0

        // Empirical marginal-goodput controller state
        var targetStreams = config.initialActiveStreams.coerceIn(1, config.maxStreamsPerPiece)
        var lastGoodputSampleMs = clockMs()
        var lastGoodputSampleBytes = 0L
        var baselineGoodputBeforeScaleBps = 0.0
        var awaitingScaleCheck = false
        var goodputSaturated = false

        val duplicateBudgetBytes = maxOf(
            map.blockSize.toLong(),
            (totalBytes.toDouble() * config.maxDuplicateByteFraction).toLong(),
        )

        val priorityListener = control.onPriorityChanged {
            wakeup.trySend(Unit)
        }

        val raf = RandomAccessFile(target, "rw")
        val channel = raf.channel

        try {
            coroutineScope {
                val workerJob = SupervisorJob(coroutineContext[Job])
                val workerScope = CoroutineScope(coroutineContext + workerJob)

                val discoveryJob = discoveryFlow?.let { flow ->
                    launch {
                        try {
                            flow.collect { url ->
                                val added = synchronized(urlLock) { knownUrls.add(url) }
                                if (added) wakeup.trySend(Unit)
                            }
                        } finally {
                            discoveryDone.set(true)
                            wakeup.trySend(Unit)
                        }
                    }
                }

                try {
                    wakeup.trySend(Unit)

                    while (!map.allCommitted()) {
                        val now = clockMs()

                        // 1. Cancel any worker whose entire remaining range is already committed
                        for (w in activeWorkers.values.toList()) {
                            val cur = w.currentBlock.get()
                            val end = w.assignedEndExclusive.get()
                            if (cur >= end || allBlocksCommittedInRange(map, cur, end)) {
                                w.abortCall()
                            }
                        }

                        // 2. Evaluate empirical marginal-goodput scaling window
                        val windowElapsedMs = now - lastGoodputSampleMs
                        if (windowElapsedMs >= GOODPUT_WINDOW_MS) {
                            val progressNow = currentTotalProgressBytes(map, activeWorkers.values)
                            val deltaBytes = (progressNow - lastGoodputSampleBytes).coerceAtLeast(0L)
                            val measuredBps = deltaBytes.toDouble() * 1000.0 / windowElapsedMs.toDouble()
                            lastGoodputSampleMs = now
                            lastGoodputSampleBytes = progressNow

                            if (!goodputSaturated &&
                                activeWorkers.CountNonHedge() >= targetStreams &&
                                targetStreams < config.maxStreamsPerPiece &&
                                measuredBps > 0.0
                            ) {
                                if (!awaitingScaleCheck) {
                                    baselineGoodputBeforeScaleBps = measuredBps
                                    awaitingScaleCheck = true
                                    targetStreams++
                                } else {
                                    val gain = (measuredBps - baselineGoodputBeforeScaleBps) /
                                        baselineGoodputBeforeScaleBps.coerceAtLeast(1.0)
                                    if (gain >= MIN_MARGINAL_GOODPUT_GAIN && targetStreams < config.maxStreamsPerPiece) {
                                        baselineGoodputBeforeScaleBps = measuredBps
                                        targetStreams++
                                    } else {
                                        awaitingScaleCheck = false
                                        if (gain < MIN_MARGINAL_GOODPUT_GAIN) {
                                            goodputSaturated = true
                                        }
                                    }
                                }
                            }
                        }

                        // 3. Assign unclaimed contiguous extents or beneficial suffix splits up to targetStreams
                        while (activeWorkers.CountNonHedge() < targetStreams && !map.allCommitted()) {
                            if (map.hasUnclaimedBlocks()) {
                                val firstUnclaimed = firstUnclaimedBlockIndex(map) ?: break
                                val needsSubRange = firstUnclaimed > 0 || map.blockCount > 1
                                val candidateUrl = selectCandidateUrl(
                                    knownUrls = snapshotUrls(urlLock, knownUrls),
                                    permanentlyExcluded = permanentlyExcludedUrls,
                                    failureCounts = perUrlFailureCounts,
                                    activeWorkers = activeWorkers.values,
                                    forSubRange = needsSubRange,
                                    allowInBackoffFallback = activeWorkers.isEmpty(),
                                ) ?: break

                                val permit = acquireWorkerPermit(primaryPermitBusy, control.priority) ?: break
                                val maxBlocks = chooseExtentBlocks(
                                    url = candidateUrl,
                                    map = map,
                                    knownCount = synchronized(urlLock) { knownUrls.size },
                                    targetStreams = targetStreams,
                                )
                                val claimed = map.claimUnclaimedRun(
                                    workerId = nextWorkerId.get(),
                                    providerUrl = candidateUrl,
                                    maxBlocks = maxBlocks,
                                    nowMs = now,
                                )
                                if (claimed == null) {
                                    releaseWorkerPermit(primaryPermitBusy, permit)
                                    break
                                }
                                val workerId = nextWorkerId.getAndIncrement()
                                // Re-stamp exact workerId if needed (nextWorkerId matched above)
                                launchWorker(
                                    scope = workerScope,
                                    workerId = workerId,
                                    url = candidateUrl,
                                    startBlock = claimed.first,
                                    endBlockExclusive = claimed.last + 1,
                                    isHedge = false,
                                    permit = permit,
                                    primaryPermitBusy = primaryPermitBusy,
                                    pieceCid = pieceCid,
                                    totalBytes = totalBytes,
                                    map = map,
                                    channel = channel,
                                    activeWorkers = activeWorkers,
                                    permanentlyExcluded = permanentlyExcludedUrls,
                                    failureCounts = perUrlFailureCounts,
                                    recentErrors = recentErrors,
                                    wakeup = wakeup,
                                )
                                peakStreams = maxOf(peakStreams, activeWorkers.size)
                            } else {
                                // No unclaimed blocks remain -> evaluate completion-aware suffix split!
                                val candidateUrl = selectCandidateUrl(
                                    knownUrls = snapshotUrls(urlLock, knownUrls),
                                    permanentlyExcluded = permanentlyExcludedUrls,
                                    failureCounts = perUrlFailureCounts,
                                    activeWorkers = activeWorkers.values,
                                    forSubRange = true,
                                    allowInBackoffFallback = false,
                                ) ?: break

                                val splitPlan = findBestSuffixSplit(
                                    candidateUrl = candidateUrl,
                                    activeWorkers = activeWorkers.values,
                                    map = map,
                                    nowMs = now,
                                    isDiscoveryDone = discoveryDone.get(),
                                ) ?: break

                                val permit = acquireWorkerPermit(primaryPermitBusy, control.priority) ?: break
                                val newWorkerId = nextWorkerId.getAndIncrement()

                                // Shrink target worker's assigned end before transferring suffix ownership.
                                val victim = splitPlan.victim
                                val oldEnd = victim.assignedEndExclusive.get()
                                if (victim.currentBlock.get() >= splitPlan.splitBlock ||
                                    !victim.assignedEndExclusive.compareAndSet(oldEnd, splitPlan.splitBlock)
                                ) {
                                    releaseWorkerPermit(primaryPermitBusy, permit)
                                    break
                                }

                                val transferred = map.transferSuffix(
                                    fromWorkerId = victim.id,
                                    toWorkerId = newWorkerId,
                                    toProviderUrl = candidateUrl,
                                    splitBlock = splitPlan.splitBlock,
                                    endBlockExclusive = oldEnd,
                                    nowMs = now,
                                )
                                if (transferred == null) {
                                    releaseWorkerPermit(primaryPermitBusy, permit)
                                    break
                                }

                                splitsPerformed++
                                launchWorker(
                                    scope = workerScope,
                                    workerId = newWorkerId,
                                    url = candidateUrl,
                                    startBlock = transferred.first,
                                    endBlockExclusive = transferred.last + 1,
                                    isHedge = false,
                                    permit = permit,
                                    primaryPermitBusy = primaryPermitBusy,
                                    pieceCid = pieceCid,
                                    totalBytes = totalBytes,
                                    map = map,
                                    channel = channel,
                                    activeWorkers = activeWorkers,
                                    permanentlyExcluded = permanentlyExcludedUrls,
                                    failureCounts = perUrlFailureCounts,
                                    recentErrors = recentErrors,
                                    wakeup = wakeup,
                                )
                                peakStreams = maxOf(peakStreams, activeWorkers.size)
                            }
                        }

                        // 4. Stage 4 Selective Stall & Endgame Hedging
                        if (!map.allCommitted()) {
                            val launchedHedge = maybeLaunchSelectiveHedge(
                                scope = workerScope,
                                nowMs = now,
                                priority = control.priority,
                                knownUrls = snapshotUrls(urlLock, knownUrls),
                                permanentlyExcluded = permanentlyExcludedUrls,
                                failureCounts = perUrlFailureCounts,
                                activeWorkers = activeWorkers,
                                hedgedBlocks = hedgedBlocks,
                                duplicateBudgetBytes = duplicateBudgetBytes,
                                nextWorkerId = nextWorkerId,
                                primaryPermitBusy = primaryPermitBusy,
                                pieceCid = pieceCid,
                                totalBytes = totalBytes,
                                map = map,
                                channel = channel,
                                recentErrors = recentErrors,
                                wakeup = wakeup,
                            )
                            if (launchedHedge) {
                                hedgesLaunched++
                                peakStreams = maxOf(peakStreams, activeWorkers.size)
                            }
                        }

                        if (map.allCommitted()) break

                        // 5. Check terminal failure condition: no active workers, discovery done, and nothing claimable
                        if (activeWorkers.isEmpty() && discoveryDone.get()) {
                            val retryCandidate = selectCandidateUrl(
                                knownUrls = snapshotUrls(urlLock, knownUrls),
                                permanentlyExcluded = permanentlyExcludedUrls,
                                failureCounts = perUrlFailureCounts,
                                activeWorkers = activeWorkers.values,
                                forSubRange = (firstUnclaimedBlockIndex(map) ?: 0) > 0 && map.blockCount > 1,
                                allowInBackoffFallback = true,
                            )
                            if (retryCandidate == null) {
                                val errSummary = synchronized(recentErrors) { recentErrors.joinToString("; ") }
                                throw PieceUnavailableException(
                                    "Multi-source retrieval failed for $pieceCid (${map.committedBlocks()}/${map.blockCount} blocks). " +
                                        "Attempts: $errSummary",
                                )
                            }
                        }

                        control.updateContiguousPrefix(map.contiguousCommittedPrefixBytes())

                        withTimeoutOrNull(COORDINATOR_TICK_MS) {
                            wakeup.receive()
                        }
                    }
                } finally {
                    discoveryJob?.cancel()
                    for (w in activeWorkers.values.toList()) {
                        w.abortCall()
                        w.job.cancel()
                    }
                    workerJob.cancel()
                }
            }

            channel.force(false)
            channel.close()
            raf.close()
            control.updateContiguousPrefix(totalBytes)

            if (target.length() != totalBytes) {
                target.delete()
                throw IOException("Assembled piece size mismatch: got ${target.length()}, expected $totalBytes")
            }

            if (shouldVerify) {
                val actualRoot = map.reconstructPieceRoot(parsedCid!!.treeHeight)
                if (!actualRoot.contentEquals(parsedCid!!.expectedRoot)) {
                    val contributors = map.distinctContributors()
                    target.delete()
                    throw MultiSourceIntegrityFailure(
                        contributors = contributors,
                        message = "PieceCIDv2 root mismatch after multi-source assembly for $pieceCid " +
                            "(contributors=${contributors.size})",
                    )
                }
                control.verifiedByRetriever = true
            }

            MultiSourceSummary(
                totalBytes = totalBytes,
                duplicateBytes = map.duplicateBytes(),
                contributors = map.distinctContributors(),
                peakConcurrentStreams = peakStreams.coerceAtLeast(1),
                splitsPerformed = splitsPerformed,
                hedgesLaunched = hedgesLaunched,
            )
        } catch (t: Throwable) {
            runCatching { channel.close() }
            runCatching { raf.close() }
            target.delete()
            throw t
        } finally {
            priorityListener.close()
        }
    }

    // ------------------------------------------------------------------ worker management

    private class ActiveWorker(
        val id: Int,
        val url: String,
        val origin: String,
        val startBlock: Int,
        endBlockExclusive: Int,
        val isHedge: Boolean,
        val createdAtMs: Long,
    ) {
        val assignedEndExclusive = AtomicInteger(endBlockExclusive)
        val currentBlock = AtomicInteger(startBlock)
        val bytesInCurrentBlock = AtomicInteger(0)
        val totalStreamedBytes = AtomicLong(0L)
        val bodyStartedAtMs = AtomicLong(0L)
        val lastProgressAtMs = AtomicLong(createdAtMs)
        val callRef = AtomicReference<Call?>(null)
        lateinit var job: Job

        fun abortCall() {
            callRef.get()?.cancel()
        }

        fun liveGoodputBps(stats: EndpointStats, nowMs: Long): Double {
            val snap = stats.snapshot(url)
            val prior = snap.predictedGoodputBps.coerceAtLeast(EndpointStats.MIN_GOODPUT_BPS)
            val bodyStart = bodyStartedAtMs.get()
            if (bodyStart <= 0L) return prior
            val streamed = totalStreamedBytes.get()
            val elapsedMs = nowMs - bodyStart
            if (elapsedMs < 25L && streamed < 4_096L) return prior

            val safeElapsedMs = elapsedMs.coerceAtLeast(1L)
            val sessionBps = (streamed.toDouble() * 1000.0 / safeElapsedMs.toDouble())
                .coerceIn(EndpointStats.MIN_GOODPUT_BPS, EndpointStats.MAX_GOODPUT_BPS)

            if (!snap.hasGoodputSample) {
                return sessionBps
            }

            // Blend in pace space (s/byte, harmonic mean) because remaining-time decisions
            // evaluate T = bytes / rate; arithmetic blending lets a fast prior mask a slow stream.
            val liveWeight = (safeElapsedMs.toDouble() / (safeElapsedMs.toDouble() + 100.0))
                .coerceIn(0.25, 0.92)
            val blendedPace = (liveWeight / sessionBps) + ((1.0 - liveWeight) / prior)
            return (1.0 / blendedPace).coerceIn(EndpointStats.MIN_GOODPUT_BPS, EndpointStats.MAX_GOODPUT_BPS)
        }
    }

    private fun Map<Int, ActiveWorker>.CountNonHedge(): Int =
        values.count { !it.isHedge }

    private fun acquireWorkerPermit(
        primaryPermitBusy: AtomicBoolean,
        priority: TransferPriority,
    ): WorkerPermitHandle? {
        if (primaryPermitBusy.compareAndSet(false, true)) {
            return WorkerPermitHandle(isPrimary = true, extraPermit = null)
        }
        val extra = scheduler.tryAcquire(priority) ?: return null
        return WorkerPermitHandle(isPrimary = false, extraPermit = extra)
    }

    private fun releaseWorkerPermit(
        primaryPermitBusy: AtomicBoolean,
        handle: WorkerPermitHandle,
    ) {
        if (handle.isPrimary) {
            primaryPermitBusy.set(false)
        } else {
            handle.extraPermit?.close()
        }
    }

    private class WorkerPermitHandle(
        val isPrimary: Boolean,
        val extraPermit: TransferScheduler.Permit?,
    )

    private fun launchWorker(
        scope: CoroutineScope,
        workerId: Int,
        url: String,
        startBlock: Int,
        endBlockExclusive: Int,
        isHedge: Boolean,
        permit: WorkerPermitHandle,
        primaryPermitBusy: AtomicBoolean,
        pieceCid: String,
        totalBytes: Long,
        map: LogicalBlockMap,
        channel: FileChannel,
        activeWorkers: ConcurrentHashMap<Int, ActiveWorker>,
        permanentlyExcluded: MutableSet<String>,
        failureCounts: ConcurrentHashMap<String, AtomicInteger>,
        recentErrors: MutableList<String>,
        wakeup: Channel<Unit>,
    ) {
        val now = clockMs()
        val worker = ActiveWorker(
            id = workerId,
            url = url,
            origin = endpointStats.originKey(url),
            startBlock = startBlock,
            endBlockExclusive = endBlockExclusive,
            isHedge = isHedge,
            createdAtMs = now,
        )
        activeWorkers[workerId] = worker
        val job = scope.launch {
            val streamSlot = endpointStats.acquireStreamSlot(url)
            try {
                executeWorkerStream(
                    worker = worker,
                    pieceCid = pieceCid,
                    totalBytes = totalBytes,
                    map = map,
                    channel = channel,
                    permanentlyExcluded = permanentlyExcluded,
                    failureCounts = failureCounts,
                    recentErrors = recentErrors,
                    wakeup = wakeup,
                )
            } finally {
                if (!isHedge) {
                    map.releaseWorkerBlocks(workerId, worker.currentBlock.get(), endBlockExclusive)
                }
                activeWorkers.remove(workerId, worker)
                streamSlot.close()
                releaseWorkerPermit(primaryPermitBusy, permit)
                wakeup.trySend(Unit)
            }
        }
        worker.job = job
    }

    private fun executeWorkerStream(
        worker: ActiveWorker,
        pieceCid: String,
        totalBytes: Long,
        map: LogicalBlockMap,
        channel: FileChannel,
        permanentlyExcluded: MutableSet<String>,
        failureCounts: ConcurrentHashMap<String, AtomicInteger>,
        recentErrors: MutableList<String>,
        wakeup: Channel<Unit>,
    ) {
        val initialEnd = worker.assignedEndExclusive.get()
        if (worker.startBlock >= initialEnd) return

        val (startByte, endByteInclusive) = map.byteRangeForBlocks(worker.startBlock, initialEnd)
        val isSubRange = startByte > 0L || endByteInclusive < totalBytes - 1L

        val req = Request.Builder()
            .url(worker.url)
            .header("Accept-Encoding", "identity")
            .header("Range", "bytes=$startByte-$endByteInclusive")
            .get()
            .build()

        val call = http.newCall(req)
        worker.callRef.set(call)
        val reqStartedNs = System.nanoTime()

        try {
            call.execute().use { resp ->
                val headerRttMs = ((System.nanoTime() - reqStartedNs) / 1_000_000L).coerceAtLeast(1L)

                if (resp.code == 200) {
                    // We explicitly sent a Range header; 200 OK proves this origin ignores Range!
                    endpointStats.recordRangeUnsupported(worker.url)
                    if (isSubRange) {
                        recordError(
                            recentErrors,
                            "${worker.url} -> ignored Range [$startByte-$endByteInclusive] with 200 OK",
                        )
                        return
                    }
                }

                val rejection = validatePieceRangeHeaders(
                    response = resp,
                    pieceCid = pieceCid,
                    expectedStart = startByte,
                    expectedEndInclusive = endByteInclusive,
                    expectedTotal = totalBytes,
                )
                if (rejection != null) {
                    when {
                        resp.code == 404 || resp.code == 410 -> permanentlyExcluded += worker.url
                        resp.code == 429 -> {
                            val retrySec = resp.header("Retry-After")?.trim()?.toLongOrNull()
                            endpointStats.recordRateLimit(worker.url, retrySec?.times(1000L))
                            incrementFailure(failureCounts, worker.url)
                        }
                        resp.code >= 500 -> {
                            endpointStats.recordTransientFailure(worker.url)
                            incrementFailure(failureCounts, worker.url)
                        }
                        else -> {
                            // Misconfigured HTML/Content-Range/Content-Length response on this URL.
                            permanentlyExcluded += worker.url
                        }
                    }
                    recordError(recentErrors, "${worker.url} -> $rejection")
                    return
                }

                if (resp.code == 206) {
                    endpointStats.recordRangeSupported(worker.url)
                }

                val body = resp.body ?: throw IOException("Empty response body")
                val bodyStartNs = System.nanoTime()
                val nowAtBody = clockMs()
                worker.bodyStartedAtMs.set(nowAtBody)
                worker.lastProgressAtMs.set(nowAtBody)

                val blockBuf = ByteArray(map.blockSize)
                var abortedCleanlyForSplitOrOverlap = false

                body.byteStream().use { input ->
                    for (blockIdx in worker.startBlock until initialEnd) {
                        if (blockIdx >= worker.assignedEndExclusive.get() || map.isCommitted(blockIdx)) {
                            abortedCleanlyForSplitOrOverlap = true
                            call.cancel()
                            break
                        }

                        worker.currentBlock.set(blockIdx)
                        worker.bytesInCurrentBlock.set(0)
                        val expectedLen = map.blockLength(blockIdx)
                        var filled = 0

                        while (filled < expectedLen) {
                            if (blockIdx >= worker.assignedEndExclusive.get() || map.isCommitted(blockIdx)) {
                                map.recordDroppedPartialBytes(filled.toLong())
                                abortedCleanlyForSplitOrOverlap = true
                                call.cancel()
                                break
                            }
                            val toRead = minOf(READ_CHUNK_BYTES, expectedLen - filled)
                            val n = input.read(blockBuf, filled, toRead)
                            if (n < 0) {
                                throw IOException(
                                    "Unexpected EOF in block $blockIdx ($filled/$expectedLen bytes)",
                                )
                            }
                            if (n > 0) {
                                filled += n
                                worker.bytesInCurrentBlock.set(filled)
                                worker.totalStreamedBytes.addAndGet(n.toLong())
                                worker.lastProgressAtMs.set(clockMs())
                            }
                        }

                        if (abortedCleanlyForSplitOrOverlap) break

                        map.tryCommitBlock(
                            channel = channel,
                            blockIndex = blockIdx,
                            data = blockBuf,
                            offset = 0,
                            length = expectedLen,
                            workerId = worker.id,
                            providerUrl = worker.url,
                        )
                        worker.bytesInCurrentBlock.set(0)
                        worker.currentBlock.set(blockIdx + 1)
                        wakeup.trySend(Unit)
                    }
                }

                val bodyDurationMs = ((System.nanoTime() - bodyStartNs) / 1_000_000L).coerceAtLeast(1L)
                val streamed = worker.totalStreamedBytes.get()
                if (streamed > 0L) {
                    endpointStats.recordTransferSuccess(
                        url = worker.url,
                        bytes = streamed,
                        headerRttMs = headerRttMs,
                        bodyDurationMs = bodyDurationMs,
                        protocol = resp.protocol,
                        wasRange206 = resp.code == 206,
                    )
                }
            }
        } catch (ce: CancellationException) {
            throw ce
        } catch (e: Exception) {
            if (!call.isCanceled()) {
                endpointStats.recordTransientFailure(worker.url)
                incrementFailure(failureCounts, worker.url)
                recordError(recentErrors, "${worker.url} -> ${e.javaClass.simpleName}: ${e.message}")
            }
        }
    }

    // ------------------------------------------------------------------ scheduling heuristics

    private fun chooseExtentBlocks(
        url: String,
        map: LogicalBlockMap,
        knownCount: Int,
        targetStreams: Int,
    ): Int {
        val rem = map.remainingBlocks().coerceAtLeast(1)
        if (knownCount <= 1 || targetStreams <= 1) {
            return rem
        }
        val snap = endpointStats.snapshot(url)
        val fairShare = ceil(rem.toDouble() / targetStreams.toDouble()).toInt().coerceAtLeast(1)
        return when (snap.protocolHint) {
            ProtocolHint.HTTP_2_PLUS -> fairShare.coerceAtMost(MAX_HTTP2_MULTI_EXTENT_BLOCKS)
            ProtocolHint.HTTP_1_1, ProtocolHint.UNKNOWN -> fairShare.coerceAtMost(MAX_HTTP1_MULTI_EXTENT_BLOCKS)
        }
    }

    private fun selectCandidateUrl(
        knownUrls: List<String>,
        permanentlyExcluded: Set<String>,
        failureCounts: Map<String, AtomicInteger>,
        activeWorkers: Collection<ActiveWorker>,
        forSubRange: Boolean,
        allowInBackoffFallback: Boolean,
    ): String? {
        if (knownUrls.isEmpty()) return null
        val activePerOrigin = HashMap<String, Int>()
        for (w in activeWorkers) {
            activePerOrigin[w.origin] = (activePerOrigin[w.origin] ?: 0) + 1
        }

        var bestHealthyUrl: String? = null
        var bestHealthyScore = Double.POSITIVE_INFINITY
        var bestBackoffUrl: String? = null
        var bestBackoffScore = Double.POSITIVE_INFINITY

        for (url in knownUrls) {
            if (url in permanentlyExcluded) continue
            val fails = failureCounts[url]?.get() ?: 0
            if (fails >= MAX_TRANSIENT_FAILURES_PER_URL) continue

            val origin = endpointStats.originKey(url)
            val originBusy = activePerOrigin[origin] ?: 0
            if (originBusy >= config.maxStreamsPerProvider) continue

            val snap = endpointStats.snapshot(url)
            if (forSubRange && snap.rangeCapability == RangeCapability.UNSUPPORTED_200) continue

            // Never open a 2nd parallel stream on the same origin until 206 support is proven.
            if (originBusy >= 1 && snap.rangeCapability != RangeCapability.VERIFIED_206) continue

            // Strongly prefer unused healthy providers before opening extra streams on busy origins.
            val busyPenalty = originBusy * 450.0
            val score = endpointStats.selectionScore(url, mapBlockRefBytes()) + busyPenalty

            if (!snap.inBackoff) {
                if (score < bestHealthyScore) {
                    bestHealthyScore = score
                    bestHealthyUrl = url
                }
            } else if (allowInBackoffFallback && score < bestBackoffScore) {
                bestBackoffScore = score
                bestBackoffUrl = url
            }
        }
        return bestHealthyUrl ?: bestBackoffUrl
    }

    private data class SplitPlan(
        val victim: ActiveWorker,
        val splitBlock: Int,
        val predictedSavingMs: Double,
    )

    private fun findBestSuffixSplit(
        candidateUrl: String,
        activeWorkers: Collection<ActiveWorker>,
        map: LogicalBlockMap,
        nowMs: Long,
        isDiscoveryDone: Boolean,
    ): SplitPlan? {
        val snapJ = endpointStats.snapshot(candidateUrl)
        if (snapJ.inBackoff || snapJ.rangeCapability == RangeCapability.UNSUPPORTED_200) return null
        val candidateOrigin = snapJ.origin

        val startJMs = snapJ.predictedStartLatencyMs
        val baseRateJBps = snapJ.predictedGoodputBps.coerceAtLeast(EndpointStats.MIN_GOODPUT_BPS)
        val minSplitTailBytes = minOf(map.blockSize.toLong(), map.totalBytes / 2L).coerceAtLeast(1L)
        val marginMs = config.splitBenefitMargin.toMillis().toDouble()

        var best: SplitPlan? = null

        for (w in activeWorkers) {
            if (w.isHedge) continue
            if (candidateOrigin == w.origin) {
                // Do not cannibalize targetStreams with same-origin splits while provider discovery
                // is still probing distinct SPs, or over HTTP/2+ where streams share one TCP connection.
                if (!isDiscoveryDone || snapJ.protocolHint == ProtocolHint.HTTP_2_PLUS) continue
            }
            val cur = w.currentBlock.get()
            val end = w.assignedEndExclusive.get()
            val earliestSplit = cur + 1
            if (end - earliestSplit < 1) continue

            val remInCur = if (cur in 0 until map.blockCount) {
                (map.blockLength(cur) - w.bytesInCurrentBlock.get()).coerceAtLeast(0).toLong()
            } else {
                0L
            }
            val remAfterCur = map.bytesInBlockRange(earliestSplit, end)
            val totalRemBytes = remInCur + remAfterCur
            if (totalRemBytes <= minSplitTailBytes) continue

            val rateWBps = w.liveGoodputBps(endpointStats, nowMs).coerceAtLeast(EndpointStats.MIN_GOODPUT_BPS)
            val rateJBps = if (candidateOrigin == w.origin && !snapJ.hasGoodputSample) {
                rateWBps
            } else {
                baseRateJBps
            }
            val tKeepMs = totalRemBytes.toDouble() * 1000.0 / rateWBps

            // Continuous optimum balancing x / B_w == T_start_j + (R - x) / B_j
            val xOptBytes = (rateWBps * (totalRemBytes.toDouble() + rateJBps * (startJMs / 1000.0))) /
                (rateWBps + rateJBps)
            val approxBlocksForW = ((xOptBytes - remInCur.toDouble()) / map.blockSize.toDouble()).toInt()
            val centerBlock = (earliestSplit + approxBlocksForW).coerceIn(earliestSplit, end - 1)
            val midBlock = (earliestSplit + end) / 2

            val candidatesToTest = intArrayOf(
                (centerBlock - 1).coerceIn(earliestSplit, end - 1),
                centerBlock,
                (centerBlock + 1).coerceIn(earliestSplit, end - 1),
                midBlock.coerceIn(earliestSplit, end - 1),
            )

            for (splitBlock in candidatesToTest) {
                val giveBytes = map.bytesInBlockRange(splitBlock, end)
                if (giveBytes < minSplitTailBytes) continue
                val keepBytes = totalRemBytes - giveBytes

                val tWMs = keepBytes.toDouble() * 1000.0 / rateWBps
                val tJMs = startJMs + (giveBytes.toDouble() * 1000.0 / rateJBps)
                val tSplitMs = maxOf(tWMs, tJMs)
                val savingMs = tKeepMs - tSplitMs

                if (savingMs > marginMs && (best == null || savingMs > best.predictedSavingMs)) {
                    best = SplitPlan(victim = w, splitBlock = splitBlock, predictedSavingMs = savingMs)
                }
            }
        }
        return best
    }

    private fun maybeLaunchSelectiveHedge(
        scope: CoroutineScope,
        nowMs: Long,
        priority: TransferPriority,
        knownUrls: List<String>,
        permanentlyExcluded: MutableSet<String>,
        failureCounts: ConcurrentHashMap<String, AtomicInteger>,
        activeWorkers: ConcurrentHashMap<Int, ActiveWorker>,
        hedgedBlocks: MutableSet<Int>,
        duplicateBudgetBytes: Long,
        nextWorkerId: AtomicInteger,
        primaryPermitBusy: AtomicBoolean,
        pieceCid: String,
        totalBytes: Long,
        map: LogicalBlockMap,
        channel: FileChannel,
        recentErrors: MutableList<String>,
        wakeup: Channel<Unit>,
    ): Boolean {
        val inFlightHedgeBytes = activeWorkers.values
            .filter { it.isHedge }
            .sumOf { map.bytesInBlockRange(it.currentBlock.get().coerceAtMost(map.blockCount - 1), it.assignedEndExclusive.get()) }
        val usedDupBytes = map.duplicateBytes() + inFlightHedgeBytes
        if (usedDupBytes >= duplicateBudgetBytes) return false

        val stallThresholdMs = if (priority == TransferPriority.FOREGROUND) {
            config.stallTimeout.toMillis()
        } else {
            (config.stallTimeout.toMillis() * 3L) / 2L
        }

        // 1. Stall detector on active non-hedge workers
        for (w in activeWorkers.values.toList()) {
            if (w.isHedge) continue
            val idleMs = nowMs - w.lastProgressAtMs.get()
            if (idleMs < stallThresholdMs) continue

            val cur = w.currentBlock.get()
            val end = w.assignedEndExclusive.get()
            if (cur >= end || cur !in 0 until map.blockCount || map.isCommitted(cur)) continue

            val altUrl = selectAlternateUrl(
                knownUrls = knownUrls,
                permanentlyExcluded = permanentlyExcluded,
                failureCounts = failureCounts,
                activeWorkers = activeWorkers.values,
                excludeOrigin = w.origin,
                forSubRange = cur > 0 || map.blockCount > 1,
            ) ?: continue

            // Release unstarted tail [cur + 1, end) back to Unclaimed with zero duplicate bytes!
            if (end > cur + 1 && w.assignedEndExclusive.compareAndSet(end, cur + 1)) {
                map.releaseWorkerBlocks(w.id, cur + 1, end)
            }

            if (cur !in hedgedBlocks) {
                val blockLen = map.blockLength(cur).toLong()
                if (usedDupBytes + blockLen <= duplicateBudgetBytes) {
                    val permit = acquireWorkerPermit(primaryPermitBusy, priority) ?: return false
                    hedgedBlocks += cur
                    launchWorker(
                        scope = scope,
                        workerId = nextWorkerId.getAndIncrement(),
                        url = altUrl,
                        startBlock = cur,
                        endBlockExclusive = cur + 1,
                        isHedge = true,
                        permit = permit,
                        primaryPermitBusy = primaryPermitBusy,
                        pieceCid = pieceCid,
                        totalBytes = totalBytes,
                        map = map,
                        channel = channel,
                        activeWorkers = activeWorkers,
                        permanentlyExcluded = permanentlyExcluded,
                        failureCounts = failureCounts,
                        recentErrors = recentErrors,
                        wakeup = wakeup,
                    )
                    // If completely frozen for >= 2x stall threshold, abort the stuck socket too.
                    if (idleMs >= stallThresholdMs * 2L) {
                        w.abortCall()
                    }
                    return true
                }
            }
        }

        // 2. Endgame straggler hedge on final uncommitted blocks
        if (!map.hasUnclaimedBlocks() && map.remainingBlocks() in 1..config.maxStreamsPerPiece) {
            val ratioThreshold = if (priority == TransferPriority.FOREGROUND) 1.5 else 2.2
            val minSavingMs = if (priority == TransferPriority.FOREGROUND) 100.0 else 250.0

            for (w in activeWorkers.values.toList()) {
                if (w.isHedge) continue
                if (nowMs - w.createdAtMs < 60L) continue
                val cur = w.currentBlock.get()
                val end = w.assignedEndExclusive.get()
                if (end != cur + 1 || cur !in 0 until map.blockCount || cur in hedgedBlocks || map.isCommitted(cur)) {
                    continue
                }

                val altUrl = selectAlternateUrl(
                    knownUrls = knownUrls,
                    permanentlyExcluded = permanentlyExcluded,
                    failureCounts = failureCounts,
                    activeWorkers = activeWorkers.values,
                    excludeOrigin = w.origin,
                    forSubRange = cur > 0 || map.blockCount > 1,
                ) ?: continue

                val blockBytes = map.blockLength(cur).toLong()
                if (usedDupBytes + blockBytes > duplicateBudgetBytes) continue

                val remBytes = (blockBytes - w.bytesInCurrentBlock.get().toLong()).coerceAtLeast(0L)
                val rateW = w.liveGoodputBps(endpointStats, nowMs).coerceAtLeast(EndpointStats.MIN_GOODPUT_BPS)
                val tRemainMs = remBytes.toDouble() * 1000.0 / rateW
                val tAltMs = endpointStats.snapshot(altUrl).predictedTimeMs(blockBytes, includeStartup = true)

                if (tRemainMs > tAltMs * ratioThreshold && (tRemainMs - tAltMs) > minSavingMs) {
                    val permit = acquireWorkerPermit(primaryPermitBusy, priority) ?: return false
                    hedgedBlocks += cur
                    launchWorker(
                        scope = scope,
                        workerId = nextWorkerId.getAndIncrement(),
                        url = altUrl,
                        startBlock = cur,
                        endBlockExclusive = cur + 1,
                        isHedge = true,
                        permit = permit,
                        primaryPermitBusy = primaryPermitBusy,
                        pieceCid = pieceCid,
                        totalBytes = totalBytes,
                        map = map,
                        channel = channel,
                        activeWorkers = activeWorkers,
                        permanentlyExcluded = permanentlyExcluded,
                        failureCounts = failureCounts,
                        recentErrors = recentErrors,
                        wakeup = wakeup,
                    )
                    return true
                }
            }
        }
        return false
    }

    private fun selectAlternateUrl(
        knownUrls: List<String>,
        permanentlyExcluded: Set<String>,
        failureCounts: Map<String, AtomicInteger>,
        activeWorkers: Collection<ActiveWorker>,
        excludeOrigin: String,
        forSubRange: Boolean,
    ): String? {
        val filtered = knownUrls.filter { endpointStats.originKey(it) != excludeOrigin }
        return selectCandidateUrl(
            knownUrls = filtered,
            permanentlyExcluded = permanentlyExcluded,
            failureCounts = failureCounts,
            activeWorkers = activeWorkers,
            forSubRange = forSubRange,
            allowInBackoffFallback = false,
        )
    }

    private fun mapBlockRefBytes(): Long = config.logicalBlockBytes.toLong()

    private fun snapshotUrls(lock: Any, set: Set<String>): List<String> =
        synchronized(lock) { set.toList() }

    private fun firstUnclaimedBlockIndex(map: LogicalBlockMap): Int? {
        for (i in 0 until map.blockCount) {
            if (map.stateOf(i) === LogicalBlockMap.BlockState.Unclaimed) return i
        }
        return null
    }

    private fun allBlocksCommittedInRange(map: LogicalBlockMap, start: Int, endExclusive: Int): Boolean {
        for (i in start.coerceAtLeast(0) until endExclusive.coerceAtMost(map.blockCount)) {
            if (!map.isCommitted(i)) return false
        }
        return true
    }

    private fun currentTotalProgressBytes(
        map: LogicalBlockMap,
        workers: Collection<ActiveWorker>,
    ): Long {
        var inFlight = 0L
        for (w in workers) {
            if (!w.isHedge) {
                val cur = w.currentBlock.get()
                if (cur in 0 until map.blockCount && !map.isCommitted(cur)) {
                    inFlight += w.bytesInCurrentBlock.get().toLong()
                }
            }
        }
        return map.committedBytes() + inFlight
    }

    private fun incrementFailure(map: ConcurrentHashMap<String, AtomicInteger>, url: String) {
        map.computeIfAbsent(url) { AtomicInteger(0) }.incrementAndGet()
    }

    private fun recordError(errors: MutableList<String>, msg: String) {
        synchronized(errors) {
            if (errors.size < 24) errors += msg
        }
    }

    companion object {
        private const val COORDINATOR_TICK_MS = 50L
        private const val GOODPUT_WINDOW_MS = 200L
        private const val MIN_MARGINAL_GOODPUT_GAIN = 0.12
        private const val READ_CHUNK_BYTES = 32 * 1024
        private const val MAX_HTTP1_MULTI_EXTENT_BLOCKS = 12
        private const val MAX_HTTP2_MULTI_EXTENT_BLOCKS = 24
        private const val MAX_TRANSIENT_FAILURES_PER_URL = 3
    }
}
