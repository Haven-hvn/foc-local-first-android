package cloud.filecoin.foc.cache

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import okhttp3.Call
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import java.io.File
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * "Network on miss" side of the local-first design. Implements the three
 * retrieval paths documented at
 * https://docs.filecoin.cloud/core-concepts/retrieval/ :
 *
 *   1. **Direct SP `/piece` retrieval** (default): `GET {serviceUrl}/piece/{pieceCid}`.
 *      No egress charge. Supports adaptive multi-source HTTP `Range` striping across
 *      multiple providers via [ExtentCoordinator] when piece size `>= minStripeBytes`.
 *   2. **FilBeam CDN `/piece` retrieval** (opt-in via `withCDN` and governed by [CdnPolicy]):
 *      `GET https://<address>.filbeam.io/<pieceCid>` (mainnet) or
 *      `<address>.calibration.filbeam.io` (calibration). Metered egress; excluded from
 *      bulk multi-source striping unless [CdnPolicy.BULK_ALLOWED] is configured.
 *   3. **IPFS `/ipfs` retrieval** (opt-in via `withIPFSIndexing`):
 *      Single-stream fallback path (never striped with raw CAR `/piece` ranges).
 *
 * ### Integrity Verification
 *
 * When [Config.verificationMode] requires it (default STRICT), [PieceRef.pieceCid] is validated
 * up-front before any network request, and every retrieval path—multi-source SP striping,
 * single-stream SP, IPFS gateway, or FilBeam CDN fallback—is cryptographically verified
 * against its FRC-0069 `fr32-sha256-trunc254-padbintree` Merkle root before succeeding.
 */
@OptIn(ExperimentalCoroutinesApi::class)
internal class RemoteStore(
    private val config: Config,
    private val resolver: ProviderResolver? =
        if (config.enableProviderLookup)
            ProviderResolver(config.routingEndpoint, config.routingTimeout.toMillis())
        else null,
    internal val scheduler: TransferScheduler =
        TransferScheduler(config.maxGlobalStreams, config.reservedForegroundStreams),
    internal val endpointStats: EndpointStats = EndpointStats(),
) : Retriever {

    private val http: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(config.fetchTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .readTimeout(config.fetchTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .build()

    private val probeHttp: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(config.routingTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .readTimeout(config.routingTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .callTimeout(config.routingTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .build()

    private val registryDelegate = lazy {
        FilecoinRegistry(config, endpointStats = endpointStats)
    }
    internal val registry: FilecoinRegistry by registryDelegate

    private val extentCoordinator: ExtentCoordinator by lazy {
        ExtentCoordinator(
            config = config,
            http = http,
            scheduler = scheduler,
            endpointStats = endpointStats,
        )
    }

    @Volatile
    internal var lastMultiSourceSummary: MultiSourceSummary? = null

    internal fun onNetworkChanged() {
        endpointStats.onNetworkChanged()
        runCatching { http.connectionPool.evictAll() }
        runCatching { probeHttp.connectionPool.evictAll() }
        if (registryDelegate.isInitialized()) {
            registry.onNetworkChanged()
        }
    }

    internal suspend fun warmup(chains: List<FocChain>) {
        if (!config.enableChainProviderResolution) return
        for (chain in chains) {
            runCatching { registry.allProviders(chain) }
        }
    }

    override suspend fun probe(ref: PieceRef): Boolean = withContext(Dispatchers.IO) {
        coroutineScope {
            val policy = config.effectiveCdnPolicy
            val beam = if (ref.cdnEnabled && policy != CdnPolicy.DISABLED) ref.filBeamUrl else null

            if (beam != null && policy == CdnPolicy.BULK_ALLOWED && probeUrl(beam, ref.pieceCid)) {
                return@coroutineScope true
            }

            val registryJob = if (ref.providerServiceUrls.isEmpty() && config.enableChainProviderResolution) {
                async { registry.findAnyProvider(ref.chain, ref.pieceCid) }
            } else {
                null
            }

            if (registryJob?.await() != null) return@coroutineScope true

            val explicitPrimary = buildExplicitPrimaryUrls(ref) + buildIpfsCandidateUrls(ref)
            if (explicitPrimary.isNotEmpty()) {
                val winner = downloadOrProbeHeaderWinner(
                    initialCandidates = endpointStats.rankUrls(explicitPrimary).map { Candidate(it, 0L) },
                    pieceCid = ref.pieceCid,
                    errors = mutableListOf(),
                )
                if (winner != null) {
                    winner.second.close()
                    return@coroutineScope true
                }
            }

            beam != null && probeUrl(beam, ref.pieceCid)
        }
    }

    private fun probeUrl(url: String, pieceCid: String): Boolean = try {
        val req = Request.Builder()
            .url(url)
            .header("Accept-Encoding", "identity")
            .get()
            .build()
        val startedNs = System.nanoTime()
        probeHttp.newCall(req).execute().use { resp ->
            val rttMs = ((System.nanoTime() - startedNs) / 1_000_000L).coerceAtLeast(1L)
            val ok = validatePieceResponseHeaders(resp, pieceCid) == null
            if (ok) endpointStats.recordHeaderSuccess(url, rttMs, resp.protocol)
            ok
        }
    } catch (_: Exception) {
        false
    }

    override suspend fun fetch(ref: PieceRef): ByteArray = withContext(Dispatchers.IO) {
        val tmp = File.createTempFile("foc-", ".fetch", config.cacheDir.apply { mkdirs() })
        try {
            fetchTo(ref, tmp, TransferControl(TransferPriority.FOREGROUND))
            tmp.readBytes()
        } finally {
            tmp.delete()
        }
    }

    override suspend fun fetchTo(ref: PieceRef, target: File) {
        fetchTo(ref, target, TransferControl(TransferPriority.FOREGROUND))
    }

    override suspend fun fetchTo(
        ref: PieceRef,
        target: File,
        control: TransferControl,
    ): Unit = withContext(Dispatchers.IO) {
        val parsedCid = config.parsedCidFor(ref)

        scheduler.withPermit(control) {
            val policy = config.effectiveCdnPolicy
            val beamUrl = if (ref.cdnEnabled && policy != CdnPolicy.DISABLED) ref.filBeamUrl else null
            val includeBeamInRawPool = beamUrl != null && policy == CdnPolicy.BULK_ALLOWED

            val explicitRawUrls = LinkedHashSet<String>()
            if (includeBeamInRawPool) {
                explicitRawUrls += beamUrl
            }
            explicitRawUrls += buildExplicitPrimaryUrls(ref)
            val rankedInitialRaw = endpointStats.rankUrls(explicitRawUrls, parsedCid?.rawSize ?: 1_040_384L)

            val canStreamRegistry = ref.providerServiceUrls.isEmpty() && config.enableChainProviderResolution
            val ipfsUrls = buildIpfsCandidateUrls(ref)

            val fallbackBeamUrl = if (beamUrl != null && !includeBeamInRawPool) beamUrl else null

            if (rankedInitialRaw.isEmpty() && !canStreamRegistry && ipfsUrls.isEmpty() && fallbackBeamUrl == null) {
                throw PieceUnavailableException(
                    "No candidate endpoints for piece ${ref.pieceCid} " +
                        "(providers=${ref.providerServiceUrls.size}, " +
                        "cdn=${ref.cdnEnabled}, ipfs=${ref.ipfsIndexed})",
                )
            }

            val errors = mutableListOf<String>()
            val integrityFailures = mutableListOf<PieceIntegrityMismatchException>()
            val expectedSize = parsedCid?.rawSize
            val knownPieceBytes = expectedSize ?: ref.size.takeIf { it > 0L }
            if (knownPieceBytes != null) {
                control.updateKnownTotalBytes(knownPieceBytes)
            }

            val useMultiSource = config.enableMultiSource &&
                knownPieceBytes != null &&
                knownPieceBytes >= config.minStripeBytes &&
                (rankedInitialRaw.isNotEmpty() || canStreamRegistry)

            // ---------------------------------------------------------- Pool 1: Raw /piece endpoints
            if (useMultiSource) {
                val collectedRawUrls = LinkedHashSet<String>(rankedInitialRaw)
                val rawUrlFlow: Flow<String>? = if (canStreamRegistry) {
                    registry.discoverProviders(ref.chain, ref.pieceCid)
                        .map { p ->
                            val u = pieceUrl(p.serviceUrl, ref.pieceCid)
                            synchronized(collectedRawUrls) { collectedRawUrls += u }
                            u
                        }
                } else {
                    null
                }

                try {
                    val summary = extentCoordinator.download(
                        pieceCid = ref.pieceCid,
                        parsedCid = parsedCid,
                        totalBytes = knownPieceBytes,
                        target = target,
                        control = control,
                        initialUrls = rankedInitialRaw,
                        discoveryFlow = rawUrlFlow,
                    )
                    control.multiSourceSummary = summary
                    lastMultiSourceSummary = summary
                    return@withPermit
                } catch (ce: CancellationException) {
                    throw ce
                } catch (msMismatch: MultiSourceIntegrityFailure) {
                    target.delete()
                    val contributors = msMismatch.contributors
                    val allKnownRaw = synchronized(collectedRawUrls) { collectedRawUrls.toList() }

                    val recoveryCandidates: List<Candidate> = if (contributors.size == 1) {
                        val culprit = contributors.single()
                        endpointStats.recordSoloCorruption(culprit)
                        recordError(errors, "$culprit -> solo multi-source root mismatch")
                        endpointStats.rankUrls(allKnownRaw.filter { it != culprit }).map { Candidate(it, 0L) }
                    } else {
                        // Multi-provider mismatch does NOT localize which contributor sent bad bytes:
                        // mark contributors mildly suspect, try non-contributors first, then solo-verify
                        // contributors one by one so any honest provider recovers cleanly.
                        contributors.forEach { endpointStats.recordMultiSourceSuspect(it) }
                        recordError(errors, "multi-source root mismatch across ${contributors.size} contributors; running solo recovery")
                        val nonContributors = endpointStats.rankUrls(allKnownRaw.filter { it !in contributors })
                        val orderedContributors = endpointStats.rankUrls(contributors)
                        (nonContributors + orderedContributors).map { Candidate(it, 0L) }
                    }

                    if (recoveryCandidates.isNotEmpty() &&
                        downloadSingleStreamReactive(
                            initialCandidates = recoveryCandidates,
                            discoveryFlow = null,
                            pieceCid = ref.pieceCid,
                            parsedCid = parsedCid,
                            expectedSize = expectedSize,
                            target = target,
                            control = control,
                            errors = errors,
                            integrityFailures = integrityFailures,
                        )
                    ) {
                        return@withPermit
                    }
                    if (integrityFailures.isEmpty()) {
                        integrityFailures += PieceIntegrityMismatchException(msMismatch.message ?: "PieceCIDv2 root mismatch")
                    }
                } catch (unavailable: PieceUnavailableException) {
                    target.delete()
                    recordError(errors, unavailable.message ?: "multi-source failed")
                    // If raw SPs exist but rejected Range sub-requests with 200 OK, fall back to
                    // verified whole-piece 200 OK download before spending metered CDN or failing.
                    val nonRangeRaw = synchronized(collectedRawUrls) {
                        collectedRawUrls.filter {
                            endpointStats.snapshot(it).rangeCapability == RangeCapability.UNSUPPORTED_200
                        }
                    }
                    if (nonRangeRaw.isNotEmpty() &&
                        downloadSingleStreamReactive(
                            initialCandidates = endpointStats.rankUrls(nonRangeRaw).map { Candidate(it, 0L) },
                            discoveryFlow = null,
                            pieceCid = ref.pieceCid,
                            parsedCid = parsedCid,
                            expectedSize = expectedSize,
                            target = target,
                            control = control,
                            errors = errors,
                            integrityFailures = integrityFailures,
                        )
                    ) {
                        return@withPermit
                    }
                }
            } else if (rankedInitialRaw.isNotEmpty() || canStreamRegistry) {
                val initialSingle = ArrayList<Candidate>()
                rankedInitialRaw.forEach { initialSingle += Candidate(it, 0L) }

                // Under LATENCY_ASSIST on FOREGROUND small-piece reads, allow FilBeam to join after delay
                var latencyAssistIncluded = false
                if (fallbackBeamUrl != null &&
                    policy == CdnPolicy.LATENCY_ASSIST &&
                    control.priority == TransferPriority.FOREGROUND &&
                    (initialSingle.isNotEmpty() || canStreamRegistry)
                ) {
                    initialSingle += Candidate(fallbackBeamUrl, extraDelayMs = config.cdnLatencyAssistDelay.toMillis())
                    latencyAssistIncluded = true
                }

                val streamFlow: Flow<Candidate>? = if (canStreamRegistry) {
                    registry.discoverProviders(ref.chain, ref.pieceCid)
                        .map { Candidate(pieceUrl(it.serviceUrl, ref.pieceCid), 0L) }
                } else {
                    null
                }

                if (downloadSingleStreamReactive(
                        initialCandidates = initialSingle,
                        discoveryFlow = streamFlow,
                        pieceCid = ref.pieceCid,
                        parsedCid = parsedCid,
                        expectedSize = expectedSize,
                        target = target,
                        control = control,
                        errors = errors,
                        integrityFailures = integrityFailures,
                    )
                ) {
                    return@withPermit
                }

                // Avoid re-running fallbackBeamUrl below if LATENCY_ASSIST already tried it and failed
                if (latencyAssistIncluded && ipfsUrls.isEmpty()) {
                    target.delete()
                    if (integrityFailures.isNotEmpty()) throw integrityFailures.last()
                    throw PieceUnavailableException(
                        "No endpoint could serve piece ${ref.pieceCid}. Attempts: ${errors.joinToString("; ")}",
                    )
                }
            }

            // ---------------------------------------------------------- Pool 2: IPFS single-stream fallback
            if (ipfsUrls.isNotEmpty()) {
                val ipfsCandidates = endpointStats.rankUrls(ipfsUrls).map { Candidate(it, 0L) }
                if (downloadSingleStreamReactive(
                        initialCandidates = ipfsCandidates,
                        discoveryFlow = null,
                        pieceCid = ref.pieceCid,
                        parsedCid = parsedCid,
                        expectedSize = expectedSize,
                        target = target,
                        control = control,
                        errors = errors,
                        integrityFailures = integrityFailures,
                    )
                ) {
                    return@withPermit
                }
            }

            // ---------------------------------------------------------- Pool 3: Metered CDN fallback
            if (fallbackBeamUrl != null) {
                if (downloadSingleStreamReactive(
                        initialCandidates = listOf(Candidate(fallbackBeamUrl, 0L)),
                        discoveryFlow = null,
                        pieceCid = ref.pieceCid,
                        parsedCid = parsedCid,
                        expectedSize = expectedSize,
                        target = target,
                        control = control,
                        errors = errors,
                        integrityFailures = integrityFailures,
                    )
                ) {
                    return@withPermit
                }
            }

            target.delete()
            if (integrityFailures.isNotEmpty()) {
                throw integrityFailures.last()
            }
            throw PieceUnavailableException(
                "No endpoint could serve piece ${ref.pieceCid}. Attempts: ${errors.joinToString("; ")}",
            )
        }
    }

    private data class Candidate(val url: String, val extraDelayMs: Long)

    // -------------------------------------------------- reactive single-stream downloader

    /**
     * Streams candidates reactively (starting at `t = 0` on the first available or discovered SP
     * without waiting for slower registry probes) and fails over across candidates on mid-body
     * or solo integrity failure.
     */
    private suspend fun downloadSingleStreamReactive(
        initialCandidates: List<Candidate>,
        discoveryFlow: Flow<Candidate>?,
        pieceCid: String,
        parsedCid: ParsedPieceCidV2?,
        expectedSize: Long?,
        target: File,
        control: TransferControl,
        errors: MutableList<String>,
        integrityFailures: MutableList<PieceIntegrityMismatchException>,
    ): Boolean = coroutineScope {
        val poolLock = Any()
        val known = ArrayList<Candidate>(initialCandidates)
        val seenUrls = HashSet<String>(initialCandidates.map { it.url })
        val triedUrls = HashSet<String>()
        var discoveryDone = (discoveryFlow == null)
        val arrivalSignal = Channel<Unit>(Channel.CONFLATED)

        val discoveryJob = discoveryFlow?.let { flow ->
            launch {
                try {
                    flow.collect { cand ->
                        val added = synchronized(poolLock) {
                            if (seenUrls.add(cand.url)) {
                                // Insert discovered SPs ahead of any delayed LATENCY_ASSIST CDN entry
                                val delayedIdx = known.indexOfFirst { it.extraDelayMs > 0L }
                                if (delayedIdx >= 0) known.add(delayedIdx, cand) else known.add(cand)
                                true
                            } else {
                                false
                            }
                        }
                        if (added) arrivalSignal.trySend(Unit)
                    }
                } finally {
                    synchronized(poolLock) { discoveryDone = true }
                    arrivalSignal.trySend(Unit)
                }
            }
        }

        try {
            while (true) {
                val winnerPair = raceNextUntriedHeaderWinner(
                    poolLock = poolLock,
                    known = known,
                    triedUrls = triedUrls,
                    isDiscoveryDone = { synchronized(poolLock) { discoveryDone } },
                    arrivalSignal = arrivalSignal,
                    pieceCid = pieceCid,
                    errors = errors,
                ) ?: return@coroutineScope false

                val (candidate, response, headerRttMs) = winnerPair
                val streamSlot = endpointStats.acquireStreamSlot(candidate.url)
                val closeOnCancel = kotlin.coroutines.coroutineContext[Job]?.invokeOnCompletion { cause ->
                    if (cause != null) runCatching { response.close() }
                }

                try {
                    var hasher: PieceTreeHasher? = null
                    val bodyStartNs = System.nanoTime()
                    control.resetContiguousPrefix()
                    val written = response.use { resp ->
                        val body = resp.body ?: throw IOException("Empty response body")
                        val contentLen = resp.header("Content-Length")?.trim()?.toLongOrNull()
                            ?: body.contentLength().takeIf { it > 0L }
                        if (contentLen != null && contentLen > 0L) {
                            control.updateKnownTotalBytes(contentLen)
                        }
                        body.byteStream().use { input ->
                            target.outputStream().use { fileOut ->
                                val sink: java.io.OutputStream = if (config.shouldVerify(parsedCid)) {
                                    VerifyingOutputStream(fileOut).also { hasher = it.hasher }
                                } else {
                                    fileOut
                                }
                                // Manual copy (not copyTo) so live consumers see the
                                // contiguous prefix grow as bytes land on disk.
                                val buffer = ByteArray(BODY_BUFFER)
                                var total = 0L
                                while (true) {
                                    val n = input.read(buffer)
                                    if (n <= 0) break
                                    sink.write(buffer, 0, n)
                                    total += n
                                    control.updateContiguousPrefix(total)
                                }
                                sink.flush()
                                total
                            }
                        }
                    }
                    if (kotlin.coroutines.coroutineContext[Job]?.isCancelled == true) {
                        throw CancellationException("Transfer cancelled during body stream")
                    }
                    if (written > 0L) {
                        control.updateKnownTotalBytes(written)
                    }
                    if (expectedSize != null && written != expectedSize) {
                        throw IOException("Body length mismatch (got $written, expected $expectedSize)")
                    }
                    if (config.shouldVerify(parsedCid)) {
                        PieceCidVerifier.verifyHasherResult(parsedCid!!, hasher!!)
                        control.verifiedByRetriever = true
                    }
                    val bodyMs = ((System.nanoTime() - bodyStartNs) / 1_000_000L).coerceAtLeast(1L)
                    endpointStats.recordTransferSuccess(
                        url = candidate.url,
                        bytes = written,
                        headerRttMs = headerRttMs,
                        bodyDurationMs = bodyMs,
                        protocol = response.protocol,
                        wasRange206 = false,
                    )
                    return@coroutineScope true
                } catch (ce: CancellationException) {
                    target.delete()
                    throw ce
                } catch (mismatch: PieceIntegrityMismatchException) {
                    target.delete()
                    endpointStats.recordSoloCorruption(candidate.url)
                    integrityFailures += mismatch
                    recordError(errors, "${candidate.url} -> ${mismatch.javaClass.simpleName}: ${mismatch.message}")
                } catch (e: IOException) {
                    target.delete()
                    if (kotlin.coroutines.coroutineContext[Job]?.isCancelled == true) {
                        throw CancellationException("Transfer cancelled").apply { initCause(e) }
                    }
                    endpointStats.recordTransientFailure(candidate.url)
                    recordError(errors, "${candidate.url} -> body failed: ${e.javaClass.simpleName}: ${e.message}")
                } finally {
                    closeOnCancel?.dispose()
                    streamSlot.close()
                }
            }
            @Suppress("UNREACHABLE_CODE")
            false
        } finally {
            discoveryJob?.cancel()
        }
    }

    private data class HeaderWinner(val candidate: Candidate, val response: Response, val headerRttMs: Long)

    private suspend fun raceNextUntriedHeaderWinner(
        poolLock: Any,
        known: List<Candidate>,
        triedUrls: MutableSet<String>,
        isDiscoveryDone: () -> Boolean,
        arrivalSignal: Channel<Unit>,
        pieceCid: String,
        errors: MutableList<String>,
    ): HeaderWinner? = coroutineScope {
        val winner = CompletableDeferred<HeaderWinner>()
        val permits = Semaphore(config.maxParallelFetches.coerceAtLeast(1))
        val calls = ConcurrentHashMap<Candidate, Call>()
        val launchedUrls = HashSet<String>()
        var nextStaggerSlot = 0
        val activeBranchCount = AtomicInteger(0)
        val branchJobs = ArrayList<Job>()

        fun launchPendingBranches() {
            val toLaunch = synchronized(poolLock) {
                val out = ArrayList<Pair<Candidate, Int>>()
                for (c in known) {
                    if (c.url !in triedUrls && launchedUrls.add(c.url)) {
                        val slot = if (c.extraDelayMs > 0L) 0 else nextStaggerSlot++
                        out += c to slot
                    }
                }
                out
            }
            for ((cand, staggerIndex) in toLaunch) {
                activeBranchCount.incrementAndGet()
                val job = launch {
                    try {
                        val stagger = if (cand.extraDelayMs > 0L) {
                            cand.extraDelayMs
                        } else {
                            config.hedgeDelay.toMillis() * staggerIndex
                        }
                        if (stagger > 0L) delay(stagger)
                        if (winner.isCompleted) return@launch
                        permits.withPermit {
                            if (winner.isCompleted) return@withPermit
                            val req = Request.Builder()
                                .url(cand.url)
                                .header("Accept-Encoding", "identity")
                                .get()
                                .build()
                            val call = http.newCall(req)
                            calls[cand] = call
                            val startedNs = System.nanoTime()
                            try {
                                val resp = call.execute()
                                val rttMs = ((System.nanoTime() - startedNs) / 1_000_000L).coerceAtLeast(1L)
                                val rejection = validatePieceResponseHeaders(resp, pieceCid)
                                when {
                                    rejection != null -> {
                                        if (resp.code == 429) {
                                            val retrySec = resp.header("Retry-After")?.trim()?.toLongOrNull()
                                            endpointStats.recordRateLimit(cand.url, retrySec?.times(1000L))
                                        } else if (resp.code >= 500) {
                                            endpointStats.recordTransientFailure(cand.url)
                                        }
                                        resp.close()
                                        synchronized(poolLock) { triedUrls += cand.url }
                                        recordError(errors, "${cand.url} -> $rejection")
                                    }
                                    !winner.complete(HeaderWinner(cand, resp, rttMs)) -> resp.close()
                                }
                            } catch (ce: CancellationException) {
                                throw ce
                            } catch (e: Exception) {
                                if (!call.isCanceled()) {
                                    endpointStats.recordTransientFailure(cand.url)
                                    synchronized(poolLock) { triedUrls += cand.url }
                                    recordError(errors, "${cand.url} -> ${e.javaClass.simpleName}: ${e.message}")
                                }
                            }
                        }
                    } catch (_: CancellationException) {
                        // Losing branch cancelled.
                    } finally {
                        activeBranchCount.decrementAndGet()
                        arrivalSignal.trySend(Unit)
                    }
                }
                branchJobs += job
            }
        }

        val watcher = launch {
            while (!winner.isCompleted) {
                launchPendingBranches()
                val done = synchronized(poolLock) {
                    isDiscoveryDone() &&
                        known.all { it.url in triedUrls || it.url in launchedUrls } &&
                        activeBranchCount.get() == 0
                }
                if (done) {
                    if (!winner.isCompleted) winner.completeExceptionally(NoWinner)
                    break
                }
                arrivalSignal.receive()
            }
        }

        try {
            val won = winner.await()
            synchronized(poolLock) { triedUrls += won.candidate.url }
            won
        } catch (_: NoWinner) {
            null
        } finally {
            val wonCand = if (winner.isCompleted && !winner.isCancelled) {
                runCatching { winner.getCompleted().candidate }.getOrNull()
            } else {
                null
            }
            calls.forEach { (cand, call) -> if (cand != wonCand) call.cancel() }
            branchJobs.forEach { it.cancel() }
            watcher.cancel()
        }
    }

    private suspend fun downloadOrProbeHeaderWinner(
        initialCandidates: List<Candidate>,
        pieceCid: String,
        errors: MutableList<String>,
    ): Pair<Candidate, Response>? {
        val poolLock = Any()
        val tried = HashSet<String>()
        val signal = Channel<Unit>(Channel.CONFLATED)
        signal.trySend(Unit)
        return raceNextUntriedHeaderWinner(
            poolLock = poolLock,
            known = initialCandidates,
            triedUrls = tried,
            isDiscoveryDone = { true },
            arrivalSignal = signal,
            pieceCid = pieceCid,
            errors = errors,
        )?.let { it.candidate to it.response }
    }

    // -------------------------------------------------- candidate URL builders

    private fun buildExplicitPrimaryUrls(ref: PieceRef): List<String> =
        ref.providerServiceUrls.map { pieceUrl(it, ref.pieceCid) }

    private suspend fun buildIpfsCandidateUrls(ref: PieceRef): List<String> {
        val ipfsRoot = ref.unixFsRoot ?: return emptyList()
        if (!ref.ipfsIndexed) return emptyList()
        val out = LinkedHashSet<String>()
        for (sp in ref.providerServiceUrls) {
            out += ipfsUrl(sp, ipfsRoot)
        }
        for (gw in ref.trustlessGateways) {
            out += ipfsUrl(gw, ipfsRoot)
        }
        if (resolver != null) {
            for (origin in resolver.findGatewayUrls(ipfsRoot)) {
                out += ipfsUrl(origin, ipfsRoot)
            }
        }
        return out.toList()
    }

    private fun recordError(errors: MutableList<String>, msg: String) {
        synchronized(errors) { errors.add(msg) }
    }

    private fun pieceUrl(base: String, pieceCid: String): String =
        joinUrl(base, "/piece/$pieceCid")

    private fun ipfsUrl(base: String, cid: String): String =
        joinUrl(base, "/ipfs/$cid?format=raw")

    private fun joinUrl(base: String, path: String): String {
        val b = base.trimEnd('/')
        val p = if (path.startsWith('/')) path else "/$path"
        return b + p
    }
}

private const val BODY_BUFFER = 64 * 1024

private object NoWinner : RuntimeException() { private fun readResolve(): Any = NoWinner }

/** All configured endpoints failed for a given piece. */
class PieceUnavailableException(msg: String) : RuntimeException(msg)
