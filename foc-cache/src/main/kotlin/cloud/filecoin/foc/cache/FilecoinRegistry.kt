package cloud.filecoin.foc.cache

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.selects.select
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.add
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import okhttp3.Call
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Resolves a piece's retrieval service URLs from Filecoin's on-chain
 * ServiceProviderRegistry — the writer-independent path.
 *
 * The reader does not trust any provider list baked into an entity. Given only a
 * [PieceRef.pieceCid] and the network it was uploaded to ([PieceRef.chain]), it:
 *
 *  1. reads the network's SP registry contract (`getProvidersByProductType`) over
 *     Filecoin's JSON-RPC `eth_call`, decoding each provider's `serviceURL`
 *     capability (hex-encoded UTF-8 on chain), and
 *  2. HEAD-probes `{serviceURL}/piece/{pieceCid}` across those providers, returning
 *     the ones that actually serve this piece.
 *
 * That is exactly what `@filoz/synapse-core`'s `chainResolver` +
 * `findPieceOnProviders` do in the TypeScript SDK, ported to Kotlin because the app
 * has no JS runtime / web3 / viem. It works for any uploader: no entity fields,
 * provider numbers, or per-record hints are required.
 *
 * The registry read is cached per network for [Config.registryCacheTtl] so a burst
 * of pieces does not re-query the chain for each one.
 *
 * ### Why per-piece caching matters
 *
 * The active PDP registry on Filecoin has dozens of providers, many of them stale or
 * slow. Probing every one for every piece is expensive: a single piece open used to
 * pay that cost for the availability probe and again for the fetch. This class caches
 * the resolved provider list per `(chain, pieceCid)` for [Config.pieceResolutionTtl],
 * coalesces concurrent resolutions, and stops probing as soon as it has enough
 * providers to serve the piece (one for an availability check, two for a fetch, since
 * FOC stores at least two copies). See [resolve] and [probeProviders].
 */
internal class FilecoinRegistry(
    private val config: Config,
    private val http: OkHttpClient = defaultHttp(config),
    private val probeHttp: OkHttpClient = defaultProbeHttp(config),
    private val endpointStats: EndpointStats = EndpointStats(),
) {
    /** One provider that answered a HEAD for the piece, with the base URL to use. */
    data class Provider(val id: Long, val serviceUrl: String)

    private val cache = ConcurrentHashMap<FocChain, CachedRegistry>()

    private data class CachedRegistry(val providers: List<Provider>, val fetchedAtMillis: Long)

    /** Per-chain single-flight for the registry read (the list itself is shared). */
    private val registryLocks = ConcurrentHashMap<FocChain, Mutex>()

    private val pieceCache = ConcurrentHashMap<String, CachedPiece>()

    /** Per-piece single-flight: concurrent callers share one probe instead of repeating it. */
    private val pieceInflight = ConcurrentHashMap<String, CompletableDeferred<List<Provider>>>()

    private data class CachedPiece(
        val providers: List<Provider>,
        val fetchedAtMillis: Long,
        /** False when the probe stopped early (availability check); the list may be partial. */
        val complete: Boolean,
    )

    /**
     * Providers on [chain] that currently serve [pieceCid].
     *
     * Probes in parallel and returns as soon as [targetProviders] answer 2xx; on a
     * partial result (for an availability check) or when the probe times out, it
     * returns whatever it found. Returns an empty list (never throws) when the chain
     * is unreachable, the registry is empty, or no provider has the piece — callers
     * treat that as "unresolved" and fall back to whatever other candidates they have.
     */
    suspend fun findProviders(chain: FocChain, pieceCid: String): List<Provider> =
        resolve(chain, pieceCid, targetProviders = MIN_FETCH_PROVIDERS)

    /**
     * The first provider on [chain] that serves [pieceCid], or null.
     *
     * This is the availability-check path: it stops the probe as soon as one provider
     * answers, so a dead provider later in the registry cannot add its full timeout to
     * the user's wait. The result is cached like [findProviders], so a fetch immediately
     * afterwards reuses it instead of probing the registry again.
     */
    suspend fun findAnyProvider(chain: FocChain, pieceCid: String): Provider? =
        resolve(chain, pieceCid, targetProviders = 1).firstOrNull()

    /** Registry contents for [chain], cache-aware. Used by [RemoteStore] warmup. */
    suspend fun allProviders(chain: FocChain): List<Provider> = providersFor(chain)

    /**
     * Drop cached negative (empty) registry/piece results and idle keep-alive sockets after a
     * device connectivity change so offline-cached failures do not linger once back online.
     */
    internal fun onNetworkChanged() {
        cache.entries.removeIf { it.value.providers.isEmpty() }
        pieceCache.entries.removeIf { it.value.providers.isEmpty() }
        runCatching { http.connectionPool.evictAll() }
        runCatching { probeHttp.connectionPool.evictAll() }
    }

    /**
     * Zero-barrier streaming discovery: emits each [Provider] on [chain] immediately as its
     * `HEAD /piece/{pieceCid}` probe succeeds (`t = 1 RTT`), without waiting for a second
     * responder or [Config.probeTimeout].
     *
     *  - Cached providers in [pieceCache] are emitted first with zero network RTT; if the cached
     *    entry is already complete (or satisfies [maxProviders]), no probes are sent.
     *  - Remaining registry SPs are probed in [EndpointStats] responsiveness order.
     *  - Cancelling collection early (e.g. once a transfer finishes) immediately cancels any
     *    in-flight `HEAD` calls while preserving already-discovered providers in [pieceCache].
     */
    fun discoverProviders(
        chain: FocChain,
        pieceCid: String,
        maxProviders: Int = config.maxStreamsPerPiece.coerceAtLeast(MIN_FETCH_PROVIDERS),
    ): Flow<Provider> = channelFlow {
        val target = maxProviders.coerceAtLeast(1)
        val key = pieceKey(chain, pieceCid)
        val emittedIds = LinkedHashSet<Long>()
        val discovered = ArrayList<Provider>(target)
        val lock = Any()

        val cached = freshPiece(chain, pieceCid)
        if (cached != null) {
            val orderedCached = orderProviders(cached.providers)
            for (provider in orderedCached) {
                if (emittedIds.add(provider.id)) {
                    synchronized(lock) { discovered += provider }
                    send(provider)
                    if (emittedIds.size >= target) return@channelFlow
                }
            }
            if (cached.complete) return@channelFlow
        }

        val all = orderProviders(providersFor(chain))
        if (all.isEmpty()) {
            if (cached == null) {
                pieceCache[key] = CachedPiece(emptyList(), System.currentTimeMillis(), complete = true)
            }
            return@channelFlow
        }

        val toProbe = all.filter { it.id !in emittedIds }
        if (toProbe.isEmpty()) {
            synchronized(lock) {
                pieceCache[key] = CachedPiece(discovered.toList(), System.currentTimeMillis(), complete = true)
            }
            return@channelFlow
        }

        val workerCount = minOf(config.probeConcurrency.coerceAtLeast(1), toProbe.size)
        val nextProbeIdx = AtomicInteger(0)
        val calls = ConcurrentHashMap<Long, Call>()
        val enough = CompletableDeferred<Unit>()
        var probeFinished = false
        var settledNormally = false

        coroutineScope {
            val jobs = (0 until workerCount).map {
                launch {
                    while (!enough.isCompleted) {
                        val idx = nextProbeIdx.getAndIncrement()
                        if (idx >= toProbe.size) break
                        val provider = toProbe[idx]
                        val call = buildProbeCall(provider, pieceCid)
                        calls[provider.id] = call
                        val startedNs = System.nanoTime()
                        try {
                            call.execute().use { response ->
                                val rttMs = ((System.nanoTime() - startedNs) / 1_000_000L).coerceAtLeast(1L)
                                if (validatePieceResponseHeaders(response, pieceCid) == null) {
                                    endpointStats.recordHeaderSuccess(provider.serviceUrl, rttMs, response.protocol)
                                    var shouldEmit = false
                                    var reachedTarget = false
                                    synchronized(lock) {
                                        if (discovered.size < target && discovered.none { it.id == provider.id }) {
                                            discovered += provider
                                            shouldEmit = true
                                            reachedTarget = discovered.size >= target
                                        }
                                    }
                                    if (shouldEmit) {
                                        send(provider)
                                    }
                                    if (reachedTarget) {
                                        enough.complete(Unit)
                                    }
                                } else {
                                    recordNonServingProbeStatus(provider.serviceUrl, response)
                                }
                            }
                        } catch (ce: CancellationException) {
                            throw ce
                        } catch (_: Exception) {
                            if (!call.isCanceled()) {
                                endpointStats.recordTransientFailure(provider.serviceUrl)
                            }
                        } finally {
                            calls.remove(provider.id)
                        }
                    }
                }
            }

            try {
                val allDone = CompletableDeferred<Unit>()
                val monitor = launch {
                    jobs.forEach { it.join() }
                    allDone.complete(Unit)
                }
                try {
                    val settled = withTimeoutOrNull(config.probeTimeout.toMillis()) {
                        select<Boolean> {
                            enough.onAwait { true }
                            allDone.onAwait { true }
                        }
                    }
                    probeFinished = true
                    settledNormally = (settled == true)
                } finally {
                    monitor.cancel()
                }
            } finally {
                jobs.forEach { it.cancel() }
                calls.values.forEach { it.cancel() }
                val snapshot = synchronized(lock) { discovered.toList() }
                // Only write negative empty cache entries if probes actually ran to completion/timeout;
                // never poison pieceCache when downstream cancelled early before probes could answer.
                if (snapshot.isNotEmpty() || probeFinished) {
                    val isComplete = target >= MIN_FETCH_PROVIDERS && settledNormally
                    val existingCached = freshPiece(chain, pieceCid)
                    if (existingCached == null ||
                        (!existingCached.complete && (isComplete || snapshot.size >= existingCached.providers.size))
                    ) {
                        pieceCache[key] = CachedPiece(
                            providers = snapshot,
                            fetchedAtMillis = System.currentTimeMillis(),
                            complete = isComplete,
                        )
                    }
                }
            }
        }
    }.flowOn(Dispatchers.IO)

    private suspend fun resolve(
        chain: FocChain,
        pieceCid: String,
        targetProviders: Int,
    ): List<Provider> = withContext(Dispatchers.IO) {
        val key = pieceKey(chain, pieceCid)
        // A complete resolution is reusable for any target. A partial one (an availability
        // probe stopped at the first hit) is only reusable when the caller needs one; a
        // fetch asks for a complete list and probes again, so it can hedge across copies.
        freshPiece(chain, pieceCid)?.let { cached ->
            if (cached.complete || cached.providers.size >= targetProviders) {
                return@withContext cached.providers
            }
        }

        // Coalesce concurrent resolutions for the same piece. Two callers (the
        // pre-disclosure probe and the fetch) must not both walk 50 providers.
        val existing = pieceInflight[key]
        if (existing != null) {
            val result = existing.await()
            if (result.size >= targetProviders) return@withContext result
            // The in-flight resolution was a partial availability check; fall through
            // and run the fuller probe this caller needs.
        }

        val deferred = CompletableDeferred<List<Provider>>()
        if (pieceInflight.putIfAbsent(key, deferred) != null) {
            val result = pieceInflight[key]!!.await()
            if (result.size >= targetProviders) return@withContext result
            // Same as above: a partial result is not enough for a fetch.
        }

        try {
            val providers = providersFor(chain)
            val found = if (providers.isEmpty()) {
                ProbeResult(emptyList(), complete = true)
            } else {
                probeProviders(providers, pieceCid, targetProviders)
            }
            // Cache the answer even when it is empty, briefly: a genuinely unavailable
            // piece should not make every "try again" tap pay for a full probe. A
            // partial availability hit is deliberately not marked complete, so the
            // fetch that follows can upgrade it to a hedged list.
            pieceCache[key] = CachedPiece(
                providers = found.providers,
                fetchedAtMillis = System.currentTimeMillis(),
                complete = targetProviders > 1 && found.complete,
            )
            deferred.complete(found.providers)
            found.providers
        } catch (e: Throwable) {
            deferred.completeExceptionally(e)
            throw e
        } finally {
            pieceInflight.remove(key, deferred)
        }
    }

    private fun freshPiece(chain: FocChain, pieceCid: String): CachedPiece? {
        val key = pieceKey(chain, pieceCid)
        val cached = pieceCache[key] ?: return null
        val ttl = if (cached.providers.isEmpty()) {
            config.negativePieceResolutionTtl
        } else {
            config.pieceResolutionTtl
        }
        if (System.currentTimeMillis() - cached.fetchedAtMillis < ttl.toMillis()) return cached
        pieceCache.remove(key, cached)
        return null
    }

    private fun pieceKey(chain: FocChain, pieceCid: String): String = "$chain:$pieceCid"

    /** All active PDP providers on [chain] (cached, single-flight). */
    private suspend fun providersFor(chain: FocChain): List<Provider> {
        val cached = cache[chain]
        val now = System.currentTimeMillis()
        if (cached != null) {
            val ttl = if (cached.providers.isEmpty()) config.negativePieceResolutionTtl else config.registryCacheTtl
            if (now - cached.fetchedAtMillis < ttl.toMillis()) {
                return cached.providers
            }
        }
        val network = FilecoinNetworks.resolve(chain) ?: return emptyList()
        val lock = registryLocks.computeIfAbsent(chain) { Mutex() }
        return lock.withLock {
            // Another caller may have filled the cache while we waited for the lock.
            cache[chain]?.let { current ->
                val ttl = if (current.providers.isEmpty()) config.negativePieceResolutionTtl else config.registryCacheTtl
                if (System.currentTimeMillis() - current.fetchedAtMillis < ttl.toMillis()) {
                    return@withLock current.providers
                }
            }
            val fetched = withContext(Dispatchers.IO) { fetchProviders(network) }
            cache[chain] = CachedRegistry(fetched, System.currentTimeMillis())
            fetched
        }
    }

    /** Page through the registry and collect every provider's serviceURL. */
    private fun fetchProviders(network: FilecoinNetwork): List<Provider> {
        val out = LinkedHashMap<Long, String>()
        var offset = 0L
        var guard = 0
        while (guard++ < MAX_PAGES) {
            val data = FilecoinAbi.encodeGetProvidersByProductType(
                productType = PDP_PRODUCT_TYPE,
                onlyActive = true,
                offset = offset,
                limit = PAGE_LIMIT,
            )
            val raw = ethCall(network, data) ?: break
            val page = FilecoinAbi.decodeProvidersPage(raw)
            for (p in page.providers) {
                if (p.serviceUrl.isNotBlank()) out.putIfAbsent(p.id, p.serviceUrl)
            }
            if (!page.hasMore || page.providers.isEmpty()) break
            offset += page.providers.size
        }
        return out.map { Provider(it.key, it.value) }
    }

    private fun ethCall(network: FilecoinNetwork, data: String): String? {
        val body = buildJsonObject {
            put("jsonrpc", "2.0")
            put("id", 1)
            put("method", "eth_call")
            put(
                "params",
                buildJsonArray {
                    add(
                        buildJsonObject {
                            put("to", network.serviceProviderRegistry)
                            put("data", data)
                        },
                    )
                    add("latest")
                },
            )
        }.toString().toRequestBody(JSON)

        val request = Request.Builder()
            .url(network.rpcUrl)
            .post(body)
            .build()

        return try {
            http.newCall(request).execute().use { response ->
                val text = response.body?.string() ?: return null
                if (!response.isSuccessful) return null
                val json = Json.parseToJsonElement(text) as? JsonObject ?: return null
                if (json.containsKey("error")) return null
                val result = json["result"]?.jsonPrimitive?.content
                result?.takeIf { it.isNotBlank() && it != "0x" }
            }
        } catch (_: Exception) {
            null
        }
    }

    /**
     * HEAD-probe each provider's `/piece/{cid}` in parallel.
     *
     * The probe stops as soon as [targetProviders] providers answer 2xx, or when
     * [Config.probeTimeout] elapses. Both the coroutine jobs and the underlying OkHttp
     * calls are cancelled on exit: `withTimeoutOrNull` around only `joinAll` does not
     * cancel the launched jobs, so a single unreachable provider used to keep the whole
     * probe alive for its full connect/read timeout.
     */
    private suspend fun probeProviders(
        providers: List<Provider>,
        pieceCid: String,
        targetProviders: Int,
    ): ProbeResult = withContext(Dispatchers.IO) {
        val target = targetProviders.coerceAtLeast(1)
        val found = ArrayList<Provider>(target)
        val lock = Any()
        // An availability check wants the first hit as fast as possible, so fan out to
        // every provider: with ~50 active PDPs and only two copies, capping at 16 would
        // leave the serving provider waiting behind a batch of dead hosts for a full
        // probe timeout. A fetch can afford the smaller, bandwidth-friendlier cap.
        val concurrency = if (target == 1) {
            providers.size.coerceIn(1, MAX_AVAILABILITY_PROBES)
        } else {
            config.probeConcurrency.coerceAtLeast(1)
        }
        val ordered = orderProviders(providers)
        val workerCount = minOf(concurrency, ordered.size)
        val nextProbeIdx = AtomicInteger(0)
        val calls = ConcurrentHashMap<Long, Call>()
        val enough = CompletableDeferred<Unit>()

        coroutineScope {
            val jobs = (0 until workerCount).map {
                launch {
                    while (!enough.isCompleted) {
                        val idx = nextProbeIdx.getAndIncrement()
                        if (idx >= ordered.size) break
                        val provider = ordered[idx]
                        val call = buildProbeCall(provider, pieceCid)
                        calls[provider.id] = call
                        val startedNs = System.nanoTime()
                        try {
                            call.execute().use { response ->
                                val rttMs = ((System.nanoTime() - startedNs) / 1_000_000L).coerceAtLeast(1L)
                                if (validatePieceResponseHeaders(response, pieceCid) == null) {
                                    endpointStats.recordHeaderSuccess(provider.serviceUrl, rttMs, response.protocol)
                                    val reachedTarget = synchronized(lock) {
                                        found += provider
                                        found.size >= target
                                    }
                                    if (reachedTarget) enough.complete(Unit)
                                } else {
                                    recordNonServingProbeStatus(provider.serviceUrl, response)
                                }
                            }
                        } catch (ce: CancellationException) {
                            throw ce
                        } catch (_: Exception) {
                            // Unreachable provider: skip and penalize only if not cancelled by us.
                            if (!call.isCanceled()) {
                                endpointStats.recordTransientFailure(provider.serviceUrl)
                            }
                        } finally {
                            calls.remove(provider.id)
                        }
                    }
                }
            }

            try {
                // Stop as soon as the target is reached, or as soon as every probe has
                // answered with fewer than the target. If neither happens,
                // probeTimeout bounds the wait and the caller gets the partial result.
                val allDone = CompletableDeferred<Unit>()
                val monitor = launch {
                    jobs.forEach { it.join() }
                    allDone.complete(Unit)
                }
                try {
                    val settled = withTimeoutOrNull(config.probeTimeout.toMillis()) {
                        select<Boolean> {
                            enough.onAwait { true }
                            allDone.onAwait { true }
                        }
                    }
                    // `settled` is true when we stopped because the target was reached or
                    // every provider answered; null means the timeout fired.
                    synchronized(lock) { ProbeResult(found.toList(), settled == true) }
                } finally {
                    monitor.cancel()
                }
            } finally {
                // Cancel the jobs and, crucially, the blocking OkHttp calls. execute()
                // ignores coroutine cancellation, so cancelling the calls is what actually
                // stops a dead provider from holding the probe open.
                jobs.forEach { it.cancel() }
                calls.values.forEach { it.cancel() }
            }
        }
    }

    private fun orderProviders(providers: List<Provider>): List<Provider> =
        if (providers.size <= 1) providers else providers.sortedBy { endpointStats.selectionScore(it.serviceUrl) }

    private fun buildProbeCall(provider: Provider, pieceCid: String): Call {
        val url = "${provider.serviceUrl.trimEnd('/')}/piece/$pieceCid"
        val req = Request.Builder()
            .url(url)
            .header("Accept-Encoding", "identity")
            .head()
            .build()
        return probeHttp.newCall(req)
    }

    private fun recordNonServingProbeStatus(serviceUrl: String, response: okhttp3.Response) {
        when {
            response.code == 429 -> {
                val retryAfterSec = response.header("Retry-After")?.trim()?.toLongOrNull()
                endpointStats.recordRateLimit(serviceUrl, retryAfterSec?.times(1000L))
            }
            response.code >= 500 -> endpointStats.recordTransientFailure(serviceUrl)
            // Note: 404 Not Found on /piece/{cid} simply means this SP does not store the piece;
            // never penalize a healthy non-holding SP.
        }
    }

    private data class ProbeResult(val providers: List<Provider>, val complete: Boolean)

    companion object {
        /** `enum ProductType { PDP }` — PDP is product type 0. */
        private const val PDP_PRODUCT_TYPE = 0L
        private const val PAGE_LIMIT = 50L
        private const val MAX_PAGES = 50

        /** FOC stores at least two copies; stop probing once two providers serve the piece. */
        private const val MIN_FETCH_PROVIDERS = 2

        /** Upper bound on an availability probe's fan-out, even if a registry grows huge. */
        private const val MAX_AVAILABILITY_PROBES = 64

        private val JSON = "application/json; charset=utf-8".toMediaType()

        private fun defaultHttp(config: Config): OkHttpClient =
            OkHttpClient.Builder()
                .connectTimeout(config.routingTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .readTimeout(config.routingTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .build()

        /**
         * Probes are headers-only and must never inherit the long fetch timeout: a dead
         * provider has to fail in [Config.probeTimeout], not hold the whole resolution
         * open for [Config.fetchTimeout].
         */
        private fun defaultProbeHttp(config: Config): OkHttpClient =
            OkHttpClient.Builder()
                .connectTimeout(config.probeTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .readTimeout(config.probeTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .callTimeout(config.probeTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .build()
    }
}

/** The Filecoin network constants the resolver needs, keyed by [FocChain]. */
internal data class FilecoinNetwork(
    val rpcUrl: String,
    val serviceProviderRegistry: String,
)

internal object FilecoinNetworks {
    // ServiceProviderRegistry addresses from @filoz/synapse-core chains.ts (verified live).
    val MAINNET = FilecoinNetwork(
        rpcUrl = "https://api.node.glif.io/rpc/v1",
        serviceProviderRegistry = "0xf55dDbf63F1b55c3F1D4FA7e339a68AB7b64A5eB",
    )
    val CALIBRATION = FilecoinNetwork(
        rpcUrl = "https://api.calibration.node.glif.io/rpc/v1",
        serviceProviderRegistry = "0x839e5c9988e4e9977d40708d0094103c0839Ac9D",
    )

    fun forChain(chain: FocChain): FilecoinNetwork? = when (chain) {
        FocChain.MAINNET -> MAINNET
        FocChain.CALIBRATION -> CALIBRATION
    }

    /** Test seam: override a network's RPC endpoint (e.g. to a mock server). */
    fun rpcUrlForTest(chain: FocChain, url: String) {
        val base = forChain(chain) ?: return
        overrides[chain] = base.copy(rpcUrl = url)
    }

    /** Test seam: drop all overrides. */
    fun clearForTest() {
        overrides.clear()
    }

    private val overrides = java.util.concurrent.ConcurrentHashMap<FocChain, FilecoinNetwork>()

    fun resolve(chain: FocChain): FilecoinNetwork? = overrides[chain] ?: forChain(chain)
}