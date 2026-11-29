package cloud.filecoin.foc.cache

import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.Protocol
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock
import kotlin.math.exp
import kotlin.math.min

/** Learned HTTP `Range` support state for an origin. */
internal enum class RangeCapability {
    UNKNOWN,
    VERIFIED_206,
    UNSUPPORTED_200,
}

/** Learned HTTP transport protocol family for extent-sizing decisions. */
internal enum class ProtocolHint {
    UNKNOWN,
    HTTP_1_1,
    HTTP_2_PLUS,
}

/**
 * Per-origin performance, capability, and backoff profiler used by [FilecoinRegistry],
 * [RemoteStore], and [ExtentCoordinator].
 *
 * Separates cold connection setup + TTFB from warm TTFB, tracks per-stream goodput with
 * exponential time decay toward conservative priors when idle, records `206` vs `200`
 * `Range` capability, and manages probation/backoff on `429`, `5xx`, timeouts, and
 * attributable solo integrity failures.
 */
internal class EndpointStats(
    private val clockMs: () -> Long = System::currentTimeMillis,
) {
    private class Entry {
        val lock = ReentrantLock()
        var coldHeaderMs: Double = DEFAULT_COLD_HEADER_MS
        var warmHeaderMs: Double = DEFAULT_WARM_HEADER_MS
        var hasWarmSample: Boolean = false
        var goodputBps: Double = DEFAULT_GOODPUT_BPS
        var lastGoodputUpdateMs: Long = 0L
        var lastSuccessMs: Long = 0L

        var rangeCapability: RangeCapability = RangeCapability.UNKNOWN
        var rangeUnsupportedUntilMs: Long = 0L
        var protocolHint: ProtocolHint = ProtocolHint.UNKNOWN

        var activeStreams: Int = 0
        var consecutiveFailures: Int = 0
        var backoffUntilMs: Long = 0L
        var suspectMultiSourceCount: Int = 0
        var soloCorruptionCount: Int = 0
    }

    private val entries = ConcurrentHashMap<String, Entry>()

    /** Snapshot of an origin's current profile for scheduling decisions. */
    data class Snapshot(
        val origin: String,
        val predictedStartLatencyMs: Double,
        val predictedGoodputBps: Double,
        val hasGoodputSample: Boolean,
        val rangeCapability: RangeCapability,
        val protocolHint: ProtocolHint,
        val activeStreams: Int,
        val inBackoff: Boolean,
        val backoffRemainingMs: Long,
        val consecutiveFailures: Int,
        val soloCorruptionCount: Int,
        val suspectMultiSourceCount: Int,
    ) {
        fun predictedTimeMs(bytes: Long, includeStartup: Boolean = true): Double {
            val start = if (includeStartup) predictedStartLatencyMs else 0.0
            val transfer = (bytes.coerceAtLeast(0L).toDouble() * 1000.0) /
                predictedGoodputBps.coerceAtLeast(MIN_GOODPUT_BPS)
            return start + transfer
        }
    }

    /** Reset transient connection/throughput assumptions after a mobile network change. */
    fun onNetworkChanged() {
        val now = clockMs()
        for (entry in entries.values) {
            entry.lock.withLock {
                entry.coldHeaderMs = DEFAULT_COLD_HEADER_MS
                entry.warmHeaderMs = DEFAULT_WARM_HEADER_MS
                entry.hasWarmSample = false
                entry.goodputBps = DEFAULT_GOODPUT_BPS
                entry.lastGoodputUpdateMs = 0L
                entry.lastSuccessMs = 0L
                if (entry.soloCorruptionCount == 0) {
                    entry.consecutiveFailures = 0
                    entry.backoffUntilMs = 0L
                }
            }
        }
    }

    /** Track an active stream on [url]; returns a handle that decrements the counter on close. */
    fun acquireStreamSlot(url: String): AutoCloseable {
        val entry = entryFor(url)
        entry.lock.withLock {
            entry.activeStreams++
        }
        var closed = false
        return AutoCloseable {
            if (!closed) {
                closed = true
                entry.lock.withLock {
                    entry.activeStreams = (entry.activeStreams - 1).coerceAtLeast(0)
                }
            }
        }
    }

    fun activeStreams(url: String): Int {
        val entry = entries[originKey(url)] ?: return 0
        return entry.lock.withLock { entry.activeStreams }
    }

    /** Record a successful `HEAD` or header-only probe response. */
    fun recordHeaderSuccess(url: String, headerRttMs: Long, protocol: Protocol? = null) {
        val now = clockMs()
        val sampleMs = headerRttMs.coerceAtLeast(1L).toDouble()
        val entry = entryFor(url)
        entry.lock.withLock {
            updateProtocolLocked(entry, protocol)
            val wasWarm = isLikelyWarmLocked(entry, now)
            if (wasWarm) {
                entry.warmHeaderMs = ewma(entry.warmHeaderMs, sampleMs, HEADER_EWMA_ALPHA)
                entry.hasWarmSample = true
            } else {
                entry.coldHeaderMs = ewma(entry.coldHeaderMs, sampleMs, HEADER_EWMA_ALPHA)
                if (!entry.hasWarmSample) {
                    entry.warmHeaderMs = (sampleMs * 0.45).coerceAtLeast(5.0)
                }
            }
            entry.lastSuccessMs = now
            entry.consecutiveFailures = 0
            entry.backoffUntilMs = 0L
        }
    }

    /** Record body transfer goodput (`bytes` delivered in `bodyDurationMs` after response headers). */
    fun recordTransferSuccess(
        url: String,
        bytes: Long,
        headerRttMs: Long,
        bodyDurationMs: Long,
        protocol: Protocol? = null,
        wasRange206: Boolean = false,
    ) {
        recordHeaderSuccess(url, headerRttMs, protocol)
        val now = clockMs()
        val entry = entryFor(url)
        entry.lock.withLock {
            if (wasRange206) {
                entry.rangeCapability = RangeCapability.VERIFIED_206
                entry.rangeUnsupportedUntilMs = 0L
            }
            if (bytes > 0L) {
                val effectiveDurationMs = bodyDurationMs.coerceAtLeast(1L).toDouble()
                val instantBps = (bytes.toDouble() * 1000.0 / effectiveDurationMs)
                    .coerceIn(MIN_GOODPUT_BPS, MAX_GOODPUT_BPS)
                val decayedCurrent = decayedGoodputLocked(entry, now)
                // Scale alpha down for tiny transfers so a 1 KiB read does not overwrite a 4 MiB sample.
                val sizeWeight = (bytes.toDouble() / GOODPUT_FULL_WEIGHT_BYTES).coerceIn(0.08, 1.0)
                val alpha = GOODPUT_EWMA_ALPHA * sizeWeight
                entry.goodputBps = ewma(decayedCurrent, instantBps, alpha)
                entry.lastGoodputUpdateMs = now
            }
            entry.lastSuccessMs = now
        }
    }

    fun recordRangeSupported(url: String) {
        val entry = entryFor(url)
        entry.lock.withLock {
            entry.rangeCapability = RangeCapability.VERIFIED_206
            entry.rangeUnsupportedUntilMs = 0L
        }
    }

    /** Mark an origin that ignored `Range` and answered a sub-range with `200 OK`. */
    fun recordRangeUnsupported(url: String) {
        val now = clockMs()
        val entry = entryFor(url)
        entry.lock.withLock {
            entry.rangeCapability = RangeCapability.UNSUPPORTED_200
            entry.rangeUnsupportedUntilMs = now + RANGE_UNSUPPORTED_TTL_MS
        }
    }

    /** Record HTTP `429 Too Many Requests` (honoring `Retry-After` if supplied). */
    fun recordRateLimit(url: String, retryAfterMs: Long? = null) {
        val now = clockMs()
        val entry = entryFor(url)
        entry.lock.withLock {
            entry.consecutiveFailures++
            val shift = (entry.consecutiveFailures - 1).coerceIn(0, 6)
            val computed = retryAfterMs?.coerceIn(250L, MAX_BACKOFF_MS)
                ?: min(MAX_BACKOFF_MS, 1_000L shl shift)
            entry.backoffUntilMs = maxOf(entry.backoffUntilMs, now + computed)
        }
    }

    /** Record transient `5xx`, timeout, or mid-stream network failure (NOT HTTP 404). */
    fun recordTransientFailure(url: String) {
        val now = clockMs()
        val entry = entryFor(url)
        entry.lock.withLock {
            entry.consecutiveFailures++
            val shift = (entry.consecutiveFailures - 1).coerceIn(0, 6)
            val backoff = min(MAX_TRANSIENT_BACKOFF_MS, INITIAL_BACKOFF_MS shl shift)
            entry.backoffUntilMs = maxOf(entry.backoffUntilMs, now + backoff)
        }
    }

    /**
     * Record a solo whole-piece integrity failure (attributable to [url] because no other
     * provider contributed bytes to that attempt).
     */
    fun recordSoloCorruption(url: String) {
        val now = clockMs()
        val entry = entryFor(url)
        entry.lock.withLock {
            entry.soloCorruptionCount++
            entry.consecutiveFailures++
            entry.backoffUntilMs = maxOf(entry.backoffUntilMs, now + SOLO_CORRUPTION_PROBATION_MS)
        }
    }

    /**
     * Mild reputation penalty when [url] participated in a multi-source download whose
     * combined root mismatched (unattributed — does NOT prove [url] was the corrupt source).
     */
    fun recordMultiSourceSuspect(url: String) {
        val entry = entryFor(url)
        entry.lock.withLock {
            entry.suspectMultiSourceCount++
        }
    }

    fun snapshot(url: String): Snapshot {
        val now = clockMs()
        val origin = originKey(url)
        val entry = entries[origin] ?: return Snapshot(
            origin = origin,
            predictedStartLatencyMs = DEFAULT_COLD_HEADER_MS,
            predictedGoodputBps = DEFAULT_GOODPUT_BPS,
            hasGoodputSample = false,
            rangeCapability = RangeCapability.UNKNOWN,
            protocolHint = ProtocolHint.UNKNOWN,
            activeStreams = 0,
            inBackoff = false,
            backoffRemainingMs = 0L,
            consecutiveFailures = 0,
            soloCorruptionCount = 0,
            suspectMultiSourceCount = 0,
        )
        return entry.lock.withLock {
            val rangeCap = if (
                entry.rangeCapability == RangeCapability.UNSUPPORTED_200 &&
                now >= entry.rangeUnsupportedUntilMs
            ) {
                entry.rangeCapability = RangeCapability.UNKNOWN
                RangeCapability.UNKNOWN
            } else {
                entry.rangeCapability
            }
            val startMs = if (isLikelyWarmLocked(entry, now)) {
                entry.warmHeaderMs
            } else {
                entry.coldHeaderMs
            }
            val backoffRem = (entry.backoffUntilMs - now).coerceAtLeast(0L)
            Snapshot(
                origin = origin,
                predictedStartLatencyMs = startMs,
                predictedGoodputBps = decayedGoodputLocked(entry, now),
                hasGoodputSample = entry.lastGoodputUpdateMs > 0L,
                rangeCapability = rangeCap,
                protocolHint = entry.protocolHint,
                activeStreams = entry.activeStreams,
                inBackoff = backoffRem > 0L,
                backoffRemainingMs = backoffRem,
                consecutiveFailures = entry.consecutiveFailures,
                soloCorruptionCount = entry.soloCorruptionCount,
                suspectMultiSourceCount = entry.suspectMultiSourceCount,
            )
        }
    }

    /** Lower score = preferred endpoint for ` referenceBytes` transfer size. */
    fun selectionScore(url: String, referenceBytes: Long = 1_040_384L): Double {
        val s = snapshot(url)
        var score = s.predictedTimeMs(referenceBytes, includeStartup = true)
        if (s.inBackoff) score += 60_000.0 + s.backoffRemainingMs.toDouble()
        score += s.consecutiveFailures * 500.0
        score += s.suspectMultiSourceCount * 1_500.0
        score += s.soloCorruptionCount * 50_000.0
        return score
    }

    /** Stable sort of URLs from best (lowest predicted time & cleanest health) to worst. */
    fun rankUrls(urls: Collection<String>, referenceBytes: Long = 1_040_384L): List<String> =
        urls.sortedBy { selectionScore(it, referenceBytes) }

    fun originKey(url: String): String {
        val parsed = url.toHttpUrlOrNull() ?: return url.trimEnd('/')
        val defaultPort = if (parsed.isHttps) 443 else 80
        val portPart = if (parsed.port == defaultPort) "" else ":${parsed.port}"
        return "${parsed.scheme}://${parsed.host}$portPart"
    }

    private fun entryFor(url: String): Entry =
        entries.computeIfAbsent(originKey(url)) { Entry() }

    private fun isLikelyWarmLocked(entry: Entry, nowMs: Long): Boolean {
        if (entry.activeStreams > 0 && entry.protocolHint == ProtocolHint.HTTP_2_PLUS) return true
        if (entry.activeStreams == 0 && entry.lastSuccessMs > 0L && nowMs - entry.lastSuccessMs <= WARM_IDLE_WINDOW_MS) {
            return true
        }
        return false
    }

    private fun decayedGoodputLocked(entry: Entry, nowMs: Long): Double {
        if (entry.lastGoodputUpdateMs <= 0L) return entry.goodputBps
        val elapsedSec = ((nowMs - entry.lastGoodputUpdateMs).coerceAtLeast(0L)).toDouble() / 1000.0
        if (elapsedSec <= 1.0) return entry.goodputBps
        val retention = exp(-elapsedSec / GOODPUT_DECAY_TAU_SEC)
        return DEFAULT_GOODPUT_BPS + (entry.goodputBps - DEFAULT_GOODPUT_BPS) * retention
    }

    private fun updateProtocolLocked(entry: Entry, protocol: Protocol?) {
        if (protocol == null) return
        entry.protocolHint = when (protocol) {
            Protocol.HTTP_2, Protocol.H2_PRIOR_KNOWLEDGE, Protocol.QUIC -> ProtocolHint.HTTP_2_PLUS
            Protocol.HTTP_1_0, Protocol.HTTP_1_1 -> ProtocolHint.HTTP_1_1
            else -> ProtocolHint.UNKNOWN
        }
    }

    private fun ewma(current: Double, sample: Double, alpha: Double): Double =
        current * (1.0 - alpha) + sample * alpha

    companion object {
        internal const val DEFAULT_COLD_HEADER_MS = 220.0
        internal const val DEFAULT_WARM_HEADER_MS = 75.0
        internal const val DEFAULT_GOODPUT_BPS = 2.0 * 1024.0 * 1024.0 // 2 MiB/s prior
        internal const val MIN_GOODPUT_BPS = 8.0 * 1024.0
        internal const val MAX_GOODPUT_BPS = 512.0 * 1024.0 * 1024.0

        private const val HEADER_EWMA_ALPHA = 0.35
        private const val GOODPUT_EWMA_ALPHA = 0.40
        private const val GOODPUT_FULL_WEIGHT_BYTES = 128.0 * 1024.0
        private const val GOODPUT_DECAY_TAU_SEC = 120.0
        private const val WARM_IDLE_WINDOW_MS = 30_000L

        private const val INITIAL_BACKOFF_MS = 400L
        private const val MAX_TRANSIENT_BACKOFF_MS = 20_000L
        private const val MAX_BACKOFF_MS = 60_000L
        private const val SOLO_CORRUPTION_PROBATION_MS = 120_000L
        private const val RANGE_UNSUPPORTED_TTL_MS = 600_000L
    }
}
