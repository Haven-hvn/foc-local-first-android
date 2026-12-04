package cloud.filecoin.foc.cache

import java.io.File
import java.time.Duration

/**
 * Controls how metered FilBeam CDN endpoints ([PieceRef.filBeamUrl]) are scheduled
 * when [PieceRef.cdnEnabled] permits CDN usage.
 *
 * Regardless of policy, if [PieceRef.cdnEnabled] is `false`, FilBeam is never contacted,
 * and every CDN response undergoes the exact same [PieceCidVerifier] check before installation.
 */
enum class CdnPolicy {
    /** Never contact FilBeam, even if [PieceRef.cdnEnabled] is true. */
    DISABLED,

    /**
     * Default cost-preserving policy: use free Direct SP `/piece` (and IPFS if indexed) first;
     * contact FilBeam only when primary SP candidates are unavailable or fail.
     */
    FALLBACK_ONLY,

    /**
     * Allow FilBeam as a delayed fallback/hedge on interactive [TransferPriority.FOREGROUND]
     * reads after [Config.cdnLatencyAssistDelay], while keeping it fallback-only for background
     * [FocCache.fetch] warm-ups and out of bulk multi-source striping.
     */
    LATENCY_ASSIST,

    /** Allow FilBeam to race immediately and participate alongside SPs in bulk striping. */
    BULK_ALLOWED,
}

/** Controls when retrieved bytes must pass PieceCIDv2 commitment verification. */
enum class PieceVerificationMode {
    /** Every [PieceRef.pieceCid] must be a valid PieceCIDv2; anything else fails closed before retrieval. */
    STRICT,

    /**
     * Verify refs whose [PieceRef.pieceCid] parses as PieceCIDv2, and retrieve other
     * refs (IPFS roots, CommPv1, synthetic locators) without commitment verification.
     * HTTP status, range, length, and representation checks still apply to every ref.
     */
    WHEN_PIECE_CID_V2,

    /** Never verify commitments. HTTP/range/length checks still apply. */
    OFF,
}

/**
 * Configuration for [FocCache]. Field names deliberately mirror
 * `logos-storage-nim/storage/conf.nim` (`storage-quota`, `block-ttl`, `data-dir`)
 * so behavior maps cleanly between the two implementations.
 */
data class Config(
    val cacheDir: File,
    val quotaBytes: Long = 20L * 1024 * 1024 * 1024,
    val autoQuota: AutoQuota? = null,
    val blockTtl: Duration = Duration.ofDays(30),
    val chunkSize: Int = 64 * 1024,
    val fetchTimeout: Duration = Duration.ofSeconds(30),
    val maxParallelFetches: Int = 3,
    val hedgeDelay: Duration = Duration.ofMillis(200),
    val enableProviderLookup: Boolean = true,
    val routingEndpoint: String = ProviderResolver.DEFAULT_ENDPOINT,
    val routingTimeout: Duration = Duration.ofSeconds(10),
    val enableChainProviderResolution: Boolean = true,
    val registryCacheTtl: Duration = Duration.ofDays(7),
    val probeTimeout: Duration = Duration.ofSeconds(8),
    val probeConcurrency: Int = 16,
    val pieceResolutionTtl: Duration = Duration.ofMinutes(5),
    val negativePieceResolutionTtl: Duration = Duration.ofSeconds(30),
    /**
     * Legacy switch, kept for source compatibility: `true` maps to
     * [PieceVerificationMode.STRICT], `false` to [PieceVerificationMode.OFF].
     * Prefer setting [verificationMode] directly; when both are set,
     * [verificationMode] wins.
     */
    val verifyPieceCid: Boolean = true,
    /**
     * Per-ref verification policy. Defaults from [verifyPieceCid] so existing
     * constructions keep their exact behaviour; set it explicitly (e.g.
     * [PieceVerificationMode.WHEN_PIECE_CID_V2]) for catalogs that mix
     * PieceCIDv2 pieces with IPFS-only refs.
     */
    val verificationMode: PieceVerificationMode =
        if (verifyPieceCid) PieceVerificationMode.STRICT else PieceVerificationMode.OFF,
    /** Explicit opt-in to allow metered FilBeam CDN in bulk multi-source transfers. */
    val includeCdnInMultiSource: Boolean = false,
    /** Scheduling policy for metered FilBeam CDN when [PieceRef.cdnEnabled] is true. */
    val cdnPolicy: CdnPolicy = if (includeCdnInMultiSource) CdnPolicy.BULK_ALLOWED else CdnPolicy.FALLBACK_ONLY,
    /** Delay before adding FilBeam on foreground reads under [CdnPolicy.LATENCY_ASSIST]. */
    val cdnLatencyAssistDelay: Duration = Duration.ofMillis(500),
    /** Maximum concurrent active transfer streams across all pieces in this [FocCache]. */
    val maxGlobalStreams: Int = 12,
    /** Stream permits reserved exclusively for [TransferPriority.FOREGROUND] requests. */
    val reservedForegroundStreams: Int = 2,
    /** Enable adaptive multi-provider HTTP `Range` striping for pieces `>= minStripeBytes`. */
    val enableMultiSource: Boolean = true,
    /** Pieces smaller than this threshold bypass sub-range striping and use best-source + hedge. */
    val minStripeBytes: Long = 1_040_384L,
    /**
     * `2^logicalBlockShift` 127-byte Fr32 quads per logical block (`13` -> `1,040,384` bytes,
     * an exact height-15 Fr32 Merkle subtree).
     */
    val logicalBlockShift: Int = 13,
    /** Initial target active streams per piece before marginal-goodput scaling expands further. */
    val initialActiveStreams: Int = 4,
    /** Upper bound on concurrent streams used by the adaptive controller for a single piece. */
    val maxStreamsPerPiece: Int = 12,
    /** Maximum concurrent streams opened against any single provider origin for one piece. */
    val maxStreamsPerProvider: Int = 3,
    /** Minimum predicted completion-time improvement required before splitting an active extent. */
    val splitBenefitMargin: Duration = Duration.ofMillis(100),
    /** No-progress duration before a stream is considered stalled when healthy alternates exist. */
    val stallTimeout: Duration = Duration.ofSeconds(2),
    /** Maximum fraction of piece size (floor: 1 logical block) budgeted for duplicate hedge bytes. */
    val maxDuplicateByteFraction: Double = 0.05,
    /**
     * Automatically register a [android.net.ConnectivityManager.NetworkCallback] when
     * constructed with an Android [android.content.Context] so [FocCache.onNetworkChanged]
     * runs automatically on Wi-Fi <-> Cellular handoffs, VPN transport switches, and
     * offline -> online recovery (unregistered in [FocCache.close]).
     */
    val autoMonitorConnectivity: Boolean = true,
) {
    init {
        require(quotaBytes > 0) { "quotaBytes must be > 0" }
        require(chunkSize > 0) { "chunkSize must be > 0" }
        require(!blockTtl.isNegative) { "blockTtl must be non-negative" }
        require(maxParallelFetches >= 1) { "maxParallelFetches must be >= 1" }
        require(!hedgeDelay.isNegative) { "hedgeDelay must be non-negative" }
        require(!registryCacheTtl.isNegative) { "registryCacheTtl must be non-negative" }
        require(!probeTimeout.isNegative) { "probeTimeout must be non-negative" }
        require(probeConcurrency >= 1) { "probeConcurrency must be >= 1" }
        require(!pieceResolutionTtl.isNegative) { "pieceResolutionTtl must be non-negative" }
        require(!negativePieceResolutionTtl.isNegative) {
            "negativePieceResolutionTtl must be non-negative"
        }
        require(!cdnLatencyAssistDelay.isNegative) { "cdnLatencyAssistDelay must be non-negative" }
        require(maxGlobalStreams >= 1) { "maxGlobalStreams must be >= 1" }
        require(reservedForegroundStreams in 0 until maxGlobalStreams) {
            "reservedForegroundStreams ($reservedForegroundStreams) must be in 0 until maxGlobalStreams ($maxGlobalStreams)"
        }
        require(minStripeBytes >= 1L) { "minStripeBytes must be >= 1" }
        require(logicalBlockShift in 0..14) { "logicalBlockShift ($logicalBlockShift) must be in 0..14" }
        require(initialActiveStreams >= 1) { "initialActiveStreams must be >= 1" }
        require(maxStreamsPerPiece >= 1) { "maxStreamsPerPiece must be >= 1" }
        require(maxStreamsPerProvider >= 1) { "maxStreamsPerProvider must be >= 1" }
        require(!splitBenefitMargin.isNegative) { "splitBenefitMargin must be non-negative" }
        require(!stallTimeout.isNegative && !stallTimeout.isZero) { "stallTimeout must be > 0" }
        require(maxDuplicateByteFraction in 0.0..1.0) {
            "maxDuplicateByteFraction ($maxDuplicateByteFraction) must be in 0.0..1.0"
        }
    }

    internal val logicalBlockBytes: Int
        get() = PieceCidVerifier.IN_BYTES_PER_QUAD * (1 shl logicalBlockShift)

    internal val effectiveCdnPolicy: CdnPolicy
        get() = if (includeCdnInMultiSource && cdnPolicy == CdnPolicy.FALLBACK_ONLY) {
            CdnPolicy.BULK_ALLOWED
        } else {
            cdnPolicy
        }

    /** Parse [ref]'s CID under [verificationMode]; throws only in STRICT mode. */
    internal fun parsedCidFor(ref: PieceRef): ParsedPieceCidV2? =
        if (verificationMode == PieceVerificationMode.STRICT) {
            PieceCidVerifier.parsePieceCidV2(ref.pieceCid)
        } else {
            PieceCidVerifier.parsePieceCidV2OrNull(ref.pieceCid)
        }

    /** True when [parsedCid] must be commitment-verified under [verificationMode]. */
    internal fun shouldVerify(parsedCid: ParsedPieceCidV2?): Boolean =
        verificationMode != PieceVerificationMode.OFF && parsedCid != null
}

/** Summary of the on-disk cache state; analog of the Logos storage module's `space()` result. */
data class SpaceInfo(
    val totalPieces: Long,
    val quotaMaxBytes: Long,
    val quotaUsedBytes: Long,
)
