package cloud.filecoin.foc.cache

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.addJsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import kotlinx.serialization.json.putJsonObject
import org.junit.Assert.assertEquals
import org.junit.Assume.assumeTrue
import org.junit.Test
import java.io.File
import java.nio.file.Files
import java.security.MessageDigest
import java.time.Duration
import java.time.Instant

/**
 * Opt-in live throughput benchmark against real Filecoin Calibration PDP storage providers.
 *
 * Skipped during normal CI/unit runs unless `FOC_LIVE_BENCH=1` is set (or
 * `~/.cache/foc-bench/run_live_bench.flag` exists). Writes structured benchmark JSON to
 * `benchmarks/calibration-multi-provider-benchmark.json` when `FOC_BENCH_OUT` (or default
 * repo `benchmarks/` path) is writable.
 */
class LiveCalibrationBenchmarkTest {

    private data class LiveSp(
        val id: String,
        val name: String,
        val serviceUrl: String,
    )

    private data class RunMetrics(
        val id: String,
        val label: String,
        val candidateProviders: Int,
        val multiSourceEnabled: Boolean,
        val warmEndpointStats: Boolean,
        val initialStreams: Int,
        val maxStreamsPerPiece: Int,
        val elapsedMs: Long,
        val mbPerSec: Double,
        val mbps: Double,
        val contributors: Int,
        val contributorUrls: List<String>,
        val peakStreams: Int,
        val splits: Int,
        val hedges: Int,
        val duplicateBytes: Long,
    )

    @Test
    fun `live Calibration multi-provider throughput benchmark`() = runBlocking {
        val benchDir = File(System.getProperty("user.home"), ".cache/foc-bench")
        val flagFile = File(benchDir, "run_live_bench.flag")
        assumeTrue(
            "Set FOC_LIVE_BENCH=1 (or touch ~/.cache/foc-bench/run_live_bench.flag) to run live Calibration benchmark",
            System.getenv("FOC_LIVE_BENCH") == "1" || flagFile.isFile,
        )

        val manifestFile = File(benchDir, "uploaded_piece.json")
        assumeTrue("Missing $manifestFile", manifestFile.isFile)
        val logLines = ArrayList<String>()
        val summaryFile = File(benchDir, "benchmark_summary.txt")
        fun log(line: String) {
            println(line)
            logLines += line
            summaryFile.writeText(logLines.joinToString("\n") + "\n")
        }

        val json = Json { ignoreUnknownKeys = true }
        val prettyJson = Json { prettyPrint = true }
        val root = json.parseToJsonElement(manifestFile.readText()).jsonObject
        val pieceCid = root["pieceCid"]!!.jsonPrimitive.content
        val rootCid = root["rootCid"]!!.jsonPrimitive.content
        val depositTx = root["depositTx"]?.jsonPrimitive?.content ?: ""
        val expectedBytes = root["carByteLength"]!!.jsonPrimitive.content.toLong()
        val expectedSha256 = root["carSha256"]!!.jsonPrimitive.content

        val liveSps = root["verifiedServingProviders"]!!.jsonArray.map { el ->
            val obj = el.jsonObject
            LiveSp(
                id = obj["id"]!!.jsonPrimitive.content,
                name = obj["name"]!!.jsonPrimitive.content,
                serviceUrl = obj["serviceUrl"]!!.jsonPrimitive.content,
            )
        }

        log("================================================================================")
        log("LIVE CALIBRATION BENCHMARK: pieceCid=$pieceCid")
        log("Size: $expectedBytes bytes (${String.format("%.2f", expectedBytes / (1024.0 * 1024.0))} MiB) | Serving SPs: ${liveSps.size}")
        log("================================================================================")

        // Shared EndpointStats accumulated across the solo audit to test warm-session selection later!
        val learnedStats = EndpointStats()

        // 1. Measure individual single-stream goodput of each live Calibration SP
        val soloRankings = ArrayList<Pair<LiveSp, RunMetrics?>>()
        for (sp in liveSps) {
            val m = runTrial(
                id = "solo-sp-${sp.id}",
                label = "Solo SP#${sp.id} (${sp.serviceUrl})",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = listOf(sp.serviceUrl),
                enableChainDiscovery = false,
                enableMultiSource = false,
                initialStreams = 1,
                maxStreamsPerPiece = 1,
                maxGlobalStreams = 4,
                fetchTimeoutSec = 40,
                sharedStats = learnedStats,
            )
            soloRankings += sp to m
            if (m != null) {
                log(
                    String.format(
                        "  [SOLO] SP#%-3s %-44s %6d ms | %6.2f MB/s (%6.1f Mbps)",
                        sp.id,
                        sp.serviceUrl,
                        m.elapsedMs,
                        m.mbPerSec,
                        m.mbps,
                    ),
                )
            } else {
                log("  [SOLO] SP#${sp.id} (${sp.serviceUrl}) -> failed/timed out on solo 24 MiB transfer")
            }
        }

        val workingSolo = soloRankings.mapNotNull { (sp, m) -> m?.let { sp to it } }
        check(workingSolo.size >= 2) { "Need at least 2 working solo SPs, got ${workingSolo.size}" }
        val sortedBySpeed = workingSolo.sortedBy { it.second.elapsedMs }
        val fastestSp = sortedBySpeed.first()
        val medianSp = sortedBySpeed[sortedBySpeed.size / 2]
        val endorsedPrimarySp = workingSolo.first() // SP#2 (endorsed default primary)
        val slowestFirstUrls = sortedBySpeed.reversed().map { it.first.serviceUrl }
        val allLiveUrls = liveSps.map { it.serviceUrl }

        log("--------------------------------------------------------------------------------")
        log("Endorsed Primary: SP#${endorsedPrimarySp.first.id} (${endorsedPrimarySp.first.serviceUrl}) -> ${endorsedPrimarySp.second.elapsedMs} ms (${String.format("%.2f", endorsedPrimarySp.second.mbPerSec)} MB/s)")
        log("Median solo SP  : SP#${medianSp.first.id} (${medianSp.first.serviceUrl}) -> ${medianSp.second.elapsedMs} ms (${String.format("%.2f", medianSp.second.mbPerSec)} MB/s)")
        log("Fastest solo SP : SP#${fastestSp.first.id} (${fastestSp.first.serviceUrl}) -> ${fastestSp.second.elapsedMs} ms (${String.format("%.2f", fastestSp.second.mbPerSec)} MB/s)")
        log("--------------------------------------------------------------------------------")

        // 2. Head-to-head scaling configurations
        val matrixResults = ArrayList<RunMetrics>()

        fun recordMatrix(m: RunMetrics?) {
            if (m != null) {
                matrixResults += m
                val dupPct = m.duplicateBytes.toDouble() * 100.0 / expectedBytes.toDouble()
                log(
                    String.format(
                        "  [BENCH] %-48s %6d ms | %6.2f MB/s (%6.1f Mbps) | contrib=%2d peak=%2d splits=%2d hedges=%2d dup=%.2f%%",
                        m.label,
                        m.elapsedMs,
                        m.mbPerSec,
                        m.mbps,
                        m.contributors,
                        m.peakStreams,
                        m.splits,
                        m.hedges,
                        dupPct,
                    ),
                )
            }
        }

        // Baseline 1: Endorsed Primary SP#2 (standard default single-SP retrieval)
        recordMatrix(
            runTrial(
                id = "1sp-endorsed-primary",
                label = "1-SP Single-Stream (Endorsed Primary SP#${endorsedPrimarySp.first.id})",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = listOf(endorsedPrimarySp.first.serviceUrl),
                enableChainDiscovery = false,
                enableMultiSource = false,
                initialStreams = 1,
                maxStreamsPerPiece = 1,
                maxGlobalStreams = 4,
            ),
        )

        // Baseline 2: Median SP
        recordMatrix(
            runTrial(
                id = "1sp-median",
                label = "1-SP Single-Stream (Median SP#${medianSp.first.id})",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = listOf(medianSp.first.serviceUrl),
                enableChainDiscovery = false,
                enableMultiSource = false,
                initialStreams = 1,
                maxStreamsPerPiece = 1,
                maxGlobalStreams = 4,
            ),
        )

        // Baseline 3: Oracle Fastest Single SP
        recordMatrix(
            runTrial(
                id = "1sp-fastest-oracle",
                label = "1-SP Single-Stream (Oracle Fastest SP#${fastestSp.first.id})",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = listOf(fastestSp.first.serviceUrl),
                enableChainDiscovery = false,
                enableMultiSource = false,
                initialStreams = 1,
                maxStreamsPerPiece = 1,
                maxGlobalStreams = 4,
            ),
        )

        // 2-SP Multi-Source (Endorsed pair: SP#2 + SP#9)
        recordMatrix(
            runTrial(
                id = "2sp-endorsed-pair",
                label = "2-SP Multi-Source (Endorsed Pair SP#2+SP#9)",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = allLiveUrls.take(2),
                enableChainDiscovery = false,
                enableMultiSource = true,
                initialStreams = 2,
                maxStreamsPerPiece = 2,
                maxGlobalStreams = 8,
            ),
        )

        // 4-SP Multi-Source
        recordMatrix(
            runTrial(
                id = "4sp-cold",
                label = "4-SP Multi-Source Striping (Cold Stats)",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = allLiveUrls.take(4),
                enableChainDiscovery = false,
                enableMultiSource = true,
                initialStreams = 4,
                maxStreamsPerPiece = 4,
                maxGlobalStreams = 8,
            ),
        )

        // 8-SP Multi-Source
        recordMatrix(
            runTrial(
                id = "8sp-cold",
                label = "8-SP Multi-Source Striping (Cold Stats)",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = allLiveUrls.take(8),
                enableChainDiscovery = false,
                enableMultiSource = true,
                initialStreams = 4,
                maxStreamsPerPiece = 6,
                maxGlobalStreams = 12,
            ),
        )

        // 13-SP Candidate Pool — Production Defaults (initial=2, max=6, Cold Stats)
        recordMatrix(
            runTrial(
                id = "13sp-prod-defaults-cold",
                label = "13-SP Pool (Prod Defaults: init=2, max=6, Cold)",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = allLiveUrls,
                enableChainDiscovery = false,
                enableMultiSource = true,
                initialStreams = 2,
                maxStreamsPerPiece = 6,
                maxGlobalStreams = 8,
            ),
        )

        // 13-SP Candidate Pool — Aggressive Cold Fanout (initial=8, max=12, Cold Stats)
        recordMatrix(
            runTrial(
                id = "13sp-aggressive-fanout-cold",
                label = "13-SP Pool (Aggressive Fanout: init=8, max=12)",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = allLiveUrls,
                enableChainDiscovery = false,
                enableMultiSource = true,
                initialStreams = 8,
                maxStreamsPerPiece = 12,
                maxGlobalStreams = 16,
            ),
        )

        // 13-SP Candidate Pool — Warm Session EndpointStats (Prod Defaults: initial=3, max=6)
        recordMatrix(
            runTrial(
                id = "13sp-warm-session",
                label = "13-SP Pool (Warm Session EndpointStats, max=6)",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = allLiveUrls,
                enableChainDiscovery = false,
                enableMultiSource = true,
                initialStreams = 3,
                maxStreamsPerPiece = 6,
                maxGlobalStreams = 8,
                sharedStats = learnedStats,
            ),
        )

        // Adverse Ordering: Slowest SPs placed FIRST across all working SPs (Cold Stats)
        recordMatrix(
            runTrial(
                id = "adverse-slowest-first-cold",
                label = "Adverse Order: Slowest SPs First (Cold Stats)",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = slowestFirstUrls,
                enableChainDiscovery = false,
                enableMultiSource = true,
                initialStreams = 4,
                maxStreamsPerPiece = 8,
                maxGlobalStreams = 12,
            ),
        )

        // Zero-Config On-Chain Discovery (ONLY pieceCid + FocChain.CALIBRATION)
        recordMatrix(
            runTrial(
                id = "zero-config-onchain-discovery",
                label = "Zero-Config On-Chain Discovery (PieceCID Only)",
                pieceCid = pieceCid,
                expectedBytes = expectedBytes,
                expectedSha256 = expectedSha256,
                providerUrls = emptyList(),
                enableChainDiscovery = true,
                enableChainWarmup = true,
                enableMultiSource = true,
                initialStreams = 4,
                maxStreamsPerPiece = 8,
                maxGlobalStreams = 12,
            ),
        )

        val endorsedBaselineMs = matrixResults.firstOrNull { it.id == "1sp-endorsed-primary" }?.elapsedMs
            ?: endorsedPrimarySp.second.elapsedMs

        val reportObj = buildJsonObject {
            put("benchmark", "foc-cache-live-calibration-multi-provider")
            put("recordedAt", Instant.now().toString())
            put("network", "filecoin-calibration")
            put("chainId", 314159)
            putJsonObject("piece") {
                put("pieceCid", pieceCid)
                put("rootCid", rootCid)
                put("carByteLength", expectedBytes)
                put("carMiB", expectedBytes.toDouble() / (1024.0 * 1024.0))
                put("carSha256", expectedSha256)
                put("depositTxHash", depositTx)
                put("verifiedPieceCidV2", true)
            }
            put("servingProviderCount", liveSps.size)
            putJsonArray("soloProviderProfiles") {
                for ((sp, m) in soloRankings) {
                    addJsonObject {
                        put("providerId", sp.id.toLongOrNull() ?: 0L)
                        put("name", sp.name)
                        put("serviceUrl", sp.serviceUrl)
                        put("status", if (m != null) "ok" else "failed_or_timeout")
                        if (m != null) {
                            put("elapsedMs", m.elapsedMs)
                            put("goodputMBps", round3(m.mbPerSec))
                            put("goodputMbps", round2(m.mbps))
                        }
                    }
                }
            }
            putJsonArray("scenarios") {
                for (m in matrixResults) {
                    addJsonObject {
                        put("id", m.id)
                        put("label", m.label)
                        put("candidateProviders", m.candidateProviders)
                        put("multiSourceEnabled", m.multiSourceEnabled)
                        put("warmEndpointStats", m.warmEndpointStats)
                        put("initialActiveStreams", m.initialStreams)
                        put("maxStreamsPerPiece", m.maxStreamsPerPiece)
                        put("elapsedMs", m.elapsedMs)
                        put("goodputMBps", round3(m.mbPerSec))
                        put("goodputMbps", round2(m.mbps))
                        put("speedupVsEndorsedPrimary", round2(endorsedBaselineMs.toDouble() / m.elapsedMs.toDouble()))
                        put("contributingProviders", m.contributors)
                        putJsonArray("contributorUrls") {
                            m.contributorUrls.forEach { add(kotlinx.serialization.json.JsonPrimitive(it)) }
                        }
                        put("peakConcurrentStreams", m.peakStreams)
                        put("suffixSplits", m.splits)
                        put("selectiveHedges", m.hedges)
                        put("duplicateBytes", m.duplicateBytes)
                        put("duplicateBytePercent", round3(m.duplicateBytes.toDouble() * 100.0 / expectedBytes.toDouble()))
                    }
                }
            }
        }

        val jsonText = prettyJson.encodeToString(reportObj) + "\n"
        File(benchDir, "benchmark_results.json").writeText(jsonText)

        // Write directly into repo benchmarks/ directory as well
        val repoRoot = File(".").canonicalFile.let { cwd ->
            if (cwd.name == "foc-cache") cwd.parentFile else cwd
        }
        val repoOut = File(repoRoot, "benchmarks/calibration-multi-provider-benchmark.json")
        repoOut.parentFile?.mkdirs()
        repoOut.writeText(jsonText)

        log("================================================================================")
        log("Saved repo JSON report to ${repoOut.absolutePath}")
    }

    private fun round2(v: Double): Double = kotlin.math.round(v * 100.0) / 100.0
    private fun round3(v: Double): Double = kotlin.math.round(v * 1000.0) / 1000.0

    private suspend fun runTrial(
        id: String,
        label: String,
        pieceCid: String,
        expectedBytes: Long,
        expectedSha256: String,
        providerUrls: List<String>,
        enableChainDiscovery: Boolean,
        enableChainWarmup: Boolean = false,
        enableMultiSource: Boolean,
        initialStreams: Int,
        maxStreamsPerPiece: Int,
        maxGlobalStreams: Int,
        fetchTimeoutSec: Long = 60,
        sharedStats: EndpointStats? = null,
    ): RunMetrics? {
        val dir = Files.createTempDirectory("foc-live-trial").toFile()
        val config = Config(
            cacheDir = dir,
            quotaBytes = 256L * 1024 * 1024,
            fetchTimeout = Duration.ofSeconds(fetchTimeoutSec),
            probeTimeout = Duration.ofSeconds(8),
            probeConcurrency = 20,
            enableProviderLookup = false,
            enableChainProviderResolution = enableChainDiscovery,
            verifyPieceCid = true,
            enableMultiSource = enableMultiSource,
            initialActiveStreams = initialStreams,
            maxStreamsPerPiece = maxStreamsPerPiece,
            maxGlobalStreams = maxGlobalStreams,
            reservedForegroundStreams = 2.coerceAtMost(maxGlobalStreams - 1),
            stallTimeout = Duration.ofMillis(2_000),
            autoMonitorConnectivity = false,
        )
        val remote = if (sharedStats != null) {
            RemoteStore(config, endpointStats = sharedStats)
        } else {
            RemoteStore(config)
        }
        val cache = FocCache.forJvmTest(config, retriever = remote)
        return try {
            if (enableChainWarmup) {
                cache.warmupProviders(listOf(FocChain.CALIBRATION))
            }
            val ref = PieceRef(
                pieceCid = pieceCid,
                size = expectedBytes,
                providerServiceUrls = providerUrls,
                chain = FocChain.CALIBRATION,
            )
            val startNs = System.nanoTime()
            val bytes = cache.get(ref)
            val elapsedMs = ((System.nanoTime() - startNs) / 1_000_000L).coerceAtLeast(1L)

            assertEquals("Byte length mismatch in $label", expectedBytes, bytes.size.toLong())
            val actualSha256 = MessageDigest.getInstance("SHA-256")
                .digest(bytes)
                .joinToString("") { "%02x".format(it) }
            assertEquals("SHA-256 mismatch in $label", expectedSha256, actualSha256)

            val summary = remote.lastMultiSourceSummary
            val mbPerSec = (expectedBytes.toDouble() / (1024.0 * 1024.0)) / (elapsedMs.toDouble() / 1000.0)
            val mbps = (expectedBytes.toDouble() * 8.0 / 1_000_000.0) / (elapsedMs.toDouble() / 1000.0)

            RunMetrics(
                id = id,
                label = label,
                candidateProviders = if (providerUrls.isNotEmpty()) providerUrls.size else 13,
                multiSourceEnabled = enableMultiSource,
                warmEndpointStats = sharedStats != null && enableMultiSource,
                initialStreams = initialStreams,
                maxStreamsPerPiece = maxStreamsPerPiece,
                elapsedMs = elapsedMs,
                mbPerSec = mbPerSec,
                mbps = mbps,
                contributors = summary?.contributors?.size ?: 1,
                contributorUrls = summary?.contributors?.sorted() ?: providerUrls.take(1),
                peakStreams = summary?.peakConcurrentStreams ?: 1,
                splits = summary?.splitsPerformed ?: 0,
                hedges = summary?.hedgesLaunched ?: 0,
                duplicateBytes = summary?.duplicateBytes ?: 0L,
            )
        } catch (e: Exception) {
            println("  [WARN] Trial '$label' failed: ${e.javaClass.simpleName}: ${e.message}")
            null
        } finally {
            cache.close()
            dir.deleteRecursively()
        }
    }
}
