package cloud.filecoin.foc.cache

import kotlinx.coroutines.runBlocking
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okio.Buffer
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File
import java.nio.file.Files
import java.time.Duration

/**
 * Verifies automatic connectivity transition filtering ([NetworkTransitionTracker]) and
 * end-to-end [FocCache.onNetworkChanged] recovery after offline/interface transitions.
 */
class ConnectivityMonitorTest {

    private lateinit var rpc: MockWebServer
    private lateinit var sp: MockWebServer
    private lateinit var tmpDir: File

    @Before
    fun setUp() {
        rpc = MockWebServer().apply { start() }
        sp = MockWebServer().apply { start() }
        tmpDir = Files.createTempDirectory("foc-conn").toFile()
        FilecoinNetworks.rpcUrlForTest(FocChain.CALIBRATION, rpc.url("/").toString())
    }

    @After
    fun tearDown() {
        FilecoinNetworks.clearForTest()
        runCatching { rpc.close() }
        runCatching { sp.close() }
        tmpDir.deleteRecursively()
    }

    @Test
    fun `initial callback registration captures baseline without spurious reset`() {
        val tracker = NetworkTransitionTracker()
        assertFalse(tracker.onNetworkAvailable("wifi-1"))
        assertFalse(tracker.onCapabilitiesChanged("wifi-1", NetworkTransitionTracker.MASK_WIFI))
        // Repeated signal-strength / link-bandwidth callbacks on the same network+transport do not fire
        assertFalse(tracker.onCapabilitiesChanged("wifi-1", NetworkTransitionTracker.MASK_WIFI))
        assertFalse(tracker.onNetworkAvailable("wifi-1"))
    }

    @Test
    fun `wifi to cellular handoff and back triggers reset exactly once per switch`() {
        val tracker = NetworkTransitionTracker()
        assertFalse(tracker.onNetworkAvailable("wifi-1"))
        assertFalse(tracker.onCapabilitiesChanged("wifi-1", NetworkTransitionTracker.MASK_WIFI))

        // Switch default network to cellular
        assertTrue(tracker.onNetworkAvailable("cell-2"))
        // Initial capabilities callback for cell-2 establishes transport mask without double-firing
        assertFalse(tracker.onCapabilitiesChanged("cell-2", NetworkTransitionTracker.MASK_CELLULAR))
        // Stale capability callback from old wifi-1 is ignored
        assertFalse(tracker.onCapabilitiesChanged("wifi-1", NetworkTransitionTracker.MASK_WIFI))
        // Losing old wifi-1 after cell-2 is already default does NOT mark cell-2 disconnected
        tracker.onNetworkLost("wifi-1")
        assertFalse(tracker.onCapabilitiesChanged("cell-2", NetworkTransitionTracker.MASK_CELLULAR))

        // Switch back to a new Wi-Fi network
        assertTrue(tracker.onNetworkAvailable("wifi-3"))
    }

    @Test
    fun `offline disconnect followed by reconnect to same network triggers reset on recovery`() {
        val tracker = NetworkTransitionTracker()
        assertFalse(tracker.onNetworkAvailable("wifi-home"))
        assertFalse(tracker.onCapabilitiesChanged("wifi-home", NetworkTransitionTracker.MASK_WIFI))

        // Device goes offline in elevator/tunnel
        tracker.onNetworkLost("wifi-home")

        // Reconnects to the exact same network ID -> MUST fire reset so offline backoffs clear!
        assertTrue(tracker.onNetworkAvailable("wifi-home"))
        assertFalse(tracker.onCapabilitiesChanged("wifi-home", NetworkTransitionTracker.MASK_WIFI))
    }

    @Test
    fun `underlying transport change behind persistent VPN network triggers reset`() {
        val tracker = NetworkTransitionTracker()
        val wifiVpn = NetworkTransitionTracker.MASK_WIFI or NetworkTransitionTracker.MASK_VPN
        val cellVpn = NetworkTransitionTracker.MASK_CELLULAR or NetworkTransitionTracker.MASK_VPN

        assertFalse(tracker.onNetworkAvailable("vpn-net"))
        assertFalse(tracker.onCapabilitiesChanged("vpn-net", wifiVpn))
        // Same transport mask (signal bar change) -> ignored
        assertFalse(tracker.onCapabilitiesChanged("vpn-net", wifiVpn))
        // Underlying transport flips from Wi-Fi to Cellular under the same VPN handle -> fires!
        assertTrue(tracker.onCapabilitiesChanged("vpn-net", cellVpn))
        // Subsequent updates on cellVpn -> ignored
        assertFalse(tracker.onCapabilitiesChanged("vpn-net", cellVpn))
    }

    @Test
    fun `onNetworkChanged clears negative offline registry and piece caches plus transient SP backoff`() = runBlocking {
        val payload = ByteArray(512) { (it * 13 and 0xFF).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(payload)
        val spUrl = sp.url("/").toString().trimEnd('/')

        val config = Config(
            cacheDir = tmpDir,
            enableProviderLookup = false,
            enableChainProviderResolution = true,
            negativePieceResolutionTtl = Duration.ofMinutes(5), // Long negative TTL to prove instant eviction!
            registryCacheTtl = Duration.ofDays(7),
        )
        var nowMs = 10_000L
        val stats = EndpointStats(clockMs = { nowMs })
        val remote = RemoteStore(config, endpointStats = stats)
        val cache = FocCache.forJvmTest(config, retriever = remote)
        try {
            val ref = PieceRef(
                pieceCid = cid,
                size = payload.size.toLong(),
                providerServiceUrls = emptyList(),
                chain = FocChain.CALIBRATION,
            )

            // 1. Simulate offline / flaky network: RPC returns error -> empty registry cached,
            //    and SP has transient failure backoff recorded.
            rpc.enqueue(
                MockResponse().setResponseCode(503).setBody("offline gateway"),
            )
            remote.endpointStats.recordTransientFailure(spUrl)
            remote.endpointStats.recordSoloCorruption("https://bad.sp")

            assertThrows(PieceUnavailableException::class.java) {
                runBlocking { cache.get(ref) }
            }
            assertTrue(remote.endpointStats.snapshot(spUrl).inBackoff)

            // 2. Device reconnects -> automatic connectivity callback invokes cache.onNetworkChanged()!
            val tracker = NetworkTransitionTracker()
            tracker.onNetworkAvailable("cell-dead")
            tracker.onNetworkLost("cell-dead")
            if (tracker.onNetworkAvailable("wifi-live")) {
                cache.onNetworkChanged()
            }

            assertFalse("Transient SP backoff must clear on network change", remote.endpointStats.snapshot(spUrl).inBackoff)
            assertTrue("Solo corruption probation must survive network change", remote.endpointStats.snapshot("https://bad.sp").inBackoff)

            // 3. Immediately retry WITHOUT waiting 5 minutes for negativePieceResolutionTtl!
            rpc.enqueue(
                MockResponse().setResponseCode(200).setBody(
                    """{"jsonrpc":"2.0","id":1,"result":"${PageBuilder.page(listOf(PageBuilder.provider(1, spUrl, "sp-1")))}"}""",
                ),
            )
            // HEAD probe + GET piece
            sp.enqueue(
                MockResponse()
                    .setResponseCode(200)
                    .setHeader("Content-Type", "application/octet-stream")
                    .setHeader("Content-Length", payload.size),
            )
            sp.enqueue(
                MockResponse()
                    .setResponseCode(200)
                    .setHeader("Content-Type", "application/octet-stream")
                    .setHeader("Content-Length", payload.size)
                    .setBody(Buffer().write(payload)),
            )

            val got = cache.get(ref)
            assertArrayEquals(payload, got)
            assertEquals(2, rpc.requestCount)
        } finally {
            cache.close()
        }
    }
}
