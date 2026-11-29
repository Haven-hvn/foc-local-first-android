package cloud.filecoin.foc.cache

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Pure state machine that filters raw Android [ConnectivityManager.NetworkCallback] events
 * so [FocCache.onNetworkChanged] fires only on genuine connectivity transitions:
 *
 *  1. **No initial-registration false positive:** `registerDefaultNetworkCallback` immediately
 *     delivers `onAvailable` + `onCapabilitiesChanged` for the already-active network; the
 *     first observed network is recorded as baseline without resetting learned stats.
 *  2. **Interface handoff (`Wi-Fi <-> Cellular`):** Switching to a different default network ID
 *     triggers a reset once.
 *  3. **Offline -> online recovery:** Losing the active default network (`onNetworkLost`) sets
 *     `wasDisconnected = true` without resetting while offline; as soon as connectivity returns
 *     (`onNetworkAvailable`), a reset fires even if reconnecting to the same router/network ID.
 *  4. **Underlying VPN transport switch:** If a persistent VPN `Network` remains the default
 *     handle while its underlying transport bitmask changes (e.g. `WIFI|VPN -> CELLULAR|VPN`),
 *     a reset fires while ignoring routine signal-bar / link-bandwidth updates.
 */
internal class NetworkTransitionTracker {
    private val lock = Any()
    private var hasBaseline = false
    private var currentNetworkKey: Any? = null
    private var currentTransportMask: Int = 0
    private var wasDisconnected = false

    /** Record `onAvailable`; returns `true` iff [FocCache.onNetworkChanged] should fire. */
    fun onNetworkAvailable(networkKey: Any): Boolean = synchronized(lock) {
        if (!hasBaseline) {
            hasBaseline = true
            currentNetworkKey = networkKey
            currentTransportMask = 0
            wasDisconnected = false
            return false
        }
        if (wasDisconnected) {
            currentNetworkKey = networkKey
            currentTransportMask = 0
            wasDisconnected = false
            return true
        }
        if (networkKey != currentNetworkKey) {
            currentNetworkKey = networkKey
            currentTransportMask = 0
            return true
        }
        false
    }

    /**
     * Record `onCapabilitiesChanged` with the active transport bitmask; returns `true` iff
     * the underlying transport set changed on the active network (e.g. behind a VPN).
     */
    fun onCapabilitiesChanged(networkKey: Any, transportMask: Int): Boolean = synchronized(lock) {
        if (!hasBaseline) {
            hasBaseline = true
            currentNetworkKey = networkKey
            currentTransportMask = transportMask
            wasDisconnected = false
            return false
        }
        if (networkKey != currentNetworkKey) {
            // Ignore stale capability updates for a non-default network.
            return false
        }
        if (currentTransportMask == 0) {
            currentTransportMask = transportMask
            return false
        }
        if (transportMask != 0 && transportMask != currentTransportMask) {
            currentTransportMask = transportMask
            return true
        }
        false
    }

    /** Record `onLost` for [networkKey]. */
    fun onNetworkLost(networkKey: Any) = synchronized(lock) {
        if (networkKey == currentNetworkKey) {
            currentNetworkKey = null
            currentTransportMask = 0
            wasDisconnected = true
        }
    }

    companion object {
        const val MASK_WIFI = 1 shl 0
        const val MASK_CELLULAR = 1 shl 1
        const val MASK_ETHERNET = 1 shl 2
        const val MASK_VPN = 1 shl 3
        const val MASK_BLUETOOTH = 1 shl 4
    }
}

/**
 * Automatic Android [ConnectivityManager] default-network observer owned by [FocCache]
 * and unregistered idempotently in [FocCache.close].
 */
internal class AndroidConnectivityMonitor private constructor(
    private val unregisterAction: () -> Unit,
) : AutoCloseable {

    private val closed = AtomicBoolean(false)

    val isClosed: Boolean
        get() = closed.get()

    override fun close() {
        if (closed.compareAndSet(false, true)) {
            runCatching { unregisterAction() }
        }
    }

    companion object {
        fun register(context: Context, onNetworkChanged: () -> Unit): AndroidConnectivityMonitor {
            val appContext = context.applicationContext ?: context
            val cm = runCatching {
                appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
            }.getOrNull() ?: return AndroidConnectivityMonitor {}

            val tracker = NetworkTransitionTracker()
            val active = AtomicBoolean(true)

            val callback = object : ConnectivityManager.NetworkCallback() {
                override fun onAvailable(network: Network) {
                    if (!active.get()) return
                    if (tracker.onNetworkAvailable(network)) {
                        runCatching { onNetworkChanged() }
                    }
                }

                override fun onCapabilitiesChanged(
                    network: Network,
                    networkCapabilities: NetworkCapabilities,
                ) {
                    if (!active.get()) return
                    val mask = extractTransportMask(networkCapabilities)
                    if (tracker.onCapabilitiesChanged(network, mask)) {
                        runCatching { onNetworkChanged() }
                    }
                }

                override fun onLost(network: Network) {
                    if (!active.get()) return
                    tracker.onNetworkLost(network)
                }
            }

            val registered = runCatching {
                cm.registerDefaultNetworkCallback(callback)
                true
            }.getOrDefault(false)

            if (!registered) {
                active.set(false)
                return AndroidConnectivityMonitor {}
            }

            return AndroidConnectivityMonitor {
                active.set(false)
                cm.unregisterNetworkCallback(callback)
            }
        }

        private fun extractTransportMask(caps: NetworkCapabilities): Int {
            var mask = 0
            if (caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) {
                mask = mask or NetworkTransitionTracker.MASK_WIFI
            }
            if (caps.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR)) {
                mask = mask or NetworkTransitionTracker.MASK_CELLULAR
            }
            if (caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET)) {
                mask = mask or NetworkTransitionTracker.MASK_ETHERNET
            }
            if (caps.hasTransport(NetworkCapabilities.TRANSPORT_VPN)) {
                mask = mask or NetworkTransitionTracker.MASK_VPN
            }
            if (caps.hasTransport(NetworkCapabilities.TRANSPORT_BLUETOOTH)) {
                mask = mask or NetworkTransitionTracker.MASK_BLUETOOTH
            }
            return mask
        }
    }
}
