package com.t3mesh.shell

import android.content.Context
import org.json.JSONArray
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URI
import java.net.URL

data class GatewayCandidate(
    val environmentId: String,
    val label: String,
    val baseUrl: String,
    val priority: Int,
    val online: Boolean = true,
    val clusterId: String? = null,
)

class GatewayFailoverEngine(
    initialGateways: List<GatewayCandidate> = emptyList(),
    private val probeGateway: (String) -> Boolean,
    private val fetchBootstrapJson: (String) -> String? = { null },
    private val persistGateways: (String) -> Unit = {},
) {
    private var gateways: List<GatewayCandidate> = mergeGateways(emptyList(), initialGateways)
    private var currentIndex: Int = if (gateways.isNotEmpty()) 0 else -1
    private val failedUrls = linkedSetOf<String>()

    @Synchronized
    fun snapshot(): List<GatewayCandidate> = gateways.toList()

    @Synchronized
    fun activeGatewayUrl(): String? = gateways.getOrNull(currentIndex)?.baseUrl

    @Synchronized
    fun activeClusterId(): String? =
        gateways.getOrNull(currentIndex)?.clusterId
            ?: gateways.firstOrNull { !it.clusterId.isNullOrBlank() }?.clusterId

    @Synchronized
    fun knownHosts(): Set<String> = gateways.mapNotNull { hostOf(it.baseUrl) }.toSet()

    @Synchronized
    fun mergeFromJson(values: JSONArray?, fallbackClusterId: String? = null) {
        if (values == null) return
        val parsed = parseGatewayArray(values, fallbackClusterId)
        if (parsed.isEmpty()) return
        replaceGateways(mergeGateways(gateways, parsed))
    }

    @Synchronized
    fun addSeedGateway(gateway: GatewayCandidate) {
        val normalized = normalizeBaseUrl(gateway.baseUrl) ?: return
        replaceGateways(mergeGateways(gateways, listOf(gateway.copy(baseUrl = normalized))))
    }

    @Synchronized
    fun refresh(seedUrls: List<String> = emptyList()): Boolean {
        val candidates = linkedSetOf<String>()
        activeGatewayUrl()?.let { candidates.add(it) }
        gateways.forEach { candidates.add(it.baseUrl) }
        seedUrls.mapNotNull { normalizeBaseUrl(it) }.forEach { candidates.add(it) }
        for (candidate in candidates) {
            val raw = runCatching { fetchBootstrapJson(candidate) }.getOrNull() ?: continue
            val obj = runCatching { JSONObject(raw) }.getOrNull() ?: continue
            val clusterId = obj.optString("clusterId").trim().takeIf { it.isNotEmpty() }
            val discovered = obj.optJSONArray("gateways") ?: continue
            val parsed = parseGatewayArray(discovered, clusterId)
            if (parsed.isNotEmpty()) {
                replaceGateways(mergeGateways(gateways, parsed))
                return true
            }
        }
        return false
    }

    @Synchronized
    fun selectHealthyGateway(preferCurrent: Boolean = true): String? {
        if (gateways.isEmpty()) return null
        val ordered = candidateOrder(preferCurrent)
        val healthy = ordered.filterNot { failedUrls.contains(gateways[it].baseUrl) }
        val fallback = ordered.filter { failedUrls.contains(gateways[it].baseUrl) }
        for (index in healthy + fallback) {
            val base = gateways[index].baseUrl
            if (runCatching { probeGateway(base) }.getOrDefault(false)) {
                currentIndex = index
                failedUrls.remove(base)
                return base
            }
            failedUrls.add(base)
        }
        return null
    }

    @Synchronized
    fun reportSuccess(url: String) {
        val normalized = normalizeBaseUrl(url) ?: return
        failedUrls.remove(normalized)
        gateways.indexOfFirst { it.baseUrl.equals(normalized, ignoreCase = true) }
            .takeIf { it >= 0 }
            ?.let { currentIndex = it }
    }

    @Synchronized
    fun reportFailure(url: String): String? {
        val normalized = normalizeBaseUrl(url) ?: url.trim().trimEnd('/')
        failedUrls.add(normalized)
        if (gateways.isEmpty()) return null
        val failedIndex = gateways.indexOfFirst { it.baseUrl.equals(normalized, ignoreCase = true) }
        val indices = if (failedIndex < 0) {
            gateways.indices.toList()
        } else {
            (1 until gateways.size).map { (failedIndex + it) % gateways.size }
        }
        for (index in indices) {
            val base = gateways[index].baseUrl
            if (runCatching { probeGateway(base) }.getOrDefault(false)) {
                currentIndex = index
                failedUrls.remove(base)
                return base
            }
            failedUrls.add(base)
        }
        return null
    }

    @Synchronized
    fun onNetworkRecovered(seedUrls: List<String> = emptyList()): String? {
        failedUrls.clear()
        refresh(seedUrls)
        return selectHealthyGateway(preferCurrent = true)
    }

    @Synchronized
    fun toJsonString(): String = JSONArray().apply {
        gateways.forEach {
            val item = JSONObject()
                .put("environmentId", it.environmentId)
                .put("label", it.label)
                .put("baseUrl", it.baseUrl)
                .put("priority", it.priority)
                .put("online", it.online)
            if (!it.clusterId.isNullOrBlank()) {
                item.put("clusterId", it.clusterId)
            }
            put(item)
        }
    }.toString()

    private fun candidateOrder(preferCurrent: Boolean): List<Int> {
        if (!preferCurrent || currentIndex !in gateways.indices) return gateways.indices.toList()
        return buildList {
            add(currentIndex)
            for (i in gateways.indices) {
                if (i != currentIndex) add(i)
            }
        }
    }

    private fun replaceGateways(next: List<GatewayCandidate>) {
        val previousActive = activeGatewayUrl()
        gateways = next
        currentIndex = if (previousActive != null) {
            next.indexOfFirst { it.baseUrl.equals(previousActive, ignoreCase = true) }
                .takeIf { it >= 0 } ?: if (next.isNotEmpty()) 0 else -1
        } else {
            if (next.isNotEmpty()) 0 else -1
        }
        persistGateways(toJsonString())
    }

    companion object {
        fun normalizeBaseUrl(raw: String?): String? {
            val trimmed = raw?.trim()?.trimEnd('/').orEmpty()
            if (trimmed.isEmpty()) return null
            val uri = runCatching { URI(trimmed) }.getOrNull() ?: return null
            val scheme = uri.scheme?.lowercase() ?: return null
            val host = uri.host?.lowercase() ?: return null
            if (scheme == "https") return trimmed
            if (scheme == "http" && (host == "127.0.0.1" || host == "localhost" || host == "::1" || host == "[::1]")) {
                return trimmed
            }
            return null
        }

        fun hostOf(baseUrl: String): String? =
            runCatching { URI(baseUrl).host?.lowercase() }.getOrNull()

        fun parseGatewayArray(values: JSONArray, fallbackClusterId: String? = null): List<GatewayCandidate> {
            return (0 until values.length()).mapNotNull { i ->
                val item = values.optJSONObject(i) ?: return@mapNotNull null
                val base = normalizeBaseUrl(item.optString("baseUrl")) ?: return@mapNotNull null
                val cid = item.optString("clusterId").trim().takeIf { it.isNotEmpty() } ?: fallbackClusterId
                GatewayCandidate(
                    environmentId = item.optString("environmentId"),
                    label = item.optString("label"),
                    baseUrl = base,
                    priority = item.optInt("priority", 100),
                    online = item.optBoolean("online", true),
                    clusterId = cid,
                )
            }
        }

        fun mergeGateways(
            existing: List<GatewayCandidate>,
            incoming: List<GatewayCandidate>,
        ): List<GatewayCandidate> {
            val byUrl = linkedMapOf<String, GatewayCandidate>()
            for (gw in existing) {
                val base = normalizeBaseUrl(gw.baseUrl) ?: continue
                byUrl[base.lowercase()] = gw.copy(baseUrl = base)
            }
            for (gw in incoming) {
                val base = normalizeBaseUrl(gw.baseUrl) ?: continue
                val key = base.lowercase()
                val prev = byUrl[key]
                byUrl[key] = gw.copy(
                    baseUrl = base,
                    clusterId = gw.clusterId ?: prev?.clusterId,
                    environmentId = gw.environmentId.ifBlank { prev?.environmentId.orEmpty() },
                    label = gw.label.ifBlank { prev?.label.orEmpty() },
                )
            }
            return byUrl.values.sortedWith(
                compareByDescending<GatewayCandidate> { it.online }
                    .thenBy { it.priority }
                    .thenBy { it.label },
            )
        }
    }
}

class NativeGatewayFailoverPool(context: Context, private val bridge: T3AndroidBridge) {
    private val prefs = context.getSharedPreferences("t3_mesh_gateways", Context.MODE_PRIVATE)
    private val engine: GatewayFailoverEngine

    data class Gateway(val environmentId: String, val label: String, val baseUrl: String, val priority: Int)

    init {
        val initial = load().ifEmpty { bootstrapGateways() }
        engine = GatewayFailoverEngine(
            initialGateways = initial,
            probeGateway = { base -> probe(base) },
            fetchBootstrapJson = { base -> fetchBootstrap(base) },
            persistGateways = { serialized -> prefs.edit().putString("gateways", serialized).apply() },
        )
    }

    @Synchronized
    fun refresh() {
        val seeds = buildList {
            bridge.readNativeDeviceCredentials()?.gatewayUrl?.let { add(it) }
            bridge.readBootstrapObject()?.optString("gatewayUrl")?.takeIf { it.isNotBlank() }?.let { add(it) }
        }
        engine.refresh(seeds)
    }

    @Synchronized
    fun updateFromJson(values: JSONArray?) {
        val clusterId = bridge.readBootstrapObject()?.optString("clusterId")?.trim()?.takeIf { it.isNotEmpty() }
        engine.mergeFromJson(values, clusterId)
    }

    @Synchronized
    fun selectHealthyGateway(): String? {
        if (engine.snapshot().isEmpty()) refresh()
        if (engine.snapshot().isEmpty()) {
            return bridge.readNativeDeviceCredentials()?.gatewayUrl
                ?: bridge.readBootstrapObject()?.optString("gatewayUrl")?.takeIf { it.isNotBlank() }
        }
        return engine.selectHealthyGateway(preferCurrent = true)
    }

    @Synchronized
    fun reportSuccess(url: String) = engine.reportSuccess(url)

    @Synchronized
    fun reportFailure(url: String): String? = engine.reportFailure(url)

    @Synchronized
    fun onNetworkRecovered(): String? {
        val seeds = buildList {
            bridge.readNativeDeviceCredentials()?.gatewayUrl?.let { add(it) }
            bridge.readBootstrapObject()?.optString("gatewayUrl")?.takeIf { it.isNotBlank() }?.let { add(it) }
        }
        return engine.onNetworkRecovered(seeds)
    }

    @Synchronized
    fun activeGatewayUrl(): String? = engine.activeGatewayUrl()

    @Synchronized
    fun activeClusterId(): String? = engine.activeClusterId()

    @Synchronized
    fun knownHosts(): Set<String> = engine.knownHosts()

    @Synchronized
    fun json(): String = engine.toJsonString()

    private fun fetchBootstrap(base: String): String? = runCatching {
        val creds = bridge.readNativeDeviceCredentials()
        val conn = URL("$base/api/mesh/bootstrap").openConnection() as HttpURLConnection
        conn.connectTimeout = 2500
        conn.readTimeout = 2500
        bridge.readManagerToken()?.let { conn.setRequestProperty("Authorization", "Bearer $it") }
        if (creds != null) {
            conn.setRequestProperty("x-t3-device-token", creds.deviceToken)
            conn.setRequestProperty("x-t3-device-id", creds.deviceId)
        }
        val body = if (conn.responseCode in 200..299) {
            conn.inputStream.bufferedReader().use { it.readText() }
        } else {
            null
        }
        conn.disconnect()
        body
    }.getOrNull()

    private fun probe(base: String): Boolean {
        val creds = bridge.readNativeDeviceCredentials()
        if (creds != null) {
            val deviceProbe = runCatching {
                val conn = URL("$base/api/mesh/devices/${creds.deviceId}/commands/pending").openConnection() as HttpURLConnection
                conn.connectTimeout = 2000
                conn.readTimeout = 2000
                conn.setRequestProperty("x-t3-device-token", creds.deviceToken)
                val code = conn.responseCode
                conn.disconnect()
                code
            }.getOrDefault(-1)
            if (deviceProbe in 200..299) return true
            if (deviceProbe != 401 && deviceProbe != 403 && deviceProbe != 404) return false
        }
        return runCatching {
            val conn = URL("$base/").openConnection() as HttpURLConnection
            conn.connectTimeout = 2000
            conn.readTimeout = 2000
            conn.requestMethod = "HEAD"
            val good = conn.responseCode in 200..399
            conn.disconnect()
            good
        }.getOrDefault(false)
    }

    private fun load(): List<GatewayCandidate> = runCatching {
        val json = JSONArray(prefs.getString("gateways", "[]"))
        GatewayFailoverEngine.parseGatewayArray(json)
    }.getOrDefault(emptyList())

    private fun bootstrapGateways(): List<GatewayCandidate> = runCatching {
        val bootstrap = bridge.readBootstrapObject()
        val clusterId = bootstrap?.optString("clusterId")?.trim()?.takeIf { it.isNotEmpty() }
        val listed = bootstrap?.optJSONArray("gateways") ?: JSONArray()
        val result = GatewayFailoverEngine.parseGatewayArray(listed, clusterId)
        val primary = buildList {
            bridge.readNativeDeviceCredentials()?.let {
                add(GatewayCandidate("paired", "Paired gateway", it.gatewayUrl, -1, true, clusterId))
            }
            bootstrap?.optString("gatewayUrl")?.takeIf { it.isNotBlank() }?.let { url ->
                add(GatewayCandidate(bootstrap.optString("environmentId", "bootstrap"), bootstrap.optString("label", "Gateway"), url, 0, true, clusterId))
            }
        }
        GatewayFailoverEngine.mergeGateways(primary, result)
    }.getOrDefault(emptyList())
}