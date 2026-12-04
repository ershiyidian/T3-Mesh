package com.t3mesh.shell

import android.content.Context
import org.json.JSONArray
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL

class NativeGatewayFailoverPool(context: Context, private val bridge: T3AndroidBridge) {
    private val prefs = context.getSharedPreferences("t3_mesh_gateways", Context.MODE_PRIVATE)
    private var gateways: List<Gateway> = load().ifEmpty { bootstrapGateways() }
    private var currentIndex = 0

    data class Gateway(val environmentId: String, val label: String, val baseUrl: String, val priority: Int)

    @Synchronized fun refresh() {
        val creds = bridge.readNativeDeviceCredentials() ?: return
        val discovered = runCatching {
            val conn = URL("${creds.gatewayUrl}/api/mesh/bootstrap").openConnection() as HttpURLConnection
            conn.connectTimeout = 2500
            conn.readTimeout = 2500
            conn.setRequestProperty("Authorization", "Bearer ${bridge.readManagerToken().orEmpty()}")
            conn.setRequestProperty("x-t3-device-token", creds.deviceToken)
            conn.setRequestProperty("x-t3-device-id", creds.deviceId)
            val json = JSONObject(conn.inputStream.bufferedReader().use { it.readText() })
            conn.disconnect()
            json.optJSONArray("gateways") ?: JSONArray()
        }.getOrNull() ?: return
        val parsed = (0 until discovered.length()).mapNotNull { i ->
            val item = discovered.optJSONObject(i) ?: return@mapNotNull null
            val base = item.optString("baseUrl").trimEnd('/')
            if (!base.startsWith("https://") && !base.startsWith("http://127.0.0.1") && !base.startsWith("http://localhost")) return@mapNotNull null
            Gateway(item.optString("environmentId"), item.optString("label"), base, item.optInt("priority", 100))
        }
        store((listOf(Gateway("paired", "Paired gateway", creds.gatewayUrl, -1)) + parsed).distinctBy { it.baseUrl }.sortedBy { it.priority })
    }

    @Synchronized fun updateFromJson(values: JSONArray?) {
        if (values == null) return
        val parsed = (0 until values.length()).mapNotNull { i ->
            val item = values.optJSONObject(i) ?: return@mapNotNull null
            val base = item.optString("baseUrl").trimEnd('/')
            if (!base.startsWith("https://") && !base.startsWith("http://127.0.0.1") && !base.startsWith("http://localhost")) return@mapNotNull null
            Gateway(item.optString("environmentId"), item.optString("label"), base, item.optInt("priority", 100))
        }
        store(parsed)
    }

    @Synchronized fun selectHealthyGateway(): String? {
        if (gateways.isEmpty()) refresh()
        if (gateways.isEmpty()) return bridge.readNativeDeviceCredentials()?.gatewayUrl
        for ((index, gateway) in gateways.withIndex()) {
            if (probe(gateway.baseUrl)) { currentIndex = index; return gateway.baseUrl }
        }
        return null
    }

    @Synchronized fun reportSuccess(url: String) { gateways.indexOfFirst { it.baseUrl == url }.takeIf { it >= 0 }?.let { currentIndex = it } }
    @Synchronized fun reportFailure(url: String): String? {
        val failed = gateways.indexOfFirst { it.baseUrl == url }
        val candidates = if (failed < 0) gateways.indices else (1..gateways.size).map { (failed + it) % gateways.size }
        return candidates.firstOrNull { probe(gateways[it].baseUrl) }?.let { currentIndex = it; gateways[it].baseUrl }
    }
    @Synchronized fun json(): String = JSONArray().apply { gateways.forEach { put(JSONObject().put("environmentId", it.environmentId).put("label", it.label).put("baseUrl", it.baseUrl).put("priority", it.priority)) } }.toString()

    private fun probe(base: String): Boolean = runCatching {
        val creds = bridge.readNativeDeviceCredentials() ?: return false
        val conn = URL("$base/api/mesh/devices/${creds.deviceId}/commands/pending").openConnection() as HttpURLConnection
        conn.connectTimeout = 2000
        conn.readTimeout = 2000
        conn.setRequestProperty("x-t3-device-token", creds.deviceToken)
        val good = conn.responseCode in 200..299
        conn.disconnect()
        good
    }.getOrDefault(false)

    private fun load(): List<Gateway> = runCatching {
        val json = JSONArray(prefs.getString("gateways", "[]"))
        (0 until json.length()).mapNotNull { i -> json.optJSONObject(i)?.let { Gateway(it.optString("environmentId"), it.optString("label"), it.optString("baseUrl"), it.optInt("priority")) } }
    }.getOrDefault(emptyList())
    private fun bootstrapGateways(): List<Gateway> = runCatching {
        val bootstrap = bridge.readBootstrapObject() ?: return emptyList()
        val listed = bootstrap.optJSONArray("gateways") ?: JSONArray()
        val result = (0 until listed.length()).mapNotNull { i ->
            val item = listed.optJSONObject(i) ?: return@mapNotNull null
            Gateway(item.optString("environmentId"), item.optString("label"), item.optString("baseUrl").trimEnd('/'), item.optInt("priority", 100))
        }
        val primary = bridge.readNativeDeviceCredentials()?.let { listOf(Gateway("paired", "Paired gateway", it.gatewayUrl, -1)) }.orEmpty()
        (primary + result).distinctBy { it.baseUrl }.sortedBy { it.priority }
    }.getOrDefault(emptyList())
    private fun store(values: List<Gateway>) { gateways = values; prefs.edit().putString("gateways", json()).apply() }
}
