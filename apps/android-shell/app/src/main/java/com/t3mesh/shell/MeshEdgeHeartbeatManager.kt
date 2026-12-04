package com.t3mesh.shell

import android.os.Build
import org.json.JSONArray
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit

class MeshEdgeHeartbeatManager(private val bridge: T3AndroidBridge) {

    private var executor: ScheduledExecutorService? = null
    @Volatile private var streamActive = false

    fun setStreamActive(active: Boolean) { streamActive = active }

    fun start() {
        stop()
        val scheduler = Executors.newSingleThreadScheduledExecutor { r ->
            Thread(r, "t3-mesh-edge-heartbeat").apply { isDaemon = true }
        }
        executor = scheduler
        scheduler.scheduleWithFixedDelay({ sendHeartbeatOnce() }, 1, 25, TimeUnit.SECONDS)
    }

    fun stop() {
        executor?.shutdownNow()
        executor = null
    }

    private fun sendHeartbeatOnce() {
        if (streamActive) return
        val creds = bridge.ensureEnrolledFromBootstrapIfNeeded() ?: return
        val gatewayUrl = creds.gatewayUrl
        val deviceId = creds.deviceId
        val deviceToken = creds.deviceToken

        try {
            val statusJson = JSONObject(bridge.getDeviceStatusJson())
            val body = JSONObject().apply {
                put("label", creds.label)
                val pushEndpoint = bridge.readPushEndpoint()
                val sleeping = !JSONObject(bridge.getDeviceStatusJson()).optBoolean("screenAwake", true)
                put("presence", if (sleeping && !pushEndpoint.isNullOrBlank()) "asleep-pushable" else "online")
                put("model", Build.MODEL ?: "Android")
                put("osVersion", Build.VERSION.RELEASE ?: Build.VERSION.SDK_INT.toString())
                put("appVersion", "0.1.10")
                put("capabilities", JSONArray().apply {
                    put("device.status")
                    put("device.notify")
                    put("device.confirm")
                    put("device.clipboard.read")
                    put("device.file.pick")
                })
                put("grantedScopes", JSONArray().apply {
                    put("device.status")
                    put("device.notify")
                    put("device.confirm")
                    put("device.clipboard.read")
                    put("device.file.pick")
                })
                put("status", statusJson)
                if (!pushEndpoint.isNullOrBlank()) put("pushChannel", JSONObject().put("kind", "unifiedpush").put("endpoint", pushEndpoint).put("updatedAt", System.currentTimeMillis().toDouble()))
            }.toString()

            val conn = (URL("$gatewayUrl/api/mesh/devices/$deviceId/heartbeat").openConnection() as HttpURLConnection).apply {
                requestMethod = "POST"
                connectTimeout = 5000
                readTimeout = 5000
                doOutput = true
                setRequestProperty("Content-Type", "application/json")
                setRequestProperty("x-t3-device-token", deviceToken)
            }
            conn.outputStream.use { it.write(body.toByteArray(Charsets.UTF_8)) }
            val responseCode = conn.responseCode
            if (responseCode in 200..299) {
                val response = JSONObject(conn.inputStream.bufferedReader().use { it.readText() })
                val pending = response.optJSONArray("pendingCommands") ?: JSONArray()
                for (i in 0 until pending.length()) {
                    // The SSE loop handles commands. Heartbeat only keeps the lease warm.
                }
            }
            conn.disconnect()
        } catch (_: Throwable) {
            // Silent retry on next scheduled heartbeat.
        }
    }
}
