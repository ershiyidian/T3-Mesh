package com.t3mesh.shell

import android.content.Context
import org.json.JSONArray
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL
import java.util.concurrent.atomic.AtomicBoolean

class NativeSseCommandLoop(private val context: Context, private val bridge: T3AndroidBridge, private val pool: NativeGatewayFailoverPool) {
    private val prefs = context.getSharedPreferences("t3_mesh_commands", Context.MODE_PRIVATE)
    private val ledger = CommandIdLedger(loadIds())
    private val running = AtomicBoolean(false)
    @Volatile private var worker: Thread? = null
    @Volatile private var streamStateListener: ((Boolean) -> Unit)? = null
    fun setStreamStateListener(listener: (Boolean) -> Unit) { streamStateListener = listener }
    fun start() { if (!running.compareAndSet(false, true)) return; worker = Thread({ loop() }, "t3-mesh-sse").apply { isDaemon = true; start() } }
    fun stop() { running.set(false); worker?.interrupt(); worker = null }

    private fun loop() {
        var delay = 1000L
        while (running.get()) {
            val creds = bridge.ensureEnrolledFromBootstrapIfNeeded()
            val base = pool.selectHealthyGateway() ?: creds?.gatewayUrl
            if (creds != null && base != null) {
                try {
                    pollPending(base, creds)
                    val conn = URL("$base/api/mesh/devices/${creds.deviceId}/stream").openConnection() as HttpURLConnection
                    conn.connectTimeout = 5000; conn.readTimeout = 45000
                    conn.setRequestProperty("x-t3-device-token", creds.deviceToken)
                    conn.setRequestProperty("Accept", "text/event-stream")
                    streamStateListener?.invoke(true)
                    conn.inputStream.bufferedReader().useLines { lines ->
                        var data: String? = null
                        lines.forEach { line ->
                            if (!running.get()) return@forEach
                            if (line.startsWith("data:")) data = line.removePrefix("data:").trim()
                            if (line.isEmpty() && data != null) { runCatching { execute(JSONObject(data!!), base, creds) }; data = null }
                        }
                    }
                    conn.disconnect(); streamStateListener?.invoke(false); pool.reportSuccess(base); delay = 1000
                } catch (_: Throwable) {
                    streamStateListener?.invoke(false)
                    pool.reportFailure(base)
                    runCatching { pollPending(pool.selectHealthyGateway() ?: base, creds) }
                    try { Thread.sleep(delay + (0..500).random()); } catch (_: InterruptedException) { }
                    delay = (delay * 2).coerceAtMost(60_000)
                }
            } else try { Thread.sleep(5000) } catch (_: InterruptedException) { }
        }
    }
    private fun pollPending(base: String, creds: T3AndroidBridge.NativeDeviceCredentials) {
        val conn = URL("$base/api/mesh/devices/${creds.deviceId}/commands/pending").openConnection() as HttpURLConnection
        conn.connectTimeout = 5000; conn.readTimeout = 8000; conn.setRequestProperty("x-t3-device-token", creds.deviceToken)
        val json = JSONObject(conn.inputStream.bufferedReader().use { it.readText() }); conn.disconnect()
        val commands = json.optJSONArray("pendingCommands") ?: json.optJSONArray("commands") ?: JSONArray()
        for (i in 0 until commands.length()) execute(commands.getJSONObject(i), base, creds)
    }
    private fun execute(command: JSONObject, base: String, creds: T3AndroidBridge.NativeDeviceCredentials) {
        val id = command.optString("commandId"); if (id.isBlank() || seen(id)) return
        val action = command.optString("action")
        val legal = setOf("device.status", "device.notify", "device.confirm", "device.clipboard.read", "device.photo.capture", "device.file.pick")
        post(base, creds, "/commands/$id/ack", JSONObject())
        val requiresApproval = command.optBoolean("requiresUserApproval", false)
        val needsInteraction = requiresApproval || action in setOf("device.confirm", "device.clipboard.read", "device.file.pick")
        val decision = if (needsInteraction) AndroidCommandApproval.await(context, command) else null
        val result = if (decision != null && decision.status != "completed") {
            JSONObject().put("status", decision.status).put("error", decision.error ?: "User denied the command")
        } else if (decision?.result != null && action in setOf("device.confirm", "device.clipboard.read", "device.file.pick")) {
            JSONObject().put("status", "completed").put("result", decision.result)
        } else if (action !in legal) JSONObject().put("status", "failed").put("error", "Unsupported capability: $action") else {
            val outcome = bridge.executeMeshCommand(action, command.optJSONObject("params") ?: JSONObject())
            JSONObject().put("status", if (outcome.first) "completed" else "failed").put("result", outcome.second)
        }
        post(base, creds, "/commands/$id/result", result); remember(id)
    }
    private fun post(base: String, creds: T3AndroidBridge.NativeDeviceCredentials, path: String, body: JSONObject) {
        val conn = URL("$base/api/mesh/devices/${creds.deviceId}$path").openConnection() as HttpURLConnection
        conn.requestMethod = "POST"; conn.connectTimeout = 5000; conn.readTimeout = 5000; conn.doOutput = true
        conn.setRequestProperty("Content-Type", "application/json"); conn.setRequestProperty("x-t3-device-token", creds.deviceToken)
        conn.outputStream.use { it.write(body.toString().toByteArray()) }; conn.responseCode; conn.disconnect()
    }
    private fun seen(id: String) = ledger.contains(id)
    private fun remember(id: String) { ledger.record(id); prefs.edit().putString("ids", JSONArray(ledger.snapshot()).toString()).apply() }
    private fun loadIds(): List<String> = runCatching {
        val values = JSONArray(prefs.getString("ids", "[]"))
        (0 until values.length()).map { values.optString(it) }
    }.getOrDefault(emptyList())
}
