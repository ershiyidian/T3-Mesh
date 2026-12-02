package com.t3mesh.shell

import android.app.ActivityManager
import android.app.NotificationChannel
import android.app.NotificationManager
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.SharedPreferences
import android.content.pm.PackageManager
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import android.net.Uri
import android.os.BatteryManager
import android.os.Build
import android.os.PowerManager
import android.webkit.JavascriptInterface
import androidx.core.app.NotificationCompat
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.net.HttpURLConnection
import java.net.InetSocketAddress
import java.net.Socket
import java.net.URL

class T3AndroidBridge(private val context: Context) {

    companion object {
        private const val NOTIFICATION_CHANNEL_ID = "t3_mesh_notifications"
        private const val TERMUX_PACKAGE = "com.termux"
        private val TERMUX_LOCAL_PORTS = intArrayOf(3773, 5733)
        private const val CREDENTIAL_PREFS = "t3_mesh_device_credentials"
        private const val KEY_GATEWAY_URL = "gatewayUrl"
        private const val KEY_DEVICE_ID = "deviceId"
        private const val KEY_DEVICE_TOKEN = "deviceToken"
        private const val KEY_DEVICE_LABEL = "deviceLabel"
    }

    data class NativeDeviceCredentials(
        val gatewayUrl: String,
        val deviceId: String,
        val deviceToken: String,
        val label: String,
    )

    private val credentialPrefs: SharedPreferences by lazy {
        context.getSharedPreferences(CREDENTIAL_PREFS, Context.MODE_PRIVATE)
    }

    @JavascriptInterface
    fun getHostInfoJson(): String {
        val bootstrap = readBootstrapObject()
        val creds = readNativeDeviceCredentials()
        val termuxInstalled = isPackageInstalled(TERMUX_PACKAGE)
        val capabilities = JSONArray().apply {
            put("shell.openExternal")
            put("clipboard.read")
            put("clipboard.write")
            put("device.status")
            put("device.notify")
            put("mesh.bootstrap")
            put("mesh.device.enroll")
            if (termuxInstalled) {
                put("device.termux")
            }
        }
        return JSONObject().apply {
            put("hostKind", "android-shell")
            put("platform", "android")
            put("model", Build.MODEL ?: "Android")
            put("osVersion", Build.VERSION.RELEASE ?: Build.VERSION.SDK_INT.toString())
            put("appVersion", "0.1.10")
            val effectiveDeviceId = creds?.deviceId?.takeIf { it.isNotBlank() }
                ?: bootstrap?.optString("deviceId")?.takeIf { it.isNotBlank() }
            val effectiveLabel = creds?.label?.takeIf { it.isNotBlank() }
                ?: bootstrap?.optString("label")?.takeIf { it.isNotBlank() }
            effectiveDeviceId?.let { put("deviceId", it) }
            effectiveLabel?.let { put("deviceLabel", it) }
            put("capabilities", capabilities)
        }.toString()
    }

    @JavascriptInterface
    fun openExternal(url: String): Boolean {
        return try {
            val uri = Uri.parse(url)
            val scheme = uri.scheme?.lowercase() ?: return false
            if (scheme != "http" && scheme != "https" && scheme != "mailto") return false
            val intent = Intent(Intent.ACTION_VIEW, uri).apply {
                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            }
            context.startActivity(intent)
            true
        } catch (_: Throwable) {
            false
        }
    }

    @JavascriptInterface
    fun readClipboard(): String? {
        return try {
            val clipboard = context.getSystemService(Context.CLIPBOARD_SERVICE) as? ClipboardManager
            val clip = clipboard?.primaryClip ?: return null
            if (clip.itemCount == 0) null else clip.getItemAt(0).coerceToText(context)?.toString()
        } catch (_: Throwable) {
            null
        }
    }

    @JavascriptInterface
    fun writeClipboard(text: String): Boolean {
        return try {
            val clipboard = context.getSystemService(Context.CLIPBOARD_SERVICE) as? ClipboardManager
                ?: return false
            clipboard.setPrimaryClip(ClipData.newPlainText("T3 Mesh", text))
            true
        } catch (_: Throwable) {
            false
        }
    }

    @JavascriptInterface
    fun notify(title: String, body: String, tag: String): Boolean {
        return try {
            val manager = context.getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager
                ?: return false
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                val channel = NotificationChannel(
                    NOTIFICATION_CHANNEL_ID,
                    "T3 Mesh",
                    NotificationManager.IMPORTANCE_DEFAULT,
                )
                manager.createNotificationChannel(channel)
            }
            val notification = NotificationCompat.Builder(context, NOTIFICATION_CHANNEL_ID)
                .setSmallIcon(android.R.drawable.stat_notify_sync)
                .setContentTitle(title)
                .setContentText(body)
                .setAutoCancel(true)
                .build()
            val id = if (tag.isNotBlank()) tag.hashCode() else (System.currentTimeMillis() and 0x7fffffff).toInt()
            manager.notify(id, notification)
            true
        } catch (_: Throwable) {
            false
        }
    }

    @JavascriptInterface
    fun getDeviceStatusJson(): String {
        val batteryIntent = context.registerReceiver(null, IntentFilter(Intent.ACTION_BATTERY_CHANGED))
        val level = batteryIntent?.getIntExtra(BatteryManager.EXTRA_LEVEL, -1) ?: -1
        val scale = batteryIntent?.getIntExtra(BatteryManager.EXTRA_SCALE, -1) ?: -1
        val batteryPercent = if (level >= 0 && scale > 0) (level * 100) / scale else null
        val status = batteryIntent?.getIntExtra(BatteryManager.EXTRA_STATUS, -1) ?: -1
        val isCharging = status == BatteryManager.BATTERY_STATUS_CHARGING ||
            status == BatteryManager.BATTERY_STATUS_FULL

        val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
        val caps = cm?.getNetworkCapabilities(cm.activeNetwork)
        val networkType = when {
            caps == null -> "offline"
            caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) -> "wifi"
            caps.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR) -> "cellular"
            caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET) -> "ethernet"
            else -> "unknown"
        }

        val am = context.getSystemService(Context.ACTIVITY_SERVICE) as? ActivityManager
        val memInfo = ActivityManager.MemoryInfo()
        am?.getMemoryInfo(memInfo)
        val availMb = if (memInfo.availMem > 0) memInfo.availMem / (1024L * 1024L) else null
        val totalMb = if (memInfo.totalMem > 0) memInfo.totalMem / (1024L * 1024L) else null

        val pm = context.getSystemService(Context.POWER_SERVICE) as? PowerManager
        val screenAwake = pm?.isInteractive ?: true

        return JSONObject().apply {
            put("batteryPercent", batteryPercent ?: JSONObject.NULL)
            put("isCharging", isCharging)
            put("networkType", networkType)
            put("memoryAvailableMb", availMb ?: JSONObject.NULL)
            put("memoryTotalMb", totalMb ?: JSONObject.NULL)
            put("screenAwake", screenAwake)
            put("timestamp", System.currentTimeMillis())
        }.toString()
    }

    @JavascriptInterface
    fun getTermuxStatusJson(): String {
        val installed = isPackageInstalled(TERMUX_PACKAGE)
        var reachablePort: Int? = null
        if (installed) {
            for (port in TERMUX_LOCAL_PORTS) {
                if (isLocalPortOpen(port)) {
                    reachablePort = port
                    break
                }
            }
        }
        return JSONObject().apply {
            put("installed", installed)
            put("daemonReachable", reachablePort != null)
            put(
                "localServerUrl",
                if (reachablePort != null) "http://127.0.0.1:$reachablePort" else JSONObject.NULL,
            )
            put("codexAvailable", false)
        }.toString()
    }

    @JavascriptInterface
    fun getMeshBootstrapConfigJson(): String? {
        migrateBootstrapSecretsToNativeStore()
        val raw = readBootstrapObject()
        val creds = readNativeDeviceCredentials()
        val sanitized = JSONObject()
        val gatewayUrl = raw?.optString("gatewayUrl")?.takeIf { it.isNotBlank() }
            ?: creds?.gatewayUrl?.takeIf { it.isNotBlank() }
        val deviceId = creds?.deviceId?.takeIf { it.isNotBlank() }
            ?: raw?.optString("deviceId")?.takeIf { it.isNotBlank() }
        val label = creds?.label?.takeIf { it.isNotBlank() }
            ?: raw?.optString("label")?.takeIf { it.isNotBlank() }
        gatewayUrl?.let { sanitized.put("gatewayUrl", it) }
        raw?.optString("environmentId")?.takeIf { it.isNotBlank() }?.let { sanitized.put("environmentId", it) }
        label?.let { sanitized.put("label", it) }
        raw?.optString("pairingUrl")?.takeIf { it.isNotBlank() }?.let { sanitized.put("pairingUrl", it) }
        raw?.optString("pairingCode")?.takeIf { it.isNotBlank() }?.let { sanitized.put("pairingCode", it) }
        deviceId?.let { sanitized.put("deviceId", it) }
        if (!sanitized.has("gatewayUrl")) return null
        return sanitized.toString()
    }

    @JavascriptInterface
    fun enrollMeshDeviceJson(gatewayUrl: String, authToken: String, deviceLabel: String): String {
        val normalizedGateway = gatewayUrl.trim().trimEnd('/')
        val label = deviceLabel.trim().ifEmpty { Build.MODEL ?: "Android" }
        if (normalizedGateway.isEmpty()) {
            return JSONObject().apply {
                put("ok", false)
                put("error", "gatewayUrl is required")
            }.toString()
        }
        val enrolled = enrollDeviceNative(
            gatewayUrl = normalizedGateway,
            authToken = authToken.trim().ifEmpty { null },
            label = label,
            preferredDeviceId = readNativeDeviceCredentials()?.deviceId,
        )
        return if (enrolled != null) {
            JSONObject().apply {
                put("ok", true)
                put("deviceId", enrolled.deviceId)
                put("label", enrolled.label)
            }.toString()
        } else {
            JSONObject().apply {
                put("ok", false)
                put("error", "Device registration failed")
            }.toString()
        }
    }

    fun readNativeDeviceCredentials(): NativeDeviceCredentials? {
        migrateBootstrapSecretsToNativeStore()
        val gatewayUrl = credentialPrefs.getString(KEY_GATEWAY_URL, null)?.trim().orEmpty()
        val deviceId = credentialPrefs.getString(KEY_DEVICE_ID, null)?.trim().orEmpty()
        val deviceToken = credentialPrefs.getString(KEY_DEVICE_TOKEN, null)?.trim().orEmpty()
        val label = credentialPrefs.getString(KEY_DEVICE_LABEL, null)?.trim().orEmpty()
            .ifEmpty { Build.MODEL ?: "Android" }
        if (gatewayUrl.isEmpty() || deviceId.isEmpty() || deviceToken.isEmpty()) return null
        return NativeDeviceCredentials(
            gatewayUrl = gatewayUrl.trimEnd('/'),
            deviceId = deviceId,
            deviceToken = deviceToken,
            label = label,
        )
    }

    fun ensureEnrolledFromBootstrapIfNeeded(): NativeDeviceCredentials? {
        readNativeDeviceCredentials()?.let { return it }
        val bootstrap = readBootstrapObject() ?: return null
        val gatewayUrl = bootstrap.optString("gatewayUrl").trim().trimEnd('/')
        val enrollmentToken = bootstrap.optString("enrollmentToken").trim()
            .ifEmpty { bootstrap.optString("authToken").trim() }
        if (gatewayUrl.isEmpty() || enrollmentToken.isEmpty()) return null
        val label = bootstrap.optString("label").trim().ifEmpty { Build.MODEL ?: "Android" }
        val preferredDeviceId = bootstrap.optString("deviceId").trim().ifEmpty { null }
        val enrolled = enrollDeviceNative(gatewayUrl, enrollmentToken, label, preferredDeviceId)
        if (enrolled != null) {
            stripBootstrapKeys(setOf("enrollmentToken", "authToken", "deviceToken"))
        }
        return enrolled
    }

    private fun enrollDeviceNative(
        gatewayUrl: String,
        authToken: String?,
        label: String,
        preferredDeviceId: String?,
    ): NativeDeviceCredentials? {
        return try {
            val body = JSONObject().apply {
                put("label", label)
                put("platform", "android")
                if (!preferredDeviceId.isNullOrBlank()) put("deviceId", preferredDeviceId)
                put("model", Build.MODEL ?: "Android")
                put("osVersion", Build.VERSION.RELEASE ?: Build.VERSION.SDK_INT.toString())
                put("appVersion", "0.1.10")
                put("capabilities", JSONArray().apply {
                    put("device.status")
                    put("device.notify")
                    put("device.clipboard.read")
                })
                put("grantedScopes", JSONArray().apply {
                    put("device.status")
                    put("device.notify")
                })
            }.toString()
            val conn = (URL("$gatewayUrl/api/mesh/devices/register").openConnection() as HttpURLConnection).apply {
                requestMethod = "POST"
                connectTimeout = 8000
                readTimeout = 8000
                doOutput = true
                setRequestProperty("Content-Type", "application/json")
                if (!authToken.isNullOrBlank()) {
                    setRequestProperty("Authorization", "Bearer $authToken")
                }
            }
            conn.outputStream.use { it.write(body.toByteArray(Charsets.UTF_8)) }
            val code = conn.responseCode
            val responseBody = (if (code in 200..299) conn.inputStream else conn.errorStream)
                ?.bufferedReader(Charsets.UTF_8)?.use { it.readText() }.orEmpty()
            conn.disconnect()
            if (code !in 200..299) return null
            val json = JSONObject(responseBody)
            val token = json.optString("deviceToken").trim()
            val registeredId = json.optJSONObject("device")?.optString("deviceId")?.trim()
                ?.takeIf { it.isNotEmpty() }
                ?: json.optString("deviceId").trim()
            if (token.isEmpty() || registeredId.isEmpty()) return null
            saveNativeDeviceCredentials(gatewayUrl, registeredId, token, label)
            NativeDeviceCredentials(gatewayUrl, registeredId, token, label)
        } catch (_: Throwable) {
            null
        }
    }

    private fun saveNativeDeviceCredentials(
        gatewayUrl: String,
        deviceId: String,
        deviceToken: String,
        label: String,
    ) {
        credentialPrefs.edit()
            .putString(KEY_GATEWAY_URL, gatewayUrl.trim().trimEnd('/'))
            .putString(KEY_DEVICE_ID, deviceId.trim())
            .putString(KEY_DEVICE_TOKEN, deviceToken.trim())
            .putString(KEY_DEVICE_LABEL, label.trim())
            .apply()
    }

    private fun migrateBootstrapSecretsToNativeStore() {
        val raw = readBootstrapObject() ?: return
        val gatewayUrl = raw.optString("gatewayUrl").trim().trimEnd('/')
        val deviceId = raw.optString("deviceId").trim()
        val deviceToken = raw.optString("deviceToken").trim()
        if (gatewayUrl.isNotEmpty() && deviceId.isNotEmpty() && deviceToken.isNotEmpty()) {
            val label = raw.optString("label").trim().ifEmpty { Build.MODEL ?: "Android" }
            saveNativeDeviceCredentials(gatewayUrl, deviceId, deviceToken, label)
            stripBootstrapKeys(setOf("deviceToken"))
        }
    }

    private fun stripBootstrapKeys(keys: Set<String>): Boolean {
        val file = File(context.filesDir, "mesh-bootstrap.json")
        if (!file.exists()) return false
        return try {
            val obj = JSONObject(file.readText(Charsets.UTF_8))
            var changed = false
            for (key in keys) {
                if (obj.has(key)) {
                    obj.remove(key)
                    changed = true
                }
            }
            if (changed) {
                val tmp = File(context.filesDir, "mesh-bootstrap.json.tmp")
                tmp.writeText(obj.toString(2), Charsets.UTF_8)
                if (!tmp.renameTo(file)) {
                    file.writeText(obj.toString(2), Charsets.UTF_8)
                    tmp.delete()
                }
            }
            changed
        } catch (_: Throwable) {
            false
        }
    }

    @JavascriptInterface
    fun consumeMeshPairingBootstrap(): Boolean {
        return stripBootstrapKeys(setOf("pairingCode", "pairingUrl", "token", "enrollmentToken"))
    }

    fun readBootstrapObject(): JSONObject? {
        val file = File(context.filesDir, "mesh-bootstrap.json")
        if (!file.exists()) return null
        return try {
            JSONObject(file.readText(Charsets.UTF_8))
        } catch (_: Throwable) {
            null
        }
    }

    private fun isPackageInstalled(pkg: String): Boolean {
        return try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                context.packageManager.getPackageInfo(pkg, PackageManager.PackageInfoFlags.of(0))
            } else {
                @Suppress("DEPRECATION")
                context.packageManager.getPackageInfo(pkg, 0)
            }
            true
        } catch (_: Throwable) {
            false
        }
    }

    private fun isLocalPortOpen(port: Int): Boolean {
        return try {
            Socket().use { socket ->
                socket.connect(InetSocketAddress("127.0.0.1", port), 150)
                true
            }
        } catch (_: Throwable) {
            false
        }
    }
}
