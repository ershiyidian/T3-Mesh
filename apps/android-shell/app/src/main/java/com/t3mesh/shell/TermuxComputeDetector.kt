package com.t3mesh.shell

import android.content.Context
import android.content.pm.PackageManager
import android.os.Build
import java.net.InetSocketAddress
import java.net.Socket

class TermuxComputeDetector(private val context: Context) {
    fun status(): TermuxStatus {
        val installed = runCatching {
            if (Build.VERSION.SDK_INT >= 33) context.packageManager.getPackageInfo("com.termux", PackageManager.PackageInfoFlags.of(0))
            else @Suppress("DEPRECATION") context.packageManager.getPackageInfo("com.termux", 0)
            true
        }.getOrDefault(false)
        val port = if (installed) listOf(3773, 5733).firstOrNull(::isOpen) else null
        return TermuxStatus(installed, port)
    }

    private fun isOpen(port: Int): Boolean = runCatching {
        Socket().use { it.connect(InetSocketAddress("127.0.0.1", port), 150) }
        true
    }.getOrDefault(false)
}

data class TermuxStatus(val installed: Boolean, val reachablePort: Int?) {
    fun json(): String = org.json.JSONObject()
        .put("installed", installed)
        .put("daemonReachable", reachablePort != null)
        .put("localServerUrl", reachablePort?.let { "http://127.0.0.1:$it" } ?: org.json.JSONObject.NULL)
        .put("codexAvailable", false)
        .toString()
}
