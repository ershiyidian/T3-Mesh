package com.t3mesh.shell

import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import java.util.UUID

class UnifiedPushRegistrar(private val context: Context) {
    private val prefs = context.getSharedPreferences("t3_mesh_unifiedpush", Context.MODE_PRIVATE)

    fun register(): Boolean {
        @Suppress("DEPRECATION")
        val receivers = runCatching {
            context.packageManager.queryBroadcastReceivers(Intent(ACTION_REGISTER), PackageManager.MATCH_DEFAULT_ONLY)
        }.getOrDefault(emptyList<android.content.pm.ResolveInfo>())
        val distributor = receivers.firstOrNull { it.activityInfo?.packageName in SUPPORTED_DISTRIBUTORS }?.activityInfo?.packageName
            ?: SUPPORTED_DISTRIBUTORS.firstOrNull { installed(it) }
            ?: return false
        val connectorToken = prefs.getString(KEY_TOKEN, null) ?: UUID.randomUUID().toString().also { prefs.edit().putString(KEY_TOKEN, it).apply() }
        return runCatching {
            context.sendBroadcast(Intent(ACTION_REGISTER).setPackage(distributor)
                .putExtra(EXTRA_PACKAGE, context.packageName)
                .putExtra(EXTRA_TOKEN, connectorToken))
            prefs.edit().putString(KEY_DISTRIBUTOR, distributor).putBoolean(KEY_REQUESTED, true).apply()
            true
        }.getOrDefault(false)
    }

    fun status(): String = org.json.JSONObject()
        .put("registered", prefs.getBoolean(KEY_REGISTERED, false))
        .put("registrationRequested", prefs.getBoolean(KEY_REQUESTED, false))
        .put("distributor", prefs.getString(KEY_DISTRIBUTOR, null) ?: org.json.JSONObject.NULL)
        .put("endpoint", context.getSharedPreferences("t3_mesh_device_credentials", Context.MODE_PRIVATE).getString("pushEndpoint", null) ?: org.json.JSONObject.NULL)
        .toString()

    fun endpointReceived(endpoint: String?) {
        context.getSharedPreferences("t3_mesh_device_credentials", Context.MODE_PRIVATE).edit()
            .putString("pushEndpoint", endpoint?.takeIf { it.isNotBlank() }).apply()
        prefs.edit().putBoolean(KEY_REGISTERED, !endpoint.isNullOrBlank()).apply()
    }

    fun unregistered() {
        endpointReceived(null)
        prefs.edit().putBoolean(KEY_REQUESTED, false).apply()
    }

    private fun installed(packageName: String): Boolean = runCatching {
        if (android.os.Build.VERSION.SDK_INT >= 33) context.packageManager.getPackageInfo(packageName, PackageManager.PackageInfoFlags.of(0))
        else @Suppress("DEPRECATION") context.packageManager.getPackageInfo(packageName, 0)
        true
    }.getOrDefault(false)

    companion object {
        const val ACTION_REGISTER = "org.unifiedpush.android.distributor.REGISTER"
        const val EXTRA_PACKAGE = "org.unifiedpush.android.connector.PACKAGE"
        const val EXTRA_TOKEN = "org.unifiedpush.android.connector.TOKEN"
        private const val KEY_TOKEN = "connectorToken"
        private const val KEY_DISTRIBUTOR = "distributor"
        private const val KEY_REGISTERED = "registered"
        private const val KEY_REQUESTED = "registrationRequested"
        private val SUPPORTED_DISTRIBUTORS = listOf("io.heckel.ntfy", "org.unifiedpush.distributor.nupd", "com.ptma")
    }
}
