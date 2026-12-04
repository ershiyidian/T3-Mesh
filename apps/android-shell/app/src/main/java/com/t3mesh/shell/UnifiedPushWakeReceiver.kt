package com.t3mesh.shell

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent

class UnifiedPushWakeReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        val bridge = T3AndroidBridge(context)
        when (intent.action) {
            "org.unifiedpush.android.connector.NEW_ENDPOINT" -> UnifiedPushRegistrar(context).endpointReceived(
                intent.getStringExtra("org.unifiedpush.android.connector.ENDPOINT") ?: intent.getStringExtra("endpoint"),
            )
            "org.unifiedpush.android.connector.UNREGISTERED" -> UnifiedPushRegistrar(context).unregistered()
        }
        if (bridge.readNativeDeviceCredentials() != null) MeshEdgeForegroundService.start(context)
    }
}
