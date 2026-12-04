package com.t3mesh.shell

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent

class BootCompletedReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        if (intent.action in setOf(Intent.ACTION_BOOT_COMPLETED, Intent.ACTION_MY_PACKAGE_REPLACED, "com.htc.intent.action.QUICKBOOT_POWERON") && T3AndroidBridge(context).readNativeDeviceCredentials() != null) MeshEdgeForegroundService.start(context)
    }
}
