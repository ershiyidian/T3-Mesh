package com.t3mesh.shell

import android.app.*
import android.content.Context
import android.content.Intent
import android.net.ConnectivityManager
import android.net.Network
import android.os.Build
import android.os.IBinder
import androidx.core.app.ServiceCompat
import java.util.concurrent.Executors

class MeshEdgeForegroundService : Service() {
    private lateinit var bridge: T3AndroidBridge
    private lateinit var loop: NativeSseCommandLoop
    private lateinit var heartbeat: MeshEdgeHeartbeatManager
    private lateinit var pool: NativeGatewayFailoverPool
    private lateinit var connectivity: ConnectivityManager
    private val recoveryExecutor = Executors.newSingleThreadExecutor()
    private val callback = object : ConnectivityManager.NetworkCallback() {
        override fun onAvailable(network: Network) {
            recoveryExecutor.execute {
                pool.onNetworkRecovered()
                loop.stop()
                loop.start()
            }
        }
    }
    override fun onCreate() {
        super.onCreate()
        bridge = T3AndroidBridge(this)
        pool = NativeGatewayFailoverPool(this, bridge)
        loop = NativeSseCommandLoop(this, bridge, pool)
        heartbeat = MeshEdgeHeartbeatManager(bridge, pool)
        createChannel()
        val pauseIntent = PendingIntent.getService(this, 1, Intent(this, MeshEdgeForegroundService::class.java).setAction(ACTION_STOP), PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE)
        val notification = Notification.Builder(this, CHANNEL)
            .setSmallIcon(android.R.drawable.stat_notify_sync)
            .setContentTitle("T3 Mesh background connection")
            .setContentText("Device commands remain available")
            .setOngoing(true)
            .addAction(Notification.Action.Builder(null, "Pause background service", pauseIntent).build())
            .build()
        try {
            ServiceCompat.startForeground(this, NOTIFICATION_ID, notification, if (Build.VERSION.SDK_INT >= 29) android.content.pm.ServiceInfo.FOREGROUND_SERVICE_TYPE_REMOTE_MESSAGING else 0)
        } catch (error: RuntimeException) { android.util.Log.e("T3Mesh", "Could not enter foreground", error); stopSelf(); return }
        connectivity = getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager
        runCatching { connectivity.registerDefaultNetworkCallback(callback) }
        loop.setStreamStateListener { heartbeat.setStreamActive(it) }
        UnifiedPushRegistrar(this).register()
        recoveryExecutor.execute { pool.refresh() }
        loop.start(); heartbeat.start()
    }
    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == ACTION_STOP) { getSharedPreferences(PREFS, MODE_PRIVATE).edit().putBoolean(KEY_ENABLED, false).apply(); stopSelf(); return START_NOT_STICKY }
        return START_STICKY
    }
    override fun onDestroy() {
        loop.stop()
        heartbeat.stop()
        recoveryExecutor.shutdownNow()
        runCatching { connectivity.unregisterNetworkCallback(callback) }
        super.onDestroy()
    }
    override fun onBind(intent: Intent?): IBinder? = null
    private fun createChannel() { if (Build.VERSION.SDK_INT >= 26) getSystemService(NotificationManager::class.java).createNotificationChannel(NotificationChannel(CHANNEL, "T3 Mesh background connection", NotificationManager.IMPORTANCE_LOW)) }
    companion object {
        const val ACTION_STOP = "com.t3mesh.shell.STOP_EDGE_SERVICE"
        const val PREFS = "t3_mesh_edge_service"
        const val KEY_ENABLED = "enabled"
        private const val CHANNEL = "t3_mesh_edge_service"
        private const val NOTIFICATION_ID = 45310
        fun start(context: Context) { if (context.getSharedPreferences(PREFS, Context.MODE_PRIVATE).getBoolean(KEY_ENABLED, true)) { val intent = Intent(context, MeshEdgeForegroundService::class.java); if (Build.VERSION.SDK_INT >= 26) context.startForegroundService(intent) else context.startService(intent) } }
    }
}