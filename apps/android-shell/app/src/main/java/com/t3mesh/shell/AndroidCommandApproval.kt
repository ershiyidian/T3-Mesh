package com.t3mesh.shell

import android.app.AlertDialog
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.provider.OpenableColumns
import androidx.core.app.NotificationCompat
import org.json.JSONObject
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.ConcurrentHashMap

data class AndroidCommandDecision(val status: String, val result: JSONObject? = null, val error: String? = null)

object AndroidCommandApproval {
    private data class Request(val action: String, val params: JSONObject, val latch: CountDownLatch, @Volatile var decision: AndroidCommandDecision? = null)
    private val requests = ConcurrentHashMap<String, Request>()
    @Volatile private var activity: T3ShellActivity? = null

    fun attach(value: T3ShellActivity) { activity = value }
    fun detach(value: T3ShellActivity) { if (activity === value) activity = null }

    fun await(context: Context, command: JSONObject): AndroidCommandDecision {
        val id = command.optString("commandId")
        val request = Request(command.optString("action"), command.optJSONObject("params") ?: JSONObject(), CountDownLatch(1))
        requests[id] = request
        activity?.runOnUiThread { activity?.presentMeshApproval(id, request.action, request.params) }
            ?: postApprovalNotification(context, id, command)
        val remaining = ((command.optLong("expiresAt", System.currentTimeMillis() + 60_000) - System.currentTimeMillis()).coerceAtLeast(0) / 1000).coerceAtMost(120)
        request.latch.await(remaining, TimeUnit.SECONDS)
        requests.remove(id)
        return request.decision ?: AndroidCommandDecision("denied", error = "User approval expired")
    }

    fun resolve(id: String, decision: AndroidCommandDecision) {
        requests[id]?.let { it.decision = decision; it.latch.countDown() }
    }

    fun presentFromIntent(activity: T3ShellActivity, intent: Intent?) {
        val id = intent?.getStringExtra(EXTRA_ID) ?: return
        if (!requests.containsKey(id)) return
        val action = intent.getStringExtra(EXTRA_ACTION) ?: return
        val params = runCatching { JSONObject(intent.getStringExtra(EXTRA_PARAMS).orEmpty()) }.getOrDefault(JSONObject())
        activity.presentMeshApproval(id, action, params)
    }

    fun fileMetadata(context: Context, uri: Uri): JSONObject {
        var name = uri.lastPathSegment ?: "file"
        var size: Long? = null
        context.contentResolver.query(uri, null, null, null, null)?.use { cursor ->
            if (cursor.moveToFirst()) {
                val nameColumn = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                val sizeColumn = cursor.getColumnIndex(OpenableColumns.SIZE)
                if (nameColumn >= 0) name = cursor.getString(nameColumn) ?: name
                if (sizeColumn >= 0 && !cursor.isNull(sizeColumn)) size = cursor.getLong(sizeColumn)
            }
        }
        return JSONObject().put("name", name).put("sizeBytes", size ?: JSONObject.NULL).put("uri", uri.toString())
    }

    private fun postApprovalNotification(context: Context, id: String, command: JSONObject) {
        val manager = context.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        if (Build.VERSION.SDK_INT >= 26) manager.createNotificationChannel(NotificationChannel(CHANNEL, "Device command approvals", NotificationManager.IMPORTANCE_HIGH))
        val intent = Intent(context, T3ShellActivity::class.java)
            .putExtra(EXTRA_ID, id)
            .putExtra(EXTRA_ACTION, command.optString("action"))
            .putExtra(EXTRA_PARAMS, command.optJSONObject("params")?.toString() ?: "{}")
            .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_SINGLE_TOP)
        val pending = PendingIntent.getActivity(context, id.hashCode(), intent, PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE)
        manager.notify(id.hashCode(), NotificationCompat.Builder(context, CHANNEL)
            .setSmallIcon(android.R.drawable.ic_dialog_info)
            .setContentTitle("T3 Mesh needs your approval")
            .setContentText(command.optString("action"))
            .setPriority(NotificationCompat.PRIORITY_HIGH)
            .setAutoCancel(true)
            .setContentIntent(pending)
            .build())
    }

    const val EXTRA_ID = "t3.mesh.approval.id"
    const val EXTRA_ACTION = "t3.mesh.approval.action"
    const val EXTRA_PARAMS = "t3.mesh.approval.params"
    private const val CHANNEL = "t3_mesh_approval"
}
