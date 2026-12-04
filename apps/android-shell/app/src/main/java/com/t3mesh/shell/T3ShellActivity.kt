package com.t3mesh.shell

import android.annotation.SuppressLint
import android.content.Intent
import android.net.Uri
import android.os.Bundle
import android.util.Log
import android.webkit.ConsoleMessage
import android.webkit.ValueCallback
import android.webkit.WebChromeClient
import android.webkit.WebResourceRequest
import android.webkit.WebResourceResponse
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import androidx.activity.OnBackPressedCallback
import androidx.activity.result.contract.ActivityResultContracts
import android.Manifest
import android.content.pm.PackageManager
import android.os.Build
import androidx.core.content.ContextCompat
import androidx.appcompat.app.AppCompatActivity
import androidx.webkit.WebViewAssetLoader
import java.net.HttpURLConnection
import java.net.URL
import java.util.concurrent.Executors

class T3ShellActivity : AppCompatActivity() {

    private val notificationPermission = registerForActivityResult(ActivityResultContracts.RequestPermission()) { }
    private var activeApprovalId: String? = null
    private val approvalFilePicker = registerForActivityResult(ActivityResultContracts.OpenDocument()) { uri ->
        val id = activeApprovalId ?: return@registerForActivityResult
        activeApprovalId = null
        if (uri == null) AndroidCommandApproval.resolve(id, AndroidCommandDecision("denied", error = "File selection cancelled"))
        else {
            runCatching { contentResolver.takePersistableUriPermission(uri, Intent.FLAG_GRANT_READ_URI_PERMISSION) }
            AndroidCommandApproval.resolve(id, AndroidCommandDecision("completed", AndroidCommandApproval.fileMetadata(this, uri)))
        }
    }

    private lateinit var webView: WebView
    private lateinit var bridge: T3AndroidBridge
    private var filePathCallback: ValueCallback<Array<Uri>>? = null
    private val uiProbe = Executors.newSingleThreadExecutor()
    private var loadingRemoteUi = false

    private val filePickerLauncher =
        registerForActivityResult(ActivityResultContracts.OpenMultipleDocuments()) { uris ->
            filePathCallback?.onReceiveValue(uris.toTypedArray())
            filePathCallback = null
        }

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        bridge = T3AndroidBridge(this)
        MeshEdgeForegroundService.start(this)
        if (Build.VERSION.SDK_INT >= 33 && ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED) {
            notificationPermission.launch(Manifest.permission.POST_NOTIFICATIONS)
        }

        val assetLoader = WebViewAssetLoader.Builder()
            .addPathHandler("/", WebViewAssetLoader.AssetsPathHandler(this))
            .build()

        webView = WebView(this).apply {
            setBackgroundColor(0xFF09090B.toInt())
            fitsSystemWindows = true
            settings.apply {
                javaScriptEnabled = true
                domStorageEnabled = true
                mediaPlaybackRequiresUserGesture = false
                mixedContentMode = WebSettings.MIXED_CONTENT_COMPATIBILITY_MODE
                allowFileAccess = false
                allowContentAccess = true
                userAgentString = "$userAgentString T3MeshAndroidShell/0.1.10"
            }
            addJavascriptInterface(bridge, "__T3_ANDROID_BRIDGE__")
            webViewClient = object : WebViewClient() {
                override fun shouldInterceptRequest(
                    view: WebView,
                    request: WebResourceRequest,
                ): WebResourceResponse? {
                    if (request.url.host == "appassets.androidplatform.net") {
                        val rawPath = request.url.path?.trimStart('/').orEmpty()
                        val assetPath = if (rawPath.isEmpty()) "web/index.html" else "web/$rawPath"
                        val mappedUri = request.url.buildUpon().path("/$assetPath").build()
                        val response = assetLoader.shouldInterceptRequest(mappedUri)
                        if (response != null) {
                            return response
                        }
                        // SPA fallback for client-side routes (e.g. /settings/connections)
                        if (!rawPath.contains('.')) {
                            val fallbackUri = request.url.buildUpon().path("/web/index.html").build()
                            return assetLoader.shouldInterceptRequest(fallbackUri)
                        }
                    }
                    return super.shouldInterceptRequest(view, request)
                }

                override fun shouldOverrideUrlLoading(
                    view: WebView,
                    request: WebResourceRequest,
                ): Boolean {
                    val url = request.url.toString()
                    val host = request.url.host ?: return false
                    if (host == "appassets.androidplatform.net" || host == "127.0.0.1" || host == "localhost") {
                        return false
                    }
                    val bootstrapHost = bridge.readBootstrapObject()
                        ?.optString("gatewayUrl")
                        ?.takeIf { it.isNotBlank() }
                        ?.let { Uri.parse(it).host }
                    if (bootstrapHost != null && host == bootstrapHost) {
                        return false
                    }
                    return bridge.openExternal(url)
                }

                override fun onReceivedError(view: WebView, request: WebResourceRequest, error: android.webkit.WebResourceError) {
                    if (request.isForMainFrame && loadingRemoteUi) {
                        loadingRemoteUi = false
                        view.post { view.loadUrl(OFFLINE_UI_URL) }
                    }
                    super.onReceivedError(view, request, error)
                }
            }
            webChromeClient = object : WebChromeClient() {
                override fun onConsoleMessage(consoleMessage: ConsoleMessage): Boolean {
                    Log.i(
                        "T3Shell",
                        "[JS:${consoleMessage.messageLevel()}] ${consoleMessage.message()} (${consoleMessage.sourceId()}:${consoleMessage.lineNumber()})",
                    )
                    return super.onConsoleMessage(consoleMessage)
                }

                override fun onShowFileChooser(
                    webView: WebView,
                    callback: ValueCallback<Array<Uri>>,
                    params: FileChooserParams,
                ): Boolean {
                    filePathCallback?.onReceiveValue(null)
                    filePathCallback = callback
                    val mimeTypes = params.acceptTypes.filter { it.isNotBlank() }.toTypedArray()
                    filePickerLauncher.launch(if (mimeTypes.isNotEmpty()) mimeTypes else arrayOf("*/*"))
                    return true
                }
            }
        }

        setContentView(webView)

        onBackPressedDispatcher.addCallback(
            this,
            object : OnBackPressedCallback(true) {
                override fun handleOnBackPressed() {
                    if (webView.canGoBack()) {
                        webView.goBack()
                    } else {
                        isEnabled = false
                        onBackPressedDispatcher.onBackPressed()
                    }
                }
            },
        )

        loadBestAvailableUi()
        AndroidCommandApproval.presentFromIntent(this, intent)
    }

    override fun onResume() { super.onResume(); AndroidCommandApproval.attach(this) }
    override fun onPause() { AndroidCommandApproval.detach(this); super.onPause() }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        AndroidCommandApproval.presentFromIntent(this, intent)
    }

    fun presentMeshApproval(id: String, action: String, params: org.json.JSONObject) {
        if (isFinishing || isDestroyed) return
        activeApprovalId = id
        val label = when (action) {
            "device.clipboard.read" -> "Read clipboard contents?"
            "device.file.pick" -> "Choose a file to share with this device command?"
            "device.confirm" -> params.optString("message", "Confirm this device command?")
            else -> "Allow $action?"
        }
        androidx.appcompat.app.AlertDialog.Builder(this)
            .setTitle("T3 Mesh approval")
            .setMessage(label)
            .setNegativeButton("Deny") { _, _ ->
                activeApprovalId = null
                AndroidCommandApproval.resolve(id, AndroidCommandDecision("denied", error = "User denied the command"))
            }
            .setPositiveButton("Allow") { _, _ ->
                when (action) {
                    "device.clipboard.read" -> AndroidCommandApproval.resolve(id, AndroidCommandDecision("completed", org.json.JSONObject().put("text", bridge.readClipboard() ?: org.json.JSONObject.NULL)))
                    "device.file.pick" -> approvalFilePicker.launch(arrayOf("*/*"))
                    "device.confirm" -> AndroidCommandApproval.resolve(id, AndroidCommandDecision("completed", org.json.JSONObject().put("confirmed", true)))
                    else -> AndroidCommandApproval.resolve(id, AndroidCommandDecision("completed", org.json.JSONObject().put("approved", true)))
                }
            }
            .setOnCancelListener {
                activeApprovalId = null
                AndroidCommandApproval.resolve(id, AndroidCommandDecision("denied", error = "User dismissed the approval"))
            }
            .show()
    }

    private fun loadBestAvailableUi() {
        val bootstrap = bridge.readBootstrapObject()
        val remoteFirst = bootstrap?.optBoolean("preferRemoteWebUi", false) == true
        val gateway = bridge.readNativeDeviceCredentials()?.gatewayUrl
            ?: bootstrap?.optString("gatewayUrl")?.takeIf { it.isNotBlank() }
        if (!remoteFirst || gateway == null) {
            webView.loadUrl(OFFLINE_UI_URL)
            return
        }
        uiProbe.execute {
            val reachable = runCatching {
                val connection = URL("$gateway/").openConnection() as HttpURLConnection
                connection.connectTimeout = 1500
                connection.readTimeout = 1500
                connection.requestMethod = "HEAD"
                val success = connection.responseCode in 200..399
                connection.disconnect()
                success
            }.getOrDefault(false)
            runOnUiThread {
                loadingRemoteUi = reachable
                webView.loadUrl(if (reachable) "$gateway/" else OFFLINE_UI_URL)
            }
        }
    }

    override fun onDestroy() {
        AndroidCommandApproval.detach(this)
        filePathCallback?.onReceiveValue(null)
        filePathCallback = null
        uiProbe.shutdownNow()
        webView.destroy()
        super.onDestroy()
    }

    companion object { private const val OFFLINE_UI_URL = "https://appassets.androidplatform.net/" }
}
