package com.t3mesh.shell

import android.annotation.SuppressLint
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
import androidx.appcompat.app.AppCompatActivity
import androidx.webkit.WebViewAssetLoader

class T3ShellActivity : AppCompatActivity() {

    private lateinit var webView: WebView
    private lateinit var bridge: T3AndroidBridge
    private lateinit var heartbeatManager: MeshEdgeHeartbeatManager
    private var filePathCallback: ValueCallback<Array<Uri>>? = null

    private val filePickerLauncher =
        registerForActivityResult(ActivityResultContracts.OpenMultipleDocuments()) { uris ->
            filePathCallback?.onReceiveValue(uris.toTypedArray())
            filePathCallback = null
        }

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        bridge = T3AndroidBridge(this)
        heartbeatManager = MeshEdgeHeartbeatManager(bridge)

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

        webView.loadUrl("https://appassets.androidplatform.net/")
        heartbeatManager.start()
    }

    override fun onDestroy() {
        heartbeatManager.stop()
        filePathCallback?.onReceiveValue(null)
        filePathCallback = null
        webView.destroy()
        super.onDestroy()
    }
}
