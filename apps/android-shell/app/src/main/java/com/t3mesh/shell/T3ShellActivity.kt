package com.t3mesh.shell

import android.Manifest
import android.annotation.SuppressLint
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.net.ConnectivityManager
import android.net.Network
import android.net.Uri
import android.os.Build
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
import android.widget.FrameLayout
import androidx.activity.OnBackPressedCallback
import androidx.activity.result.contract.ActivityResultContracts
import androidx.appcompat.app.AppCompatActivity
import androidx.core.content.ContextCompat
import androidx.core.view.ViewCompat
import androidx.core.view.WindowInsetsCompat
import androidx.webkit.WebViewAssetLoader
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
    private lateinit var gatewayPool: NativeGatewayFailoverPool
    private var connectivityManager: ConnectivityManager? = null
    private var filePathCallback: ValueCallback<Array<Uri>>? = null
    private val uiProbe = Executors.newSingleThreadExecutor()
    @Volatile private var loadingRemoteUi = false
    @Volatile private var activeGatewayBaseUrl: String? = null
    @Volatile private var activeRoutePath: String = "/"
    @Volatile private var initialLoadDone = false

    private val networkCallback = object : ConnectivityManager.NetworkCallback() {
        override fun onAvailable(network: Network) {
            if (!initialLoadDone) return
            recoverGatewayConnection(forceRefresh = true)
        }
    }

    private val filePickerLauncher =
        registerForActivityResult(ActivityResultContracts.OpenMultipleDocuments()) { uris ->
            filePathCallback?.onReceiveValue(uris.toTypedArray())
            filePathCallback = null
        }

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        bridge = T3AndroidBridge(this)
        gatewayPool = NativeGatewayFailoverPool(this, bridge)
        MeshEdgeForegroundService.start(this)
        if (Build.VERSION.SDK_INT >= 33 && ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED) {
            notificationPermission.launch(Manifest.permission.POST_NOTIFICATIONS)
        }

        val assetLoader = WebViewAssetLoader.Builder()
            .addPathHandler("/", WebViewAssetLoader.AssetsPathHandler(this))
            .build()

        webView = WebView(this).apply {
            setBackgroundColor(0xFF09090B.toInt())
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
                    val scheme = request.url.scheme?.lowercase()
                    if (scheme == "t3-thread" || scheme == "t3code" || scheme == "t3code-dev" || scheme == "t3code-preview") {
                        return handleDeepLinkUrl(url, navigateImmediately = true)
                    }
                    val host = request.url.host?.lowercase() ?: return false
                    val allowedHosts = collectAllowedHosts()
                    if (host == "appassets.androidplatform.net" || host == "127.0.0.1" || host == "localhost" || host in allowedHosts) {
                        val resolved = ClusterThreadRouteResolver.resolveDeepLink(url, bridge.readThreadAliasIndex(), allowedHosts)
                        if (resolved != null && !resolved.ambiguous && resolved.path.isNotEmpty()) {
                            activeRoutePath = resolved.path
                            val currentBase = if (loadingRemoteUi) activeGatewayBaseUrl ?: OFFLINE_UI_URL else OFFLINE_UI_URL
                            val canonicalUrl = ClusterThreadRouteResolver.buildGatewayUrl(currentBase, resolved.path)
                            if (resolved.threadRef != null && canonicalUrl != url) {
                                view.post { view.loadUrl(canonicalUrl) }
                                return true
                            }
                        }
                        return false
                    }
                    if (host == "app.t3.codes" && request.url.path?.startsWith("/threads/") == true) {
                        return handleDeepLinkUrl(url, navigateImmediately = true)
                    }
                    return bridge.openExternal(url)
                }

                override fun onPageFinished(view: WebView, url: String?) {
                    super.onPageFinished(view, url)
                    val preserved = ClusterThreadRouteResolver.extractPreservedRoute(
                        url,
                        bridge.readThreadAliasIndex(),
                        collectAllowedHosts(),
                    )
                    if (preserved != "/" || activeRoutePath == "/") {
                        activeRoutePath = preserved
                    }
                    activeGatewayBaseUrl?.takeIf { loadingRemoteUi }?.let { gatewayPool.reportSuccess(it) }
                }

                override fun onReceivedError(view: WebView, request: WebResourceRequest, error: android.webkit.WebResourceError) {
                    if (request.isForMainFrame && loadingRemoteUi) {
                        val failedGateway = activeGatewayBaseUrl
                        val preservedRoute = ClusterThreadRouteResolver.extractPreservedRoute(
                            webView.url ?: request.url.toString(),
                            bridge.readThreadAliasIndex(),
                            collectAllowedHosts(),
                        ).let { if (it == "/" && activeRoutePath != "/") activeRoutePath else it }
                        activeRoutePath = preservedRoute
                        uiProbe.execute {
                            val backup = failedGateway?.let { gatewayPool.reportFailure(it) }
                                ?: gatewayPool.selectHealthyGateway()
                            runOnUiThread {
                                if (isFinishing || isDestroyed) return@runOnUiThread
                                if (backup != null) {
                                    activeGatewayBaseUrl = backup
                                    loadingRemoteUi = true
                                    webView.loadUrl(ClusterThreadRouteResolver.buildGatewayUrl(backup, preservedRoute))
                                } else {
                                    activeGatewayBaseUrl = null
                                    loadingRemoteUi = false
                                    webView.loadUrl(ClusterThreadRouteResolver.buildGatewayUrl(OFFLINE_UI_URL, preservedRoute))
                                }
                            }
                        }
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

        val frame = FrameLayout(this).apply {
            setBackgroundColor(0xFF09090B.toInt())
            addView(webView)
        }
        ViewCompat.setOnApplyWindowInsetsListener(frame) { view, insets ->
            val safe = insets.getInsets(WindowInsetsCompat.Type.systemBars() or WindowInsetsCompat.Type.displayCutout() or WindowInsetsCompat.Type.ime())
            view.setPadding(safe.left, safe.top, safe.right, safe.bottom)
            WindowInsetsCompat.CONSUMED
        }
        setContentView(frame)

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

        connectivityManager = getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
        runCatching { connectivityManager?.registerDefaultNetworkCallback(networkCallback) }

        handleDeepLinkUrl(intent?.dataString, navigateImmediately = false)
        loadBestAvailableUi(activeRoutePath)
        AndroidCommandApproval.presentFromIntent(this, intent)
    }

    override fun onResume() {
        super.onResume()
        AndroidCommandApproval.attach(this)
        if (initialLoadDone) {
            recoverGatewayConnection(forceRefresh = false)
        }
    }

    override fun onPause() {
        AndroidCommandApproval.detach(this)
        super.onPause()
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        handleDeepLinkUrl(intent.dataString, navigateImmediately = true)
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

    private fun collectAllowedHosts(): Set<String> {
        val hosts = linkedSetOf<String>()
        hosts.addAll(gatewayPool.knownHosts())
        bridge.readBootstrapObject()
            ?.optString("gatewayUrl")
            ?.takeIf { it.isNotBlank() }
            ?.let { Uri.parse(it).host?.lowercase() }
            ?.let { hosts.add(it) }
        bridge.readNativeDeviceCredentials()
            ?.gatewayUrl
            ?.let { Uri.parse(it).host?.lowercase() }
            ?.let { hosts.add(it) }
        return hosts
    }

    private fun handleDeepLinkUrl(rawUrl: String?, navigateImmediately: Boolean): Boolean {
        if (rawUrl.isNullOrBlank()) return false
        val resolved = ClusterThreadRouteResolver.resolveDeepLink(
            rawUrl,
            bridge.readThreadAliasIndex(),
            collectAllowedHosts(),
        ) ?: return false
        if (resolved.ambiguous || resolved.path.isEmpty()) return true
        activeRoutePath = resolved.path
        if (navigateImmediately) {
            val base = if (loadingRemoteUi && !activeGatewayBaseUrl.isNullOrBlank()) {
                activeGatewayBaseUrl!!
            } else {
                OFFLINE_UI_URL
            }
            val targetUrl = ClusterThreadRouteResolver.buildGatewayUrl(base, resolved.path)
            webView.post { webView.loadUrl(targetUrl) }
        }
        return true
    }

    private fun loadBestAvailableUi(routePath: String) {
        val bootstrap = bridge.readBootstrapObject()
        val remoteFirst = bootstrap?.optBoolean("preferRemoteWebUi", false) == true
        if (!remoteFirst) {
            activeGatewayBaseUrl = null
            loadingRemoteUi = false
            initialLoadDone = true
            webView.loadUrl(ClusterThreadRouteResolver.buildGatewayUrl(OFFLINE_UI_URL, routePath))
            return
        }
        uiProbe.execute {
            val selected = gatewayPool.selectHealthyGateway()
            runOnUiThread {
                if (isFinishing || isDestroyed) return@runOnUiThread
                initialLoadDone = true
                if (selected != null) {
                    activeGatewayBaseUrl = selected
                    loadingRemoteUi = true
                    webView.loadUrl(ClusterThreadRouteResolver.buildGatewayUrl(selected, routePath))
                } else {
                    activeGatewayBaseUrl = null
                    loadingRemoteUi = false
                    webView.loadUrl(ClusterThreadRouteResolver.buildGatewayUrl(OFFLINE_UI_URL, routePath))
                }
            }
        }
    }

    private fun recoverGatewayConnection(forceRefresh: Boolean) {
        val bootstrap = bridge.readBootstrapObject()
        val remoteFirst = bootstrap?.optBoolean("preferRemoteWebUi", false) == true
        if (!remoteFirst) return
        val currentUrl = runCatching { webView.url }.getOrNull()
        val preservedRoute = ClusterThreadRouteResolver.extractPreservedRoute(
            currentUrl,
            bridge.readThreadAliasIndex(),
            collectAllowedHosts(),
        ).let { if (it == "/" && activeRoutePath != "/") activeRoutePath else it }
        uiProbe.execute {
            val recovered = if (forceRefresh) {
                gatewayPool.onNetworkRecovered()
            } else {
                gatewayPool.selectHealthyGateway()
            }
            runOnUiThread {
                if (isFinishing || isDestroyed) return@runOnUiThread
                if (recovered != null && (!loadingRemoteUi || activeGatewayBaseUrl != recovered)) {
                    activeGatewayBaseUrl = recovered
                    loadingRemoteUi = true
                    activeRoutePath = preservedRoute
                    webView.loadUrl(ClusterThreadRouteResolver.buildGatewayUrl(recovered, preservedRoute))
                }
            }
        }
    }

    override fun onDestroy() {
        AndroidCommandApproval.detach(this)
        runCatching { connectivityManager?.unregisterNetworkCallback(networkCallback) }
        filePathCallback?.onReceiveValue(null)
        filePathCallback = null
        uiProbe.shutdownNow()
        webView.destroy()
        super.onDestroy()
    }

    companion object { private const val OFFLINE_UI_URL = "https://appassets.androidplatform.net/" }
}