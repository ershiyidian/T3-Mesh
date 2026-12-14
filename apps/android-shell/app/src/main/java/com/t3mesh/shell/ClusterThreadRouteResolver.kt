package com.t3mesh.shell

import org.json.JSONArray
import org.json.JSONObject
import java.net.URI
import java.net.URLDecoder
import java.net.URLEncoder
import java.nio.charset.StandardCharsets

data class ScopedThreadRef(
    val environmentId: String,
    val threadId: String,
)

data class ClusterThreadAlias(
    val clusterId: String,
    val logicalThreadId: String,
    val legacyRefs: List<ScopedThreadRef>,
)

sealed class UnscopedThreadResolution {
    data class Resolved(val ref: ScopedThreadRef) : UnscopedThreadResolution()
    data object Ambiguous : UnscopedThreadResolution()
    data object NotFound : UnscopedThreadResolution()
}

data class ResolvedThreadRoute(
    val path: String,
    val threadRef: ScopedThreadRef?,
    val ambiguous: Boolean,
)

class ClusterThreadAliasIndex(
    val clusterId: String,
    aliases: List<ClusterThreadAlias>,
) {
    private val canonicalByLogicalId = linkedMapOf<String, ScopedThreadRef>()
    private val byLegacyKey = linkedMapOf<String, ScopedThreadRef>()
    private val conflictedLegacyKeys = hashSetOf<String>()
    private val allKnownRefs = linkedMapOf<String, ScopedThreadRef>()

    init {
        for (alias in aliases) {
            if (alias.clusterId != clusterId) continue
            val logicalId = alias.logicalThreadId.trim()
            if (logicalId.isEmpty()) continue
            val canonical = canonicalByLogicalId.getOrPut(logicalId) {
                ScopedThreadRef(clusterId, logicalId)
            }
            allKnownRefs[key(canonical)] = canonical
            for (legacy in alias.legacyRefs) {
                val env = legacy.environmentId.trim()
                val tid = legacy.threadId.trim()
                if (env.isEmpty() || tid.isEmpty()) continue
                val normalized = ScopedThreadRef(env, tid)
                val legacyKey = key(normalized)
                if (conflictedLegacyKeys.contains(legacyKey)) continue
                val existing = byLegacyKey[legacyKey]
                if (existing != null && existing.threadId != canonical.threadId) {
                    byLegacyKey.remove(legacyKey)
                    conflictedLegacyKeys.add(legacyKey)
                    continue
                }
                byLegacyKey[legacyKey] = canonical
                allKnownRefs[legacyKey] = normalized
            }
        }
    }

    fun isConflictedLegacyRef(ref: ScopedThreadRef): Boolean {
        return conflictedLegacyKeys.contains(key(ref))
    }

    fun resolveScoped(ref: ScopedThreadRef): ScopedThreadRef? {
        if (ref.environmentId == clusterId && canonicalByLogicalId.containsKey(ref.threadId)) {
            return canonicalByLogicalId[ref.threadId]
        }
        val legacyKey = key(ref)
        if (conflictedLegacyKeys.contains(legacyKey)) return null
        return byLegacyKey[legacyKey]
    }

    fun resolveUnscoped(threadId: String): UnscopedThreadResolution {
        val candidates = buildList {
            add(threadId)
            val decoded = percentDecodeOrNull(threadId)
            if (decoded != null && decoded != threadId) add(decoded)
        }
        for (candidateId in candidates) {
            var matched: ScopedThreadRef? = null
            var matchedKey: String? = null
            for (ref in allKnownRefs.values) {
                if (ref.threadId != candidateId) continue
                if (isConflictedLegacyRef(ref)) return UnscopedThreadResolution.Ambiguous
                val resolved = resolveScoped(ref) ?: ref
                val resolvedKey = key(resolved)
                if (matchedKey != null && matchedKey != resolvedKey) {
                    return UnscopedThreadResolution.Ambiguous
                }
                matched = resolved
                matchedKey = resolvedKey
            }
            if (matched != null) return UnscopedThreadResolution.Resolved(matched)
        }
        return UnscopedThreadResolution.NotFound
    }

    fun knownRefs(): List<ScopedThreadRef> = allKnownRefs.values.toList()

    companion object {
        private fun key(ref: ScopedThreadRef): String = "${ref.environmentId}\u0000${ref.threadId}"

        private fun percentDecodeOrNull(raw: String): String? = runCatching {
            val decoded = URLDecoder.decode(raw.replace("+", "%2B"), StandardCharsets.UTF_8.name())
            decoded.takeIf { it.isNotBlank() }
        }.getOrNull()

        fun fromJson(raw: String?): ClusterThreadAliasIndex? {
            if (raw.isNullOrBlank()) return null
            val trimmed = raw.trim()
            val explicitClusterId: String?
            val array: JSONArray
            if (trimmed.startsWith("{")) {
                val obj = runCatching { JSONObject(trimmed) }.getOrNull() ?: return null
                explicitClusterId = obj.optString("clusterId").trim().takeIf { it.isNotEmpty() }
                array = obj.optJSONArray("threadAliases") ?: return null
            } else if (trimmed.startsWith("[")) {
                explicitClusterId = null
                array = runCatching { JSONArray(trimmed) }.getOrNull() ?: return null
            } else {
                return null
            }
            val parsed = mutableListOf<ClusterThreadAlias>()
            val discoveredClusters = linkedSetOf<String>()
            for (i in 0 until array.length()) {
                val item = array.optJSONObject(i) ?: continue
                val cid = item.optString("clusterId").trim()
                val logicalId = item.optString("logicalThreadId").trim()
                if (cid.isEmpty() || logicalId.isEmpty()) continue
                discoveredClusters.add(cid)
                val legacyJson = item.optJSONArray("legacyRefs") ?: JSONArray()
                val legacyRefs = mutableListOf<ScopedThreadRef>()
                val originEnvId = item.optString("originEnvironmentId").trim()
                val flatThreadId = item.optString("threadId").trim()
                if (originEnvId.isNotEmpty() && flatThreadId.isNotEmpty()) {
                    legacyRefs.add(ScopedThreadRef(originEnvId, flatThreadId))
                }
                for (j in 0 until legacyJson.length()) {
                    val refObj = legacyJson.optJSONObject(j) ?: continue
                    val envId = refObj.optString("environmentId").trim()
                    val tid = refObj.optString("threadId").trim()
                    if (envId.isNotEmpty() && tid.isNotEmpty()) {
                        legacyRefs.add(ScopedThreadRef(envId, tid))
                    }
                }
                parsed.add(ClusterThreadAlias(cid, logicalId, legacyRefs))
            }
            val effectiveClusterId = explicitClusterId ?: when (discoveredClusters.size) {
                1 -> discoveredClusters.first()
                else -> return null
            }
            if (parsed.none { it.clusterId == effectiveClusterId }) return null
            return ClusterThreadAliasIndex(effectiveClusterId, parsed)
        }
    }
}

object ClusterThreadRouteResolver {
    private val APP_SCHEMES = setOf("t3code", "t3code-dev", "t3code-preview")
    private val DEFAULT_ALLOWED_HOSTS = setOf("app.t3.codes", "appassets.androidplatform.net")
    private val RESERVED_TOP_LEVEL_SEGMENTS = setOf(
        "approve-agent",
        "connect",
        "connect-agent",
        "draft",
        "guest",
        "issues",
        "new",
        "pair",
        "projects",
        "pull-requests",
        "settings",
        "threads",
        "usage",
        "welcome",
    )

    fun resolveDeepLink(
        rawUrl: String?,
        aliasIndex: ClusterThreadAliasIndex?,
        allowedHosts: Set<String> = emptySet(),
    ): ResolvedThreadRoute? {
        val trimmed = rawUrl?.trim().orEmpty()
        if (trimmed.isEmpty()) return null
        if (trimmed.startsWith("t3-thread://v1/")) {
            val threadId = trimmed.removePrefix("t3-thread://v1/").trim()
            if (threadId.isEmpty()) return null
            return resolveUnscopedRoute(threadId, "", aliasIndex)
        }
        if (trimmed.startsWith("t3-thread://v2/")) {
            val rest = trimmed.removePrefix("t3-thread://v2/")
            val slash = rest.indexOf('/')
            if (slash <= 0 || slash >= rest.length - 1) return null
            val envId = rest.substring(0, slash).trim()
            val threadId = rest.substring(slash + 1).trim()
            if (envId.isEmpty() || threadId.isEmpty()) return null
            return resolveScopedRoute(envId, threadId, "", aliasIndex)
        }

        val uri = runCatching { URI(trimmed) }.getOrNull() ?: return null
        val scheme = uri.scheme?.lowercase()
        val host = uri.host?.lowercase()
        val rawPath: String
        if (scheme != null && scheme in APP_SCHEMES) {
            val hostPart = uri.rawAuthority?.takeIf { it.isNotBlank() }?.let { "/$it" }.orEmpty()
            val pathPart = uri.rawPath.orEmpty()
            rawPath = (hostPart + pathPart).ifEmpty { "/" }
        } else if (scheme == "https" || scheme == "http") {
            val permitted = DEFAULT_ALLOWED_HOSTS + allowedHosts.map { it.lowercase() }
            if (host == null || host !in permitted) return null
            rawPath = uri.rawPath?.takeIf { it.isNotEmpty() } ?: "/"
        } else if (scheme == null && trimmed.startsWith("/")) {
            rawPath = uri.rawPath?.takeIf { it.isNotEmpty() } ?: "/"
        } else {
            return null
        }

        val suffixQueryHash = buildString {
            uri.rawQuery?.takeIf { it.isNotEmpty() }?.let { append("?").append(it) }
            uri.rawFragment?.takeIf { it.isNotEmpty() }?.let { append("#").append(it) }
        }

        val normalizedPath = rawPath.trimStart('/')
        if (normalizedPath == "threads" || normalizedPath.startsWith("threads/")) {
            val segments = normalizedPath.split('/')
            if (segments.size == 2 && segments[1].isNotBlank()) {
                val threadId = decodeSegment(segments[1])
                return resolveUnscopedRoute(threadId, suffixQueryHash, aliasIndex)
            }
            if (segments.size >= 3 && segments[1].isNotBlank() && segments[2].isNotBlank()) {
                val envId = decodeSegment(segments[1])
                val threadId = decodeSegment(segments[2])
                val tail = if (segments.size > 3) "/" + segments.drop(3).joinToString("/") else ""
                return resolveScopedRoute(envId, threadId, tail + suffixQueryHash, aliasIndex)
            }
            return ResolvedThreadRoute("", null, true)
        }

        if (normalizedPath.isEmpty()) {
            return ResolvedThreadRoute("/$suffixQueryHash", null, false)
        }
        val directSegments = normalizedPath.trimEnd('/').split('/')
        if (
            directSegments.size == 2 &&
            directSegments[0].isNotBlank() &&
            directSegments[1].isNotBlank()
        ) {
            val envId = decodeSegment(directSegments[0])
            if (envId !in RESERVED_TOP_LEVEL_SEGMENTS) {
                val threadId = decodeSegment(directSegments[1])
                return resolveScopedRoute(envId, threadId, suffixQueryHash, aliasIndex, pathPrefix = "")
            }
        }
        return ResolvedThreadRoute("/$normalizedPath$suffixQueryHash", null, false)
    }

    fun extractPreservedRoute(
        currentUrl: String?,
        aliasIndex: ClusterThreadAliasIndex?,
        allowedHosts: Set<String> = emptySet(),
    ): String {
        val resolved = resolveDeepLink(currentUrl, aliasIndex, allowedHosts) ?: return "/"
        if (resolved.ambiguous || resolved.path.isEmpty()) return "/"
        return resolved.path
    }

    fun buildGatewayUrl(gatewayBaseUrl: String, routePath: String?): String {
        val base = gatewayBaseUrl.trim().trimEnd('/')
        val normalized = routePath?.trim().orEmpty()
        if (normalized.isEmpty() || normalized == "/") return "$base/"
        return if (normalized.startsWith("/")) "$base$normalized" else "$base/$normalized"
    }

    private fun resolveScopedRoute(
        envId: String,
        threadId: String,
        tailAndQuery: String,
        aliasIndex: ClusterThreadAliasIndex?,
        pathPrefix: String = "/threads",
    ): ResolvedThreadRoute {
        val rawRef = ScopedThreadRef(envId, threadId)
        if (aliasIndex != null) {
            if (aliasIndex.isConflictedLegacyRef(rawRef)) {
                return ResolvedThreadRoute("", null, true)
            }
            val resolved = aliasIndex.resolveScoped(rawRef)
                ?: decodeSegmentOrNull(threadId)?.let { decoded ->
                    val decodedRef = ScopedThreadRef(envId, decoded)
                    if (aliasIndex.isConflictedLegacyRef(decodedRef)) return ResolvedThreadRoute("", null, true)
                    aliasIndex.resolveScoped(decodedRef)
                }
            if (resolved != null) {
                val path = "$pathPrefix/${encodeSegment(resolved.environmentId)}/${encodeSegment(resolved.threadId)}$tailAndQuery"
                return ResolvedThreadRoute(path, resolved, false)
            }
        }
        val path = "$pathPrefix/${encodeSegment(rawRef.environmentId)}/${encodeSegment(rawRef.threadId)}$tailAndQuery"
        return ResolvedThreadRoute(path, rawRef, false)
    }

    private fun resolveUnscopedRoute(
        threadId: String,
        queryAndHash: String,
        aliasIndex: ClusterThreadAliasIndex?,
    ): ResolvedThreadRoute {
        if (aliasIndex == null) {
            return ResolvedThreadRoute("", null, true)
        }
        return when (val outcome = aliasIndex.resolveUnscoped(threadId)) {
            is UnscopedThreadResolution.Resolved -> {
                val ref = outcome.ref
                val path = "/threads/${encodeSegment(ref.environmentId)}/${encodeSegment(ref.threadId)}$queryAndHash"
                ResolvedThreadRoute(path, ref, false)
            }
            UnscopedThreadResolution.Ambiguous,
            UnscopedThreadResolution.NotFound,
            -> ResolvedThreadRoute("", null, true)
        }
    }

    private fun decodeSegment(segment: String): String =
        decodeSegmentOrNull(segment) ?: segment

    private fun decodeSegmentOrNull(segment: String): String? = runCatching {
        URLDecoder.decode(segment.replace("+", "%2B"), StandardCharsets.UTF_8.name())
    }.getOrNull()

    private fun encodeSegment(value: String): String =
        URLEncoder.encode(value, StandardCharsets.UTF_8.name()).replace("+", "%20")
}
