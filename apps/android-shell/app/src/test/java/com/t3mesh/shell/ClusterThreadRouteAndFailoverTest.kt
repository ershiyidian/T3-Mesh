package com.t3mesh.shell

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class ClusterThreadRouteAndFailoverTest {
    private fun sampleAliasIndex(): ClusterThreadAliasIndex {
        return ClusterThreadAliasIndex(
            clusterId = "cluster-alpha",
            aliases = listOf(
                ClusterThreadAlias(
                    clusterId = "cluster-alpha",
                    logicalThreadId = "logical-1",
                    legacyRefs = listOf(
                        ScopedThreadRef("env-laptop", "thread-shared"),
                        ScopedThreadRef("env-s1", "thread-shared"),
                    ),
                ),
                ClusterThreadAlias(
                    clusterId = "cluster-alpha",
                    logicalThreadId = "logical-2",
                    legacyRefs = listOf(
                        ScopedThreadRef("env-s1", "thread-ambiguous"),
                    ),
                ),
                ClusterThreadAlias(
                    clusterId = "cluster-alpha",
                    logicalThreadId = "logical-3",
                    legacyRefs = listOf(
                        ScopedThreadRef("env-s2", "thread-ambiguous"),
                    ),
                ),
            ),
        )
    }

    @Test
    fun gatewaySwitchPreservesClusterLogicalThreadIdentity() {
        val index = sampleAliasIndex()
        val allowedHosts = setOf("gw-a.example.com", "gw-b.example.com")
        val preservedFromLegacy = ClusterThreadRouteResolver.extractPreservedRoute(
            "https://gw-a.example.com/threads/env-laptop/thread-shared?tab=diff#bottom",
            index,
            allowedHosts,
        )
        assertEquals("/threads/cluster-alpha/logical-1?tab=diff#bottom", preservedFromLegacy)
        assertEquals(
            "https://gw-b.example.com/threads/cluster-alpha/logical-1?tab=diff#bottom",
            ClusterThreadRouteResolver.buildGatewayUrl("https://gw-b.example.com/", preservedFromLegacy),
        )
    }

    @Test
    fun legacyDeepLinksResolveToCanonicalClusterTimeline() {
        val index = sampleAliasIndex()
        val v2 = ClusterThreadRouteResolver.resolveDeepLink("t3-thread://v2/env-laptop/thread-shared", index)
        assertNotNull(v2)
        assertFalse(v2!!.ambiguous)
        assertEquals("/threads/cluster-alpha/logical-1", v2.path)
        assertEquals(ScopedThreadRef("cluster-alpha", "logical-1"), v2.threadRef)

        val hosted = ClusterThreadRouteResolver.resolveDeepLink(
            "https://app.t3.codes/threads/env-s1/thread-shared/files",
            index,
        )
        assertNotNull(hosted)
        assertFalse(hosted!!.ambiguous)
        assertEquals("/threads/cluster-alpha/logical-1/files", hosted.path)

        val appScheme = ClusterThreadRouteResolver.resolveDeepLink(
            "t3code://threads/env-s1/thread-ambiguous",
            index,
        )
        assertNotNull(appScheme)
        assertFalse(appScheme!!.ambiguous)
        assertEquals("/threads/cluster-alpha/logical-2", appScheme.path)

        val v1Unique = ClusterThreadRouteResolver.resolveDeepLink("t3-thread://v1/thread-shared", index)
        assertNotNull(v1Unique)
        assertFalse(v1Unique!!.ambiguous)
        assertEquals("/threads/cluster-alpha/logical-1", v1Unique.path)
    }

    @Test
    fun ambiguousLinksNeverMisJump() {
        val index = sampleAliasIndex()
        val ambiguousV1 = ClusterThreadRouteResolver.resolveDeepLink("t3-thread://v1/thread-ambiguous", index)
        assertNotNull(ambiguousV1)
        assertTrue(ambiguousV1!!.ambiguous)
        assertEquals("", ambiguousV1.path)
        assertNull(ambiguousV1.threadRef)

        val unknownV1 = ClusterThreadRouteResolver.resolveDeepLink("t3code://threads/missing-id", index)
        assertNotNull(unknownV1)
        assertTrue(unknownV1!!.ambiguous)
        assertEquals("", unknownV1.path)

        val conflicting = ClusterThreadAliasIndex(
            clusterId = "cluster-alpha",
            aliases = listOf(
                ClusterThreadAlias("cluster-alpha", "logical-a", listOf(ScopedThreadRef("env-1", "dup"))),
                ClusterThreadAlias("cluster-alpha", "logical-b", listOf(ScopedThreadRef("env-1", "dup"))),
            ),
        )
        val conflicted = ClusterThreadRouteResolver.resolveDeepLink("t3-thread://v2/env-1/dup", conflicting)
        assertNotNull(conflicted)
        assertTrue(conflicted!!.ambiguous)
        assertEquals("", conflicted.path)
    }

    @Test
    fun standaloneSingleNodeLinksRemainUnchanged() {
        val solo = ClusterThreadRouteResolver.resolveDeepLink(
            "t3code://threads/solo-env/solo-thread?view=log",
            aliasIndex = null,
        )
        assertNotNull(solo)
        assertFalse(solo!!.ambiguous)
        assertEquals("/threads/solo-env/solo-thread?view=log", solo.path)
        assertEquals(ScopedThreadRef("solo-env", "solo-thread"), solo.threadRef)

        val scopedUnknownOrigin = ClusterThreadRouteResolver.resolveDeepLink(
            "t3-thread://v2/other-env/thread-shared",
            sampleAliasIndex(),
        )
        assertNotNull(scopedUnknownOrigin)
        assertFalse(scopedUnknownOrigin!!.ambiguous)
        assertEquals("/threads/other-env/thread-shared", scopedUnknownOrigin.path)
    }

    @Test
    fun gatewayFailoverAndNetworkRecoveryPreserveClusterIdentity() {
        val healthy = mutableSetOf("https://gw-a.example.com", "https://gw-b.example.com")
        val persisted = mutableListOf<String>()
        val engine = GatewayFailoverEngine(
            initialGateways = listOf(
                GatewayCandidate("gw-a", "Home", "https://gw-a.example.com", 1, true, "cluster-alpha"),
                GatewayCandidate("gw-b", "Backup", "https://gw-b.example.com", 2, true, "cluster-alpha"),
                GatewayCandidate("bad", "Insecure", "http://remote.example.com", 0, true, "cluster-alpha"),
            ),
            probeGateway = { url -> url in healthy },
            persistGateways = { persisted.add(it) },
        )

        assertEquals(setOf("gw-a.example.com", "gw-b.example.com"), engine.knownHosts())
        assertEquals("https://gw-a.example.com", engine.selectHealthyGateway())
        assertEquals("cluster-alpha", engine.activeClusterId())

        healthy.remove("https://gw-a.example.com")
        val switched = engine.reportFailure("https://gw-a.example.com")
        assertEquals("https://gw-b.example.com", switched)
        assertEquals("cluster-alpha", engine.activeClusterId())

        healthy.clear()
        assertNull(engine.reportFailure("https://gw-b.example.com"))

        healthy.add("https://gw-a.example.com")
        val recovered = engine.onNetworkRecovered()
        assertEquals("https://gw-a.example.com", recovered)
        assertEquals("cluster-alpha", engine.activeClusterId())
    }

    @Test
    fun directThreadRoutesResolveWithoutRedirectLoopAndParseSyncedJson() {
        val index = sampleAliasIndex()
        val allowedHosts = setOf("gw-a.example.com")
        val fromDirectLegacy = ClusterThreadRouteResolver.extractPreservedRoute(
            "https://gw-a.example.com/env-laptop/thread-shared?tab=diff#bottom",
            index,
            allowedHosts,
        )
        assertEquals("/cluster-alpha/logical-1?tab=diff#bottom", fromDirectLegacy)
        val alreadyCanonical = ClusterThreadRouteResolver.resolveDeepLink(
            "https://gw-a.example.com/cluster-alpha/logical-1?tab=diff#bottom",
            index,
            allowedHosts,
        )
        assertNotNull(alreadyCanonical)
        assertEquals("/cluster-alpha/logical-1?tab=diff#bottom", alreadyCanonical!!.path)
        assertEquals(ScopedThreadRef("cluster-alpha", "logical-1"), alreadyCanonical.threadRef)
    }
}
