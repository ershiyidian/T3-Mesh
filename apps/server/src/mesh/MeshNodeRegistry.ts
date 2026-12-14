import type {
  EnvironmentId,
  HostResourcesSnapshot,
  MeshNodeDescriptor,
  MeshProviderRoute,
  MeshDeviceDescriptor,
  PeerLinkSummary,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { ClusterRoster } from "./ClusterRoster.ts";
import { listDevices } from "./MeshDevicePlane.ts";
import {
  loadPersistedKnownNodes,
  readKnownNodeTrustGuard,
  type PersistedKnownNodeEntry,
} from "./MeshKnownNodeStore.ts";
import type { ServerProvider } from "@t3tools/contracts";

export interface LocalMeshNode {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly capabilities: ReadonlyArray<string>;
  readonly resources?: HostResourcesSnapshot;
  readonly lastSeenAt: number;
  readonly leaseExpiresAt: number;
}

export interface MeshServerPeer {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly lastSeenAt: number;
  readonly leaseExpiresAt: number;
  readonly capabilities: ReadonlyArray<string>;
  readonly resources?: HostResourcesSnapshot;
}

export function buildMeshNodeRegistry(input: {
  readonly local: LocalMeshNode;
  readonly roster?: ClusterRoster;
  readonly peers?: ReadonlyArray<PeerLinkSummary>;
  readonly discoveredServers?: ReadonlyArray<MeshServerPeer>;
  readonly devices?: ReadonlyArray<MeshDeviceDescriptor>;
  readonly providerRoutes?: ReadonlyArray<MeshProviderRoute>;
  readonly remoteResources?: ReadonlyMap<EnvironmentId, HostResourcesSnapshot>;
  readonly persistedKnownNodes?: ReadonlyArray<PersistedKnownNodeEntry>;
  readonly stateDir?: string;
  readonly revokedEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
  readonly nowMs: number;
}): MeshNodeDescriptor[] {
  const now = input.nowMs;
  const revoked = new Set<EnvironmentId>(input.revokedEnvironmentIds ?? []);
  if (input.roster?.currentCrl) {
    for (const id of input.roster.currentCrl.payload.revokedEnvironmentIds) {
      revoked.add(id);
    }
  }
  if (input.stateDir !== undefined) {
    const guard = readKnownNodeTrustGuard(input.stateDir, input.roster?.currentCrl ?? null);
    for (const id of guard.revokedEnvironmentIds) {
      revoked.add(id);
    }
  }
  const persistedNodes =
    input.persistedKnownNodes ??
    (input.stateDir !== undefined
      ? loadPersistedKnownNodes(input.stateDir, { extraCrl: input.roster?.currentCrl ?? null })
      : []);
  const nodes: MeshNodeDescriptor[] = [
    {
      nodeId: `server:${input.local.environmentId}`,
      environmentId: input.local.environmentId,
      kind: "server",
      label: input.local.label,
      presence: input.local.leaseExpiresAt > now ? "online" : "offline",
      capabilities: input.local.capabilities.map((id) => ({ id, state: "available" })),
      grantedScopes: [],
      ...(input.local.resources === undefined ? {} : { resources: input.local.resources }),
      lastSeenAt: input.local.lastSeenAt,
      leaseExpiresAt: input.local.leaseExpiresAt,
    },
  ];

  for (const entry of persistedNodes) {
    if (entry.environmentId === input.local.environmentId || revoked.has(entry.environmentId)) {
      continue;
    }
    nodes.push({
      nodeId: `server:${entry.environmentId}`,
      environmentId: entry.environmentId,
      kind: "server",
      label: entry.label,
      presence: "offline",
      capabilities: [],
      grantedScopes: [],
      lastSeenAt: entry.lastVerifiedAt ?? entry.updatedAt,
      leaseExpiresAt: 0,
    });
  }

  for (const entry of input.roster?.listNodes() ?? []) {
    const { beacon } = entry;
    if (beacon.environmentId === input.local.environmentId || revoked.has(beacon.environmentId))
      continue;
    const resource = input.remoteResources?.get(beacon.environmentId);
    nodes.push({
      nodeId: `server:${beacon.environmentId}`,
      environmentId: beacon.environmentId,
      kind: "server",
      label: entry.localAlias ?? beacon.displayName,
      presence: now - beacon.seenAt <= 30_000 ? "online" : "offline",
      capabilities: [
        {
          id: "provider.codex",
          state: beacon.capabilities.hasNativeCodex ? "available" : "unavailable",
        },
        { id: "mesh.relay", state: beacon.capabilities.canRelay ? "available" : "unavailable" },
        { id: `network.${beacon.capabilities.easytierMode}`, state: "available" },
      ],
      grantedScopes: [],
      ...(resource === undefined ? {} : { resources: resource }),
      lastSeenAt: beacon.seenAt,
      leaseExpiresAt: beacon.seenAt + 30_000,
    });
  }

  for (const peer of input.peers ?? []) {
    if (peer.environmentId === input.local.environmentId || revoked.has(peer.environmentId))
      continue;
    const resource = peer.resources ?? input.remoteResources?.get(peer.environmentId);
    nodes.push({
      nodeId: `server:${peer.environmentId}`,
      environmentId: peer.environmentId,
      kind: "server",
      label: peer.label,
      presence: peer.status === "reachable" ? "online" : "offline",
      capabilities: [
        { id: "peer.mesh", state: peer.status === "reachable" ? "available" : "unavailable" },
      ],
      grantedScopes: [],
      ...(resource === undefined ? {} : { resources: resource }),
      lastSeenAt: peer.lastReachedAt === null ? 0 : DateTime.toEpochMillis(peer.lastReachedAt),
      leaseExpiresAt: DateTime.toEpochMillis(peer.expiresAt),
    });
  }

  for (const server of input.discoveredServers ?? []) {
    if (server.environmentId === input.local.environmentId || revoked.has(server.environmentId))
      continue;
    nodes.push({
      nodeId: `server:${server.environmentId}`,
      environmentId: server.environmentId,
      kind: "server",
      label: server.label,
      presence: server.leaseExpiresAt > now ? "online" : "offline",
      capabilities: server.capabilities.map((id) => ({ id, state: "available" })),
      grantedScopes: [],
      ...(server.resources === undefined ? {} : { resources: server.resources }),
      lastSeenAt: server.lastSeenAt,
      leaseExpiresAt: server.leaseExpiresAt,
    });
  }

  for (const device of input.devices ?? listDevices()) {
    if (device.revoked) continue;
    nodes.push({
      nodeId: `device:${device.deviceId}`,
      deviceId: device.deviceId,
      kind: "mobile-edge",
      label: device.label,
      presence: device.presence,
      capabilities: device.capabilities.map((id) => ({ id, state: "available" })),
      grantedScopes: device.grantedScopes,
      platform: device.platform,
      ...(device.model === undefined ? {} : { model: device.model }),
      ...(device.osVersion === undefined ? {} : { osVersion: device.osVersion }),
      ...(device.appVersion === undefined ? {} : { appVersion: device.appVersion }),
      ...(device.pushChannel === undefined ? {} : { pushChannel: device.pushChannel }),
      lastSeenAt: device.lastSeenAt,
      leaseExpiresAt: device.leaseExpiresAt,
    });
  }

  const authoritativeProviderCapabilitiesByNodeId = new Map<
    string,
    Map<string, "available" | "unavailable">
  >();
  for (const route of input.providerRoutes ?? []) {
    const ready = route.installed && route.authenticated === "yes" && route.status === "ready";
    const byCap =
      authoritativeProviderCapabilitiesByNodeId.get(route.executionNodeId) ??
      new Map<string, "available" | "unavailable">();
    for (const capId of [
      `provider.${route.provider}`,
      `providerInstance.${route.providerInstanceId}`,
    ]) {
      const prev = byCap.get(capId);
      byCap.set(capId, prev === "available" || ready ? "available" : "unavailable");
    }
    authoritativeProviderCapabilitiesByNodeId.set(route.executionNodeId, byCap);
  }

  const merged = new Map<string, MeshNodeDescriptor>();
  for (const node of nodes) {
    const existing = merged.get(node.nodeId);
    if (existing === undefined) {
      merged.set(node.nodeId, node);
      continue;
    }
    const capabilities = new Map(
      existing.capabilities.map((capability) => [capability.id, capability]),
    );
    for (const capability of node.capabilities) {
      const previous = capabilities.get(capability.id);
      capabilities.set(
        capability.id,
        previous?.state === "available" || capability.state === "available"
          ? { id: capability.id, state: "available" }
          : capability,
      );
    }
    merged.set(node.nodeId, {
      ...existing,
      ...node,
      presence:
        existing.presence === "online" || node.presence === "online" ? "online" : node.presence,
      capabilities: [...capabilities.values()].sort((left, right) =>
        left.id.localeCompare(right.id),
      ),
      lastSeenAt: Math.max(existing.lastSeenAt, node.lastSeenAt),
      leaseExpiresAt: Math.max(existing.leaseExpiresAt, node.leaseExpiresAt),
      ...(node.resources === undefined && existing.resources !== undefined
        ? { resources: existing.resources }
        : {}),
    });
  }
  // Authoritative live providerRoutes take precedence over coarse discovery hints (e.g. roster
  // beacons) so disabled or unauthenticated providers are never reported as available.
  for (const [nodeId, authoritativeCaps] of authoritativeProviderCapabilitiesByNodeId) {
    const node = merged.get(nodeId);
    if (node === undefined) continue;
    const capabilities = new Map(
      node.capabilities.map((capability) => [capability.id, capability]),
    );
    for (const [id, state] of authoritativeCaps) {
      capabilities.set(id, { id, state });
    }
    merged.set(nodeId, {
      ...node,
      capabilities: [...capabilities.values()].sort((left, right) =>
        left.id.localeCompare(right.id),
      ),
    });
  }
  return [...merged.values()].sort((a, b) => a.nodeId.localeCompare(b.nodeId));
}

export function buildProviderRoutes(input: {
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly executionNodeId: string;
  readonly observedAt: number;
}): MeshProviderRoute[] {
  const observedAt = input.observedAt;
  return input.providers.map((provider) => ({
    executionNodeId: input.executionNodeId as MeshProviderRoute["executionNodeId"],
    providerInstanceId: provider.instanceId,
    provider: provider.driver,
    installed: provider.installed,
    authenticated:
      provider.auth.status === "authenticated"
        ? "yes"
        : provider.auth.status === "unauthenticated"
          ? "no"
          : "unknown",
    status: provider.enabled ? provider.status : "disabled",
    models: provider.models ?? [],
    reachableProjects: [],
    observedAt,
  }));
}
