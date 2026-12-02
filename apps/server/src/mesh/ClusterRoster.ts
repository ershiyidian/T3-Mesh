// @effect-diagnostics globalDate:off
import type {
  ClusterRevocationList,
  EnvironmentId,
  GossipNodeBeacon,
  LamportClock,
} from "@t3tools/contracts";
import { verifyRevocationList } from "./ClusterTrust.ts";

export interface EndpointHealth {
  readonly url: string;
  readonly rttMs: number | null;
  readonly consecutiveFailures: number;
  readonly lastCheckedAt: number;
  readonly circuitOpenUntil: number;
}

export interface RosterNodeEntry {
  readonly beacon: GossipNodeBeacon;
  readonly localAlias: string | null;
  readonly endpointHealth: ReadonlyMap<string, EndpointHealth>;
  readonly catalogDirty: boolean;
}

export function compareLamportClock(a: LamportClock, b: LamportClock): number {
  if (a.rev !== b.rev) return a.rev - b.rev;
  return a.nodeId.localeCompare(b.nodeId);
}

export class ClusterRoster {
  private readonly nodes = new Map<EnvironmentId, RosterNodeEntry>();
  private crl: ClusterRevocationList | null = null;
  private readonly clusterId: string;
  private readonly caPublicKeyPem: string;

  constructor(
    clusterId: string,
    caPublicKeyPem: string,
  ) {
    this.clusterId = clusterId;
    this.caPublicKeyPem = caPublicKeyPem;
  }

  get currentEpoch(): number {
    return this.crl?.payload.clusterEpoch ?? 1;
  }

  get currentCrl(): ClusterRevocationList | null {
    return this.crl;
  }

  applyRevocationList(candidate: ClusterRevocationList): boolean {
    if (!verifyRevocationList(this.caPublicKeyPem, this.clusterId, candidate)) {
      return false;
    }
    if (this.crl && candidate.payload.clusterEpoch <= this.crl.payload.clusterEpoch) {
      return false;
    }
    this.crl = candidate;
    for (const revokedId of candidate.payload.revokedEnvironmentIds) {
      this.nodes.delete(revokedId);
    }
    return true;
  }

  mergeBeacon(incoming: GossipNodeBeacon): { readonly accepted: boolean; readonly reason?: string; readonly catalogChanged: boolean } {
    if (incoming.clusterId !== this.clusterId) {
      return { accepted: false, reason: "cluster_mismatch", catalogChanged: false };
    }
    if (incoming.clusterEpoch < this.currentEpoch) {
      return { accepted: false, reason: "stale_epoch", catalogChanged: false };
    }
    if (this.crl?.payload.revokedEnvironmentIds.includes(incoming.environmentId)) {
      return { accepted: false, reason: "revoked", catalogChanged: false };
    }

    const existing = this.nodes.get(incoming.environmentId);
    if (!existing) {
      this.nodes.set(incoming.environmentId, {
        beacon: incoming,
        localAlias: null,
        endpointHealth: new Map(),
        catalogDirty: true,
      });
      return { accepted: true, catalogChanged: true };
    }

    const nameWins = compareLamportClock(incoming.nameClock, existing.beacon.nameClock) >= 0;
    const mergedDisplayName = nameWins ? incoming.displayName : existing.beacon.displayName;
    const mergedNameClock = nameWins ? incoming.nameClock : existing.beacon.nameClock;
    const catalogChanged = incoming.catalogDigest !== existing.beacon.catalogDigest;

    const nextLocalAlias =
      existing.localAlias !== null &&
      nameWins &&
      incoming.displayName === existing.localAlias
        ? null
        : existing.localAlias;

    this.nodes.set(incoming.environmentId, {
      beacon: {
        ...incoming,
        displayName: mergedDisplayName,
        nameClock: mergedNameClock,
      },
      localAlias: nextLocalAlias,
      endpointHealth: existing.endpointHealth,
      catalogDirty: existing.catalogDirty || catalogChanged,
    });
    return { accepted: true, catalogChanged };
  }

  setLocalAlias(environmentId: EnvironmentId, alias: string | null): boolean {
    const existing = this.nodes.get(environmentId);
    if (!existing) return false;
    this.nodes.set(environmentId, { ...existing, localAlias: alias });
    return true;
  }

  effectiveDisplayName(environmentId: EnvironmentId): string | null {
    const entry = this.nodes.get(environmentId);
    if (!entry) return null;
    return entry.localAlias ?? entry.beacon.displayName;
  }

  recordEndpointSuccess(environmentId: EnvironmentId, url: string, rttMs: number, nowMs = Date.now()): void {
    const entry = this.nodes.get(environmentId);
    if (!entry) return;
    const next = new Map(entry.endpointHealth);
    next.set(url, {
      url,
      rttMs,
      consecutiveFailures: 0,
      lastCheckedAt: nowMs,
      circuitOpenUntil: 0,
    });
    this.nodes.set(environmentId, { ...entry, endpointHealth: next });
  }

  recordEndpointFailure(environmentId: EnvironmentId, url: string, nowMs = Date.now()): void {
    const entry = this.nodes.get(environmentId);
    if (!entry) return;
    const prev = entry.endpointHealth.get(url);
    const failures = (prev?.consecutiveFailures ?? 0) + 1;
    const circuitOpenUntil = failures >= 2 ? nowMs + 30_000 : 0;
    const next = new Map(entry.endpointHealth);
    next.set(url, {
      url,
      rttMs: prev?.rttMs ?? null,
      consecutiveFailures: failures,
      lastCheckedAt: nowMs,
      circuitOpenUntil,
    });
    this.nodes.set(environmentId, { ...entry, endpointHealth: next });
  }

  selectBestEndpoint(environmentId: EnvironmentId, nowMs = Date.now()): string | null {
    const entry = this.nodes.get(environmentId);
    if (!entry) return null;
    const candidates = entry.beacon.endpoints
      .map((url) => ({ url, health: entry.endpointHealth.get(url) }))
      .filter(({ health }) => !health || health.circuitOpenUntil <= nowMs);
    if (candidates.length === 0) return null;
    candidates.sort((a, b) => {
      const rttA = a.health?.rttMs ?? Number.POSITIVE_INFINITY;
      const rttB = b.health?.rttMs ?? Number.POSITIVE_INFINITY;
      return rttA - rttB;
    });
    return candidates[0]!.url;
  }

  selectRelayCandidate(excludeIds: ReadonlySet<EnvironmentId>, nowMs = Date.now()): RosterNodeEntry | null {
    for (const [id, entry] of this.nodes) {
      if (excludeIds.has(id)) continue;
      if (!entry.beacon.capabilities.canRelay) continue;
      if (this.selectBestEndpoint(id, nowMs) !== null) return entry;
    }
    return null;
  }

  listNodes(): ReadonlyArray<RosterNodeEntry> {
    return [...this.nodes.values()];
  }

  getNode(environmentId: EnvironmentId): RosterNodeEntry | undefined {
    return this.nodes.get(environmentId);
  }
}
