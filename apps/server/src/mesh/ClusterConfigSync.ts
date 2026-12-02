// @effect-diagnostics globalDate:off
// @effect-diagnostics globalFetch:off
import type { EnvironmentId, LamportClock } from "@t3tools/contracts";
import { compareLamportClock } from "./ClusterRoster.ts";

export type SyncedConfigFieldKey =
  | "globalSystemPrompt"
  | "providerSystemPrompts"
  | "defaultReplicaCount"
  | "preferredReplicaNodes"
  | "modelPreferencesJson"
  | "peerDisplayNames"
  | "sealedCodexEnvelopes";

export interface VersionedFieldEntry<T = unknown> {
  readonly value: T;
  readonly clock: LamportClock;
  readonly updatedAt: number;
}

export interface ClusterFieldSyncState {
  readonly version: 2;
  readonly clusterId: string;
  readonly fields: Partial<Record<SyncedConfigFieldKey, VersionedFieldEntry>>;
}

export interface ClusterServiceConfigSnapshot {
  readonly version: 1;
  readonly clusterId: string;
  readonly clock: LamportClock;
  readonly globalSystemPrompt: string;
  readonly providerSystemPrompts?: Readonly<Record<string, string>>;
  readonly defaultReplicaCount: number;
  readonly preferredReplicaNodes: ReadonlyArray<EnvironmentId>;
  readonly modelPreferencesJson: string | null;
  /** JWE-sealed Codex API credentials keyed by recipient environmentId (reusing MeshCodexApi). */
  readonly sealedCodexEnvelopes: Readonly<Record<string, string>>;
}

export interface ReplicaSelectionCandidate {
  readonly environmentId: EnvironmentId;
  readonly online: boolean;
  readonly fullAccess: boolean;
  readonly priority: number;
}

/**
 * Selects K (default 2) healthy, full-access standby peers for automatic
 * session-only Codex replication (`manifest.json + session.jsonl`), excluding
 * the current host environment.
 */
export function selectDefaultSessionReplicas(input: {
  readonly selfEnvironmentId: EnvironmentId;
  readonly candidates: ReadonlyArray<ReplicaSelectionCandidate>;
  readonly preferredNodes?: ReadonlyArray<EnvironmentId>;
  readonly replicaCount?: number;
}): ReadonlyArray<EnvironmentId> {
  const count = Math.max(0, input.replicaCount ?? 2);
  if (count === 0) return [];
  const preferredSet = new Set(input.preferredNodes ?? []);
  const eligible = input.candidates.filter(
    (c) => c.environmentId !== input.selfEnvironmentId && c.online && c.fullAccess,
  );
  eligible.sort((a, b) => {
    const prefDiff = Number(preferredSet.has(b.environmentId)) - Number(preferredSet.has(a.environmentId));
    if (prefDiff !== 0) return prefDiff;
    if (b.priority !== a.priority) return b.priority - a.priority;
    return a.environmentId.localeCompare(b.environmentId);
  });
  return eligible.slice(0, count).map((c) => c.environmentId);
}

/**
 * Merges incoming cluster-wide node-agnostic service config using deterministic
 * Lamport clocks so global prompts, model preferences, and sealed Codex keys stay
 * identical across every node without trusting wall-clock timestamps.
 */
export function mergeClusterServiceConfig(
  current: ClusterServiceConfigSnapshot | null,
  incoming: ClusterServiceConfigSnapshot,
): { readonly next: ClusterServiceConfigSnapshot; readonly updated: boolean } {
  if (!current) {
    return { next: incoming, updated: true };
  }
  if (incoming.clusterId !== current.clusterId) {
    return { next: current, updated: false };
  }
  if (compareLamportClock(incoming.clock, current.clock) <= 0) {
    return { next: current, updated: false };
  }
  return { next: incoming, updated: true };
}

/**
 * Field-level Lamport-clock merge for multi-device config sync.
 * Each field evolves independently so editing `providerSystemPrompts` on one device
 * never overwrites `modelPreferencesJson` or `sealedCodexEnvelopes` edited on another.
 */
export function mergeClusterFieldSyncState(
  current: ClusterFieldSyncState | null,
  incoming: ClusterFieldSyncState,
): {
  readonly next: ClusterFieldSyncState;
  readonly changedFields: ReadonlyArray<SyncedConfigFieldKey>;
} {
  if (!current) {
    return {
      next: incoming,
      changedFields: Object.keys(incoming.fields) as Array<SyncedConfigFieldKey>,
    };
  }
  if (incoming.clusterId !== current.clusterId) {
    return { next: current, changedFields: [] };
  }
  const mergedFields: Partial<Record<SyncedConfigFieldKey, VersionedFieldEntry>> = {
    ...current.fields,
  };
  const changedFields: Array<SyncedConfigFieldKey> = [];
  for (const [rawKey, incomingEntry] of Object.entries(incoming.fields)) {
    if (!incomingEntry) continue;
    const key = rawKey as SyncedConfigFieldKey;
    const existingEntry = current.fields[key];
    if (!existingEntry || compareLamportClock(incomingEntry.clock, existingEntry.clock) > 0) {
      mergedFields[key] = incomingEntry;
      changedFields.push(key);
    }
  }
  return {
    next: {
      version: 2,
      clusterId: current.clusterId,
      fields: mergedFields,
    },
    changedFields,
  };
}

/** In-memory hub state for field-level cluster config sync with pending outbox tracking. */
let hubFieldSyncState: ClusterFieldSyncState | null = null;
let configReplicationHook: ((state: ClusterFieldSyncState) => void) | null = null;

export function setClusterConfigReplicationHook(
  hook: ((state: ClusterFieldSyncState) => void) | null,
): void {
  configReplicationHook = hook;
}

export function applyReplicatedClusterFieldSync(incoming: ClusterFieldSyncState): void {
  const { next } = mergeClusterFieldSyncState(hubFieldSyncState, incoming);
  hubFieldSyncState = next;
}

export function getHubClusterFieldSyncState(): ClusterFieldSyncState | null {
  return hubFieldSyncState;
}

export function applyIncomingClusterFieldSync(incoming: ClusterFieldSyncState): {
  readonly state: ClusterFieldSyncState;
  readonly changedFields: ReadonlyArray<SyncedConfigFieldKey>;
} {
  const { next, changedFields } = mergeClusterFieldSyncState(hubFieldSyncState, incoming);
  hubFieldSyncState = next;
  if (changedFields.length > 0 && configReplicationHook) {
    try {
      configReplicationHook(next);
    } catch {}
  }
  return { state: next, changedFields };
}

let localConfigSyncSeq = 0;

export function buildLocalClusterFieldSyncState(input: {
  readonly clusterId: string;
  readonly environmentId: EnvironmentId;
  readonly globalSystemPrompt?: string;
  readonly providerSystemPrompts?: Readonly<Record<string, string>>;
  readonly peerDisplayNames?: Readonly<Record<string, string>>;
}): ClusterFieldSyncState {
  const updatedAt = Date.now();
  const nextClock = (): LamportClock => {
    // Monotonic hybrid clock (max(prev + 1, epochMs)) survives writer process restarts without
    // regressing below an online hub's previously stored Lamport revision.
    localConfigSyncSeq = Math.max(localConfigSyncSeq + 1, Date.now());
    return {
      rev: localConfigSyncSeq,
      nodeId: input.environmentId,
    };
  };
  const fields: Partial<Record<SyncedConfigFieldKey, VersionedFieldEntry>> = {};
  if (input.globalSystemPrompt !== undefined) {
    fields.globalSystemPrompt = {
      value: input.globalSystemPrompt,
      clock: nextClock(),
      updatedAt,
    };
  }
  if (input.providerSystemPrompts !== undefined) {
    fields.providerSystemPrompts = {
      value: input.providerSystemPrompts,
      clock: nextClock(),
      updatedAt,
    };
  }
  if (input.peerDisplayNames !== undefined) {
    fields.peerDisplayNames = {
      value: input.peerDisplayNames,
      clock: nextClock(),
      updatedAt,
    };
  }
  return {
    version: 2,
    clusterId: input.clusterId,
    fields,
  };
}

export function publishLocalClusterConfigSync(state: ClusterFieldSyncState): void {
  applyIncomingClusterFieldSync(state);
  const hubUrl = process.env.T3_MESH_CONFIG_SYNC_HUB_URL?.trim();
  if (!hubUrl) return;
  const targetUrl = `${hubUrl.replace(/\/+$/, "")}/api/mesh/config-sync`;
  const token = process.env.T3_MESH_CONFIG_SYNC_TOKEN?.trim();
  void fetch(targetUrl, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      ...(token ? { authorization: `Bearer ${token}` } : {}),
    },
    body: JSON.stringify(state),
  }).catch(() => {});
}
