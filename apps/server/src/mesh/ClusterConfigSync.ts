// @effect-diagnostics globalDate:off
// @effect-diagnostics globalFetch:off
import type { EnvironmentId, LamportClock } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { isSealedCodexEnvelope } from "../provider/MeshCodexApi.ts";
import { compareLamportClock } from "./ClusterRoster.ts";

export type SyncedConfigFieldKey =
  | "globalSystemPrompt"
  | "providerSystemPrompts"
  | "defaultReplicaCount"
  | "preferredReplicaNodes"
  | "modelPreferencesJson"
  | "peerDisplayNames"
  | "sealedCodexEnvelopes"
  | "desiredCodexVersion"
  | "egressPreferencesJson"
  | "globalSkillsMcpManifestJson";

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

export interface PersistedClusterConfigFailure {
  readonly field: SyncedConfigFieldKey;
  readonly clock: LamportClock;
  readonly reason: string;
  readonly failedAt: number;
}

export interface PersistedClusterConfigState {
  readonly version: 1;
  readonly desired: ClusterFieldSyncState | null;
  readonly applied: ClusterFieldSyncState | null;
  readonly pendingPublish: ClusterFieldSyncState | null;
  readonly lastApplyFailure: PersistedClusterConfigFailure | null;
}

const DESIRED_VERSION_PATTERN = /^\d+\.\d+\.\d+(?:-[a-zA-Z0-9.-]+)?$/u;

export function isValidSealedCodexEnvelopesValue(
  value: unknown,
): value is Readonly<Record<string, string>> | null {
  if (value === null) return true;
  if (typeof value !== "object" || Array.isArray(value)) return false;
  for (const entry of Object.values(value as Record<string, unknown>)) {
    if (!isSealedCodexEnvelope(entry)) return false;
  }
  return true;
}

export function isValidDesiredCodexVersionValue(value: unknown): value is string | null {
  if (value === null) return true;
  return typeof value === "string" && DESIRED_VERSION_PATTERN.test(value.trim());
}

export function sanitizeClusterFieldSyncState(state: ClusterFieldSyncState): {
  readonly state: ClusterFieldSyncState;
  readonly rejectedFields: ReadonlyArray<SyncedConfigFieldKey>;
} {
  const fields: Partial<Record<SyncedConfigFieldKey, VersionedFieldEntry>> = {};
  const rejectedFields: Array<SyncedConfigFieldKey> = [];
  for (const [rawKey, entry] of Object.entries(state.fields)) {
    if (!entry) continue;
    const key = rawKey as SyncedConfigFieldKey;
    if (key === "sealedCodexEnvelopes" && !isValidSealedCodexEnvelopesValue(entry.value)) {
      rejectedFields.push(key);
      continue;
    }
    if (key === "desiredCodexVersion") {
      if (!isValidDesiredCodexVersionValue(entry.value)) {
        rejectedFields.push(key);
        continue;
      }
      fields[key] = {
        ...entry,
        value: typeof entry.value === "string" ? entry.value.trim() : null,
      };
      continue;
    }
    fields[key] = entry;
  }
  return {
    state: {
      version: 2,
      clusterId: state.clusterId,
      fields,
    },
    rejectedFields,
  };
}

export function maxClusterFieldSyncRev(state: ClusterFieldSyncState | null): number {
  if (!state) return 0;
  let maxRev = 0;
  for (const entry of Object.values(state.fields)) {
    if (entry && entry.clock.rev > maxRev) {
      maxRev = entry.clock.rev;
    }
  }
  return maxRev;
}

export function diffClusterFieldSyncState(
  desired: ClusterFieldSyncState | null,
  applied: ClusterFieldSyncState | null,
): ReadonlyArray<SyncedConfigFieldKey> {
  if (!desired) return [];
  if (!applied || applied.clusterId !== desired.clusterId) {
    return Object.keys(desired.fields) as Array<SyncedConfigFieldKey>;
  }
  const pending: Array<SyncedConfigFieldKey> = [];
  for (const [rawKey, desiredEntry] of Object.entries(desired.fields)) {
    if (!desiredEntry) continue;
    const key = rawKey as SyncedConfigFieldKey;
    const appliedEntry = applied.fields[key];
    if (!appliedEntry || compareLamportClock(desiredEntry.clock, appliedEntry.clock) > 0) {
      pending.push(key);
    }
  }
  return pending;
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
    const prefDiff =
      Number(preferredSet.has(b.environmentId)) - Number(preferredSet.has(a.environmentId));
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
  const sanitizedIncoming = sanitizeClusterFieldSyncState(incoming).state;
  if (!current) {
    return {
      next: sanitizedIncoming,
      changedFields: Object.keys(sanitizedIncoming.fields) as Array<SyncedConfigFieldKey>,
    };
  }
  if (sanitizedIncoming.clusterId !== current.clusterId) {
    return { next: current, changedFields: [] };
  }
  const mergedFields: Partial<Record<SyncedConfigFieldKey, VersionedFieldEntry>> = {
    ...current.fields,
  };
  const changedFields: Array<SyncedConfigFieldKey> = [];
  for (const [rawKey, incomingEntry] of Object.entries(sanitizedIncoming.fields)) {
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

export function hydrateHubClusterFieldSyncState(
  incoming: ClusterFieldSyncState | null,
): ClusterFieldSyncState | null {
  if (!incoming) return hubFieldSyncState;
  const { next } = mergeClusterFieldSyncState(hubFieldSyncState, incoming);
  hubFieldSyncState = next;
  localConfigSyncSeq = Math.max(localConfigSyncSeq, maxClusterFieldSyncRev(next));
  return hubFieldSyncState;
}

export function resetHubClusterFieldSyncStateForTests(): void {
  hubFieldSyncState = null;
  localConfigSyncSeq = 0;
}

export function applyIncomingClusterFieldSync(incoming: ClusterFieldSyncState): {
  readonly state: ClusterFieldSyncState;
  readonly changedFields: ReadonlyArray<SyncedConfigFieldKey>;
} {
  const { next, changedFields } = mergeClusterFieldSyncState(hubFieldSyncState, incoming);
  hubFieldSyncState = next;
  localConfigSyncSeq = Math.max(localConfigSyncSeq, maxClusterFieldSyncRev(next));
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
  readonly defaultReplicaCount?: number;
  readonly preferredReplicaNodes?: ReadonlyArray<EnvironmentId>;
  readonly modelPreferencesJson?: string | null;
  readonly peerDisplayNames?: Readonly<Record<string, string>>;
  readonly sealedCodexEnvelopes?: Readonly<Record<string, string>> | null;
  readonly desiredCodexVersion?: string | null;
  readonly egressPreferencesJson?: string | null;
  readonly globalSkillsMcpManifestJson?: string | null;
  readonly minRev?: number;
}): ClusterFieldSyncState {
  const updatedAt = Date.now();
  const floorRev = Math.max(
    localConfigSyncSeq,
    maxClusterFieldSyncRev(hubFieldSyncState),
    input.minRev ?? 0,
  );
  localConfigSyncSeq = floorRev;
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
  if (input.defaultReplicaCount !== undefined) {
    fields.defaultReplicaCount = {
      value: input.defaultReplicaCount,
      clock: nextClock(),
      updatedAt,
    };
  }
  if (input.preferredReplicaNodes !== undefined) {
    fields.preferredReplicaNodes = {
      value: input.preferredReplicaNodes,
      clock: nextClock(),
      updatedAt,
    };
  }
  if (input.modelPreferencesJson !== undefined) {
    fields.modelPreferencesJson = {
      value: input.modelPreferencesJson,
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
  if (
    input.sealedCodexEnvelopes !== undefined &&
    isValidSealedCodexEnvelopesValue(input.sealedCodexEnvelopes)
  ) {
    fields.sealedCodexEnvelopes = {
      value: input.sealedCodexEnvelopes,
      clock: nextClock(),
      updatedAt,
    };
  }
  if (
    input.desiredCodexVersion !== undefined &&
    isValidDesiredCodexVersionValue(input.desiredCodexVersion)
  ) {
    fields.desiredCodexVersion = {
      value:
        typeof input.desiredCodexVersion === "string" ? input.desiredCodexVersion.trim() : null,
      clock: nextClock(),
      updatedAt,
    };
  }
  if (input.egressPreferencesJson !== undefined) {
    fields.egressPreferencesJson = {
      value: input.egressPreferencesJson,
      clock: nextClock(),
      updatedAt,
    };
  }
  if (input.globalSkillsMcpManifestJson !== undefined) {
    fields.globalSkillsMcpManifestJson = {
      value: input.globalSkillsMcpManifestJson,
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

const EMPTY_PERSISTED_STATE: PersistedClusterConfigState = {
  version: 1,
  desired: null,
  applied: null,
  pendingPublish: null,
  lastApplyFailure: null,
};

const isValidFieldSyncState = (raw: unknown): raw is ClusterFieldSyncState => {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return false;
  const rec = raw as Record<string, unknown>;
  if (rec.version !== 2 || typeof rec.clusterId !== "string") return false;
  if (!rec.fields || typeof rec.fields !== "object" || Array.isArray(rec.fields)) return false;
  for (const entry of Object.values(rec.fields as Record<string, unknown>)) {
    if (entry === undefined) continue;
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) return false;
    const e = entry as Record<string, unknown>;
    const clock =
      e.clock && typeof e.clock === "object" && !Array.isArray(e.clock)
        ? (e.clock as Record<string, unknown>)
        : null;
    if (!clock || typeof clock.rev !== "number" || typeof clock.nodeId !== "string") return false;
    if (typeof e.updatedAt !== "number") return false;
  }
  return true;
};

const isValidPersistedFailure = (raw: unknown): raw is PersistedClusterConfigFailure => {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return false;
  const rec = raw as Record<string, unknown>;
  const clock =
    rec.clock && typeof rec.clock === "object" && !Array.isArray(rec.clock)
      ? (rec.clock as Record<string, unknown>)
      : null;
  return (
    typeof rec.field === "string" &&
    clock !== null &&
    typeof clock.rev === "number" &&
    typeof clock.nodeId === "string" &&
    typeof rec.reason === "string" &&
    typeof rec.failedAt === "number"
  );
};

const sanitizeOptionalFieldSyncState = (raw: unknown): ClusterFieldSyncState | null => {
  if (!isValidFieldSyncState(raw)) return null;
  return sanitizeClusterFieldSyncState(raw).state;
};

export const clusterConfigStatePath = (baseDir: string, path: Path.Path): string =>
  path.join(baseDir, "mesh", "cluster-config-state.json");

const UnknownJsonString = Schema.fromJsonString(Schema.Unknown);
const decodeUnknownJsonExit = Schema.decodeUnknownExit(UnknownJsonString);
const encodeUnknownJsonSync = Schema.encodeSync(UnknownJsonString);
const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

export const readPersistedClusterConfigState = Effect.fn(
  "ClusterConfigSync.readPersistedClusterConfigState",
)(function* (baseDir: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const filePath = clusterConfigStatePath(baseDir, path);
  const exists = yield* fs.exists(filePath).pipe(Effect.orElseSucceed(() => false));
  if (!exists) {
    return EMPTY_PERSISTED_STATE;
  }
  const raw = yield* fs.readFileString(filePath).pipe(Effect.orElseSucceed(() => ""));
  if (!raw.trim()) return EMPTY_PERSISTED_STATE;
  const decoded = decodeUnknownJsonExit(raw);
  if (Exit.isFailure(decoded) || !isRecord(decoded.value)) return EMPTY_PERSISTED_STATE;
  const parsed = decoded.value;
  if (parsed.version !== 1) return EMPTY_PERSISTED_STATE;
  return {
    version: 1,
    desired: sanitizeOptionalFieldSyncState(parsed.desired),
    applied: sanitizeOptionalFieldSyncState(parsed.applied),
    pendingPublish: sanitizeOptionalFieldSyncState(parsed.pendingPublish),
    lastApplyFailure: isValidPersistedFailure(parsed.lastApplyFailure)
      ? parsed.lastApplyFailure
      : null,
  } satisfies PersistedClusterConfigState;
});

export const writePersistedClusterConfigState = Effect.fn(
  "ClusterConfigSync.writePersistedClusterConfigState",
)(function* (baseDir: string, next: PersistedClusterConfigState) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const existing = yield* readPersistedClusterConfigState(baseDir);
  const mergedDesired =
    next.desired === null
      ? existing.desired
      : mergeClusterFieldSyncState(existing.desired, next.desired).next;
  const mergedApplied =
    next.applied === null
      ? existing.applied
      : mergeClusterFieldSyncState(existing.applied, next.applied).next;
  const sanitizedPending =
    next.pendingPublish === null ? null : sanitizeClusterFieldSyncState(next.pendingPublish).state;
  const persisted: PersistedClusterConfigState = {
    version: 1,
    desired: mergedDesired,
    applied: mergedApplied,
    pendingPublish:
      sanitizedPending && Object.keys(sanitizedPending.fields).length > 0 ? sanitizedPending : null,
    lastApplyFailure: next.lastApplyFailure,
  };
  const filePath = clusterConfigStatePath(baseDir, path);
  const directory = path.dirname(filePath);
  yield* fs.makeDirectory(directory, { recursive: true });
  const tempDir = yield* fs.makeTempDirectoryScoped({
    directory,
    prefix: ".cluster-config-",
  });
  const tempFile = path.join(tempDir, "cluster-config-state.json");
  yield* fs.writeFileString(tempFile, encodeUnknownJsonSync(persisted), {
    mode: 0o600,
    flag: "wx",
  });
  yield* fs.rename(tempFile, filePath);
  return persisted;
}, Effect.scoped);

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
