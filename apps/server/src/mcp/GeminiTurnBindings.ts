// @effect-diagnostics globalRandom:off
// @effect-diagnostics extendsNativeError:off
// @effect-diagnostics nodeBuiltinImport:off globalDate:off
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import { unbindMcpSessionLeasesForTurn } from "./McpActivityIngress.ts";

/**
 * Short-lived registry binding an active Gemini Web turn (`turnRefId`) to its
 * owning T3-Mesh thread/run/environment so external MCP calls arriving at a
 * gateway node (e.g. home-gateway) can route subagent delegation and activity
 * streams back to the exact parent turn.
 */

export interface GeminiTurnBinding {
  readonly turnRefId: string;
  readonly ownerEnvironmentId: string | null;
  readonly parentThreadId: string;
  readonly parentRunId: string | null;
  readonly projectId: string | null;
  readonly providerInstanceId: string | null;
  readonly createdAt: number;
  readonly expiresAt: number;
}

const DEFAULT_TTL_MS = 4 * 60 * 60 * 1000; // 4 hours, aligned with post-submit reconnect window
const EXPIRED_TOMBSTONE_TTL_MS = 2 * 60 * 60 * 1000; // 2 hours
const bindings = new Map<string, GeminiTurnBinding>();
const expiredTombstones = new Map<string, number>();
let persistencePath: string | null = null;
let replicationHooks: {
  readonly onUpsert: (binding: GeminiTurnBinding) => void;
  readonly onDelete: (turnRefId: string) => void;
} | null = null;

export function setGeminiTurnBindingReplicationHooks(
  hooks: {
    readonly onUpsert: (binding: GeminiTurnBinding) => void;
    readonly onDelete: (turnRefId: string) => void;
  } | null,
): void {
  replicationHooks = hooks;
}

export function applyReplicatedTurnBinding(binding: GeminiTurnBinding): void {
  if (!binding?.turnRefId || !binding.parentThreadId) return;
  if (binding.expiresAt <= Date.now()) return;
  expiredTombstones.delete(binding.turnRefId);
  bindings.set(binding.turnRefId, binding);
  persistBindings();
}

export function applyReplicatedTurnUnbinding(turnRefId: string): void {
  const key = turnRefId.trim();
  if (!key) return;
  if (bindings.delete(key)) {
    unbindMcpSessionLeasesForTurn(key);
    expiredTombstones.set(key, Date.now() + EXPIRED_TOMBSTONE_TTL_MS);
    persistBindings();
  }
}

const DEFAULT_EXTERNAL_MCP_PROVIDERS = new Set(["gemini-web"]);

/**
 * Returns true when a provider instance drives T3-Mesh through an external
 * MCP turn channel (e.g. Gemini Web Agent) that uses turn bindings & piggyback
 * steer/subagent delivery instead of native in-band steering.
 */
export function usesExternalMcpTurnChannel(
  providerInstanceId: string | null | undefined,
): boolean {
  const normalized = providerInstanceId?.trim();
  if (!normalized) return false;
  if (DEFAULT_EXTERNAL_MCP_PROVIDERS.has(normalized)) return true;
  const extra = process.env.T3_EXTERNAL_MCP_PROVIDERS;
  if (!extra) return false;
  return extra
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean)
    .includes(normalized);
}

function persistBindings(): void {
  if (!persistencePath) return;
  try {
    const dir = NodePath.dirname(persistencePath);
    NodeFS.mkdirSync(dir, { recursive: true });
    const tmpPath = `${persistencePath}.${process.pid}.${Math.random().toString(36).slice(2, 10)}.tmp`;
    const payload = JSON.stringify({
      version: 2,
      bindings: [...bindings.values()],
      expiredTombstones: [...expiredTombstones.entries()].map(([turnRefId, until]) => ({
        turnRefId,
        until,
      })),
    });
    NodeFS.writeFileSync(tmpPath, payload, "utf8");
    NodeFS.renameSync(tmpPath, persistencePath);
  } catch {
    // Persistence is best-effort so in-memory routing never fails on IO errors.
  }
}

/**
 * Enables best-effort atomic JSON persistence for active turn bindings so
 * gateway restarts recover in-flight external MCP turn routing.
 */
export function configureGeminiTurnBindingsPersistence(filePath: string | null): void {
  persistencePath = filePath?.trim() || null;
  if (!persistencePath) return;
  try {
    if (!NodeFS.existsSync(persistencePath)) return;
    const raw = JSON.parse(NodeFS.readFileSync(persistencePath, "utf8")) as {
      readonly bindings?: ReadonlyArray<GeminiTurnBinding>;
      readonly expiredTombstones?: ReadonlyArray<{ readonly turnRefId?: string; readonly until?: number }>;
    };
    const now = Date.now();
    if (Array.isArray(raw?.expiredTombstones)) {
      for (const item of raw.expiredTombstones) {
        if (item && typeof item.turnRefId === "string" && typeof item.until === "number" && item.until > now) {
          expiredTombstones.set(item.turnRefId, item.until);
        }
      }
    }
    let migratedExpired = false;
    if (Array.isArray(raw?.bindings)) {
      for (const entry of raw.bindings) {
        if (
          entry &&
          typeof entry.turnRefId === "string" &&
          typeof entry.parentThreadId === "string" &&
          typeof entry.expiresAt === "number"
        ) {
          if (entry.expiresAt > now) {
            bindings.set(entry.turnRefId, entry);
          } else {
            const tombstoneUntil = entry.expiresAt + EXPIRED_TOMBSTONE_TTL_MS;
            if (tombstoneUntil > now) {
              const existing = expiredTombstones.get(entry.turnRefId) ?? 0;
              if (tombstoneUntil > existing) {
                expiredTombstones.set(entry.turnRefId, tombstoneUntil);
              }
            }
            migratedExpired = true;
          }
        }
      }
    }
    if (migratedExpired) {
      persistBindings();
    }
  } catch {
    // Ignore corrupt persistence files; next write will overwrite atomically.
  }
}

function pruneExpired(now = Date.now()): void {
  let changed = false;
  for (const [key, binding] of bindings) {
    if (binding.expiresAt <= now) {
      bindings.delete(key);
      unbindMcpSessionLeasesForTurn(key);
      const tombstoneUntil = binding.expiresAt + EXPIRED_TOMBSTONE_TTL_MS;
      if (tombstoneUntil > now) {
        expiredTombstones.set(key, tombstoneUntil);
      }
      changed = true;
    }
  }
  for (const [key, until] of expiredTombstones) {
    if (until <= now) {
      expiredTombstones.delete(key);
      changed = true;
    }
  }
  if (changed) persistBindings();
}

export class GeminiTurnBindingConflictError extends Error {
  constructor(turnRefId: string) {
    super(`Turn binding conflict: "${turnRefId}" is already bound to a different thread or run.`);
    this.name = "GeminiTurnBindingConflictError";
  }
}

export function registerGeminiTurnBinding(input: {
  readonly turnRefId: string;
  readonly ownerEnvironmentId?: string | null;
  readonly parentThreadId: string;
  readonly parentRunId?: string | null;
  readonly projectId?: string | null;
  readonly providerInstanceId?: string | null;
  readonly ttlMs?: number;
  readonly renewOnly?: boolean;
}): GeminiTurnBinding {
  const now = Date.now();
  pruneExpired(now);
  const turnRefId = input.turnRefId.trim();
  const parentThreadId = input.parentThreadId.trim();
  if (!turnRefId || !parentThreadId) {
    throw new Error("turnRefId and parentThreadId must be non-empty strings.");
  }
  const parentRunId = input.parentRunId?.trim() || null;
  const ownerEnvironmentId = input.ownerEnvironmentId?.trim() || null;

  const existing = bindings.get(turnRefId);
  if (input.renewOnly === true && !existing) {
    // Never resurrect an already-unregistered or expired turn on a late periodic renewal.
    throw new GeminiTurnBindingConflictError(turnRefId);
  }
  if (existing) {
    const threadMismatch = existing.parentThreadId !== parentThreadId;
    const runMismatch = existing.parentRunId !== parentRunId;
    const ownerMismatch = existing.ownerEnvironmentId !== ownerEnvironmentId;
    if (threadMismatch || runMismatch || ownerMismatch) {
      throw new GeminiTurnBindingConflictError(turnRefId);
    }
  }

  const binding: GeminiTurnBinding = {
    turnRefId,
    ownerEnvironmentId: ownerEnvironmentId ?? existing?.ownerEnvironmentId ?? null,
    parentThreadId,
    parentRunId: parentRunId ?? existing?.parentRunId ?? null,
    projectId: input.projectId?.trim() || existing?.projectId || null,
    providerInstanceId: input.providerInstanceId?.trim() || existing?.providerInstanceId || null,
    createdAt: existing?.createdAt ?? now,
    expiresAt: now + Math.max(60_000, input.ttlMs ?? DEFAULT_TTL_MS),
  };
  expiredTombstones.delete(binding.turnRefId);
  bindings.set(binding.turnRefId, binding);
  persistBindings();
  try {
    replicationHooks?.onUpsert(binding);
  } catch {}
  return binding;
}

export function unregisterGeminiTurnBinding(
  turnRefId: string,
  owner?: {
    readonly parentThreadId?: string | null;
    readonly parentRunId?: string | null;
    readonly ownerEnvironmentId?: string | null;
  },
): boolean {
  const key = turnRefId.trim();
  const existing = bindings.get(key);
  if (!existing) return false;
  if (owner !== undefined) {
    const reqThread = owner.parentThreadId?.trim() || null;
    const reqRun = owner.parentRunId?.trim() || null;
    const reqEnv = owner.ownerEnvironmentId?.trim() || null;
    if (existing.parentThreadId && reqThread !== existing.parentThreadId) return false;
    if (existing.parentRunId && reqRun !== existing.parentRunId) return false;
    if (existing.ownerEnvironmentId && reqEnv !== existing.ownerEnvironmentId) return false;
  }
  const deleted = bindings.delete(key);
  if (deleted) {
    unbindMcpSessionLeasesForTurn(key);
    expiredTombstones.set(key, Date.now() + EXPIRED_TOMBSTONE_TTL_MS);
    persistBindings();
    try {
      replicationHooks?.onDelete(key);
    } catch {}
  }
  return deleted;
}

export type GeminiTurnBindingResolution =
  | { readonly status: "matched"; readonly binding: GeminiTurnBinding }
  | { readonly status: "expired" }
  | { readonly status: "missing" };

export function resolveGeminiTurnBindingStatus(
  turnRefId?: string | null,
): GeminiTurnBindingResolution {
  pruneExpired();
  const key = turnRefId?.trim();
  if (!key) return { status: "missing" };
  const binding = bindings.get(key);
  if (binding) return { status: "matched", binding };
  if (expiredTombstones.has(key)) return { status: "expired" };
  return { status: "missing" };
}

export function resolveGeminiTurnBinding(
  turnRefId?: string | null,
): GeminiTurnBinding | undefined {
  const resolved = resolveGeminiTurnBindingStatus(turnRefId);
  return resolved.status === "matched" ? resolved.binding : undefined;
}

export function listActiveGeminiTurnBindings(): ReadonlyArray<GeminiTurnBinding> {
  pruneExpired();
  return [...bindings.values()];
}

/** Test-only reset helper. */
export function resetGeminiTurnBindingsForTests(): void {
  bindings.clear();
  expiredTombstones.clear();
  persistencePath = null;
  replicationHooks = null;
}
