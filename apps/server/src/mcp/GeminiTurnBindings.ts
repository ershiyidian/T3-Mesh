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

const DEFAULT_TTL_MS = 2 * 60 * 60 * 1000; // 2 hours
const bindings = new Map<string, GeminiTurnBinding>();

function pruneExpired(now = Date.now()): void {
  for (const [key, binding] of bindings) {
    if (binding.expiresAt <= now) {
      bindings.delete(key);
    }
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
}): GeminiTurnBinding {
  const now = Date.now();
  pruneExpired(now);
  const binding: GeminiTurnBinding = {
    turnRefId: input.turnRefId.trim(),
    ownerEnvironmentId: input.ownerEnvironmentId?.trim() || null,
    parentThreadId: input.parentThreadId.trim(),
    parentRunId: input.parentRunId?.trim() || null,
    projectId: input.projectId?.trim() || null,
    providerInstanceId: input.providerInstanceId?.trim() || null,
    createdAt: now,
    expiresAt: now + Math.max(60_000, input.ttlMs ?? DEFAULT_TTL_MS),
  };
  bindings.set(binding.turnRefId, binding);
  return binding;
}

export function unregisterGeminiTurnBinding(turnRefId: string): boolean {
  return bindings.delete(turnRefId.trim());
}

export function resolveGeminiTurnBinding(
  turnRefId?: string | null,
): GeminiTurnBinding | undefined {
  pruneExpired();
  if (turnRefId && turnRefId.trim()) {
    return bindings.get(turnRefId.trim());
  }
  if (bindings.size === 1) {
    return bindings.values().next().value;
  }
  return undefined;
}

export function listActiveGeminiTurnBindings(): ReadonlyArray<GeminiTurnBinding> {
  pruneExpired();
  return [...bindings.values()];
}
