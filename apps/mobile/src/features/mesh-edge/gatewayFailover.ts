import type { MeshBootstrapGateway } from "./types";

export interface GatewayHealthEntry {
  readonly consecutiveFailures: number;
  readonly circuitOpenUntil: number;
  readonly lastRttMs: number | null;
  readonly lastError: string | null;
}

const DEFAULT_CIRCUIT_COOLDOWN_MS = 30_000;
const FAILURE_THRESHOLD_FOR_CIRCUIT = 2;

function isLoopbackHost(hostname: string): boolean {
  const normalized = hostname.toLowerCase();
  return (
    normalized === "127.0.0.1" ||
    normalized === "localhost" ||
    normalized === "::1" ||
    normalized === "[::1]"
  );
}

export function normalizeBaseUrl(raw: string): string {
  const trimmed = raw.trim().replace(/\/+$/, "");
  if (!trimmed) return "";
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol === "https:") return trimmed;
    if (parsed.protocol === "http:" && isLoopbackHost(parsed.hostname)) return trimmed;
    return "";
  } catch {
    return "";
  }
}

export function mergeBootstrapGateways(
  existing: ReadonlyArray<MeshBootstrapGateway>,
  incoming: ReadonlyArray<MeshBootstrapGateway>,
): ReadonlyArray<MeshBootstrapGateway> {
  const byUrl = new Map<string, MeshBootstrapGateway>();
  for (const gw of existing) {
    const baseUrl = normalizeBaseUrl(gw.baseUrl);
    if (!baseUrl) continue;
    byUrl.set(baseUrl.toLowerCase(), { ...gw, baseUrl });
  }
  for (const gw of incoming) {
    const baseUrl = normalizeBaseUrl(gw.baseUrl);
    if (!baseUrl) continue;
    const key = baseUrl.toLowerCase();
    const prev = byUrl.get(key);
    const clusterId = gw.clusterId ?? prev?.clusterId;
    byUrl.set(key, {
      ...gw,
      baseUrl,
      ...(clusterId !== undefined ? { clusterId } : {}),
    });
  }
  return [...byUrl.values()].sort((a, b) => {
    if (a.online !== b.online) return a.online ? -1 : 1;
    if (a.priority !== b.priority) return a.priority - b.priority;
    return a.label.localeCompare(b.label);
  });
}

export function rankCandidateGateways(
  gateways: ReadonlyArray<MeshBootstrapGateway>,
  healthMap: ReadonlyMap<string, GatewayHealthEntry>,
  nowMs = Date.now(),
): ReadonlyArray<MeshBootstrapGateway> {
  const open: Array<MeshBootstrapGateway> = [];
  const healthy: Array<MeshBootstrapGateway> = [];

  for (const gw of gateways) {
    const key = normalizeBaseUrl(gw.baseUrl).toLowerCase();
    const health = healthMap.get(key);
    if (health && health.circuitOpenUntil > nowMs) {
      open.push(gw);
    } else {
      healthy.push(gw);
    }
  }

  const comparator = (a: MeshBootstrapGateway, b: MeshBootstrapGateway) => {
    const hA = healthMap.get(normalizeBaseUrl(a.baseUrl).toLowerCase());
    const hB = healthMap.get(normalizeBaseUrl(b.baseUrl).toLowerCase());
    if (a.online !== b.online) return a.online ? -1 : 1;
    if (a.priority !== b.priority) return a.priority - b.priority;
    const rttA = hA?.lastRttMs ?? Number.POSITIVE_INFINITY;
    const rttB = hB?.lastRttMs ?? Number.POSITIVE_INFINITY;
    if (rttA !== rttB) return rttA - rttB;
    return a.label.localeCompare(b.label);
  };

  healthy.sort(comparator);
  open.sort(comparator);
  return healthy.length > 0 ? healthy : open;
}

export function recordGatewaySuccess(
  healthMap: Map<string, GatewayHealthEntry>,
  baseUrl: string,
  rttMs: number,
): void {
  const key = normalizeBaseUrl(baseUrl).toLowerCase();
  healthMap.set(key, {
    consecutiveFailures: 0,
    circuitOpenUntil: 0,
    lastRttMs: rttMs,
    lastError: null,
  });
}

export function recordGatewayFailure(
  healthMap: Map<string, GatewayHealthEntry>,
  baseUrl: string,
  error: string,
  nowMs = Date.now(),
  cooldownMs = DEFAULT_CIRCUIT_COOLDOWN_MS,
): void {
  const key = normalizeBaseUrl(baseUrl).toLowerCase();
  const prev = healthMap.get(key);
  const consecutiveFailures = (prev?.consecutiveFailures ?? 0) + 1;
  healthMap.set(key, {
    consecutiveFailures,
    circuitOpenUntil: consecutiveFailures >= FAILURE_THRESHOLD_FOR_CIRCUIT ? nowMs + cooldownMs : 0,
    lastRttMs: prev?.lastRttMs ?? null,
    lastError: error,
  });
}

export async function executeWithGatewayFailover<T>(input: {
  readonly gateways: ReadonlyArray<MeshBootstrapGateway>;
  readonly healthMap: Map<string, GatewayHealthEntry>;
  readonly execute: (gateway: MeshBootstrapGateway) => Promise<T>;
  readonly now?: () => number;
}): Promise<{ readonly gateway: MeshBootstrapGateway; readonly value: T }> {
  const now = input.now ?? Date.now;
  const candidates = rankCandidateGateways(input.gateways, input.healthMap, now());
  if (candidates.length === 0) {
    throw new Error("No T3-Mesh gateways configured.");
  }
  let lastError: unknown = new Error("All T3-Mesh gateways failed.");
  for (const gw of candidates) {
    const startedAt = now();
    try {
      const value = await input.execute(gw);
      recordGatewaySuccess(input.healthMap, gw.baseUrl, Math.max(0, now() - startedAt));
      return { gateway: gw, value };
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      recordGatewayFailure(input.healthMap, gw.baseUrl, message, now());
      lastError = error;
    }
  }
  throw lastError;
}

export function resetGatewayCircuits(healthMap: Map<string, GatewayHealthEntry>): void {
  for (const [key, entry] of healthMap.entries()) {
    healthMap.set(key, {
      ...entry,
      consecutiveFailures: 0,
      circuitOpenUntil: 0,
      lastError: null,
    });
  }
}
