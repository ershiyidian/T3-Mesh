// @effect-diagnostics globalRandom:off
// @effect-diagnostics nodeBuiltinImport:off globalDate:off
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

/**
 * Phase 0 / Phase 1A durable MCP activity ingress & session lease contract.
 *
 * Designed as the single authoritative abstraction between MCP tool ingress
 * and downstream consumers (SSE with Last-Event-ID, future NATS JetStream backend).
 * Phase 1 persists to an atomic append-only NDJSON log in stateDir; Phase 2 swaps
 * the backing store to NATS JetStream without changing callers or event contracts.
 */

export type McpActivityKind = "execute" | "edit" | "read" | "other";
export type McpActivityStatus = "in_progress" | "completed" | "failed" | "cancelled";
export type McpAttributionSource = "explicit" | "session_lease" | "unattributed";

export interface McpActivityMediaRef {
  readonly mediaId: string;
  readonly ownerEnvironmentId: string;
  readonly mimeType: string;
  readonly byteLength: number;
  readonly fileName?: string;
  readonly url: string;
  readonly originalPath: string;
}

export interface McpActivityEventV1 {
  readonly schemaVersion: 1;
  readonly eventId: string;
  readonly seq: number;
  readonly callId: string;
  readonly timestamp: number;
  readonly clientLabel: string | null;
  readonly clientSessionId?: string | null;
  readonly toolName: string;
  readonly kind?: McpActivityKind;
  readonly workspace: string | null;
  readonly taskId: string | null;
  readonly threadId?: string | null;
  readonly runId?: string | null;
  readonly attributionSource?: McpAttributionSource;
  readonly command: string | null;
  readonly paths?: ReadonlyArray<string>;
  readonly diffPreview?: string;
  readonly terminalSessionId?: string | null;
  readonly summary: string;
  readonly status: McpActivityStatus;
  readonly durationMs?: number;
  readonly outputPreview?: string;
  readonly mediaRef?: McpActivityMediaRef;
}

export interface McpUnassignedAuditEvent {
  readonly schemaVersion: 1;
  readonly eventId: string;
  readonly timestamp: number;
  readonly clientLabel: string | null;
  readonly clientSessionId: string | null;
  readonly toolName: string;
  readonly rawTaskId: string | null;
  readonly reason: string;
  readonly workspace: string | null;
}

export interface McpActivityFilter {
  readonly clientLabel?: string | null;
  readonly taskId?: string | null;
  readonly strictTaskId?: boolean;
  readonly workspace?: string | null;
}

type ActivityListener = (event: McpActivityEventV1) => void;

const MAX_IN_MEMORY_EVENTS = 2_000;
const MAX_PERSISTED_LINES = 5_000;
const MAX_UNASSIGNED_AUDIT = 500;
const DEFAULT_SESSION_LEASE_TTL_MS = 4 * 60 * 60 * 1000; // 4 hours, aligned with turn bindings

let nextSeq = 1;
let persistencePath: string | null = null;
let persistedLineCount = 0;

const eventsBuffer: Array<McpActivityEventV1> = [];
const unassignedAuditBuffer: Array<McpUnassignedAuditEvent> = [];
const listeners = new Set<ActivityListener>();
const seenEventIds = new Set<string>();
let remoteActivityPublisher: ((event: McpActivityEventV1) => void) | null = null;

export function setMcpActivityRemotePublisher(
  publisher: ((event: McpActivityEventV1) => void) | null,
): void {
  remoteActivityPublisher = publisher;
}

interface SessionLeaseEntry {
  readonly turnRefIds: Map<string, number>; // turnRefId -> expiresAt
}

const sessionLeases = new Map<string, SessionLeaseEntry>();

export function matchesMcpActivityFilter(
  event: McpActivityEventV1,
  filter: McpActivityFilter,
): boolean {
  if (filter.clientLabel && event.clientLabel !== filter.clientLabel) return false;
  if (filter.taskId) {
    if (filter.strictTaskId && event.taskId !== filter.taskId) return false;
    if (!filter.strictTaskId && event.taskId && event.taskId !== filter.taskId) return false;
  }
  if (filter.workspace && event.workspace && event.workspace !== filter.workspace) return false;
  return true;
}

function appendEventToDisk(event: McpActivityEventV1): void {
  if (!persistencePath) return;
  try {
    const dir = NodePath.dirname(persistencePath);
    NodeFS.mkdirSync(dir, { recursive: true });
    NodeFS.appendFileSync(persistencePath, `${JSON.stringify(event)}\n`, "utf8");
    persistedLineCount += 1;
    if (persistedLineCount > MAX_PERSISTED_LINES) {
      compactDiskLog();
    }
  } catch {
    // Best-effort persistence: never block MCP tool execution on disk IO errors.
  }
}

function compactDiskLog(): void {
  if (!persistencePath) return;
  try {
    const tmpPath = `${persistencePath}.${process.pid}.${Math.random().toString(36).slice(2, 10)}.tmp`;
    const slice = eventsBuffer.slice(-MAX_IN_MEMORY_EVENTS);
    const content = slice.map((entry) => JSON.stringify(entry)).join("\n") + (slice.length > 0 ? "\n" : "");
    NodeFS.writeFileSync(tmpPath, content, "utf8");
    NodeFS.renameSync(tmpPath, persistencePath);
    persistedLineCount = slice.length;
  } catch {
    // Ignore compaction failure; next compaction will retry.
  }
}

/**
 * Enables durable NDJSON persistence for MCP tool activity so SSE clients
 * reconnecting with `Last-Event-ID` or `?afterSeq=` recover events across
 * network blips and server restarts.
 */
export function configureMcpActivityPersistence(filePath: string | null): void {
  persistencePath = filePath?.trim() || null;
  if (!persistencePath) return;
  try {
    if (!NodeFS.existsSync(persistencePath)) {
      persistedLineCount = 0;
      return;
    }
    const raw = NodeFS.readFileSync(persistencePath, "utf8");
    const lines = raw.split(/\r?\n/).filter((line) => line.trim().length > 0);
    persistedLineCount = lines.length;
    const loaded: Array<McpActivityEventV1> = [];
    let maxSeq = nextSeq - 1;
    for (const line of lines.slice(-MAX_IN_MEMORY_EVENTS)) {
      try {
        const parsed = JSON.parse(line) as Partial<McpActivityEventV1>;
        if (
          parsed &&
          typeof parsed.seq === "number" &&
          typeof parsed.callId === "string" &&
          typeof parsed.toolName === "string"
        ) {
          loaded.push({
            schemaVersion: 1,
            eventId: typeof parsed.eventId === "string" ? parsed.eventId : `evt-${parsed.seq}`,
            seq: parsed.seq,
            callId: parsed.callId,
            timestamp: typeof parsed.timestamp === "number" ? parsed.timestamp : Date.now(),
            clientLabel: parsed.clientLabel ?? null,
            ...(parsed.clientSessionId !== undefined ? { clientSessionId: parsed.clientSessionId } : {}),
            toolName: parsed.toolName,
            ...(parsed.kind !== undefined ? { kind: parsed.kind } : {}),
            workspace: parsed.workspace ?? null,
            taskId: parsed.taskId ?? null,
            ...(parsed.threadId !== undefined ? { threadId: parsed.threadId } : {}),
            ...(parsed.runId !== undefined ? { runId: parsed.runId } : {}),
            ...(parsed.attributionSource !== undefined ? { attributionSource: parsed.attributionSource } : {}),
            command: parsed.command ?? null,
            ...(parsed.paths !== undefined ? { paths: parsed.paths } : {}),
            ...(parsed.diffPreview !== undefined ? { diffPreview: parsed.diffPreview } : {}),
            ...(parsed.terminalSessionId !== undefined ? { terminalSessionId: parsed.terminalSessionId } : {}),
            summary: typeof parsed.summary === "string" ? parsed.summary : parsed.toolName,
            status: parsed.status ?? "in_progress",
            ...(parsed.durationMs !== undefined ? { durationMs: parsed.durationMs } : {}),
            ...(parsed.outputPreview !== undefined ? { outputPreview: parsed.outputPreview } : {}),
            ...(parsed.mediaRef !== undefined ? { mediaRef: parsed.mediaRef } : {}),
          });
          if (parsed.seq > maxSeq) maxSeq = parsed.seq;
        }
      } catch {
        // Skip malformed NDJSON lines.
      }
    }
    eventsBuffer.length = 0;
    eventsBuffer.push(...loaded);
    nextSeq = maxSeq + 1;
  } catch {
    // Ignore read failures on startup.
  }
}

export function appendMcpActivityEvent(
  event: Omit<McpActivityEventV1, "schemaVersion" | "eventId" | "seq" | "timestamp">,
): McpActivityEventV1 {
  const now = Date.now();
  const seq = nextSeq++;
  const full: McpActivityEventV1 = {
    schemaVersion: 1,
    eventId: NodeCrypto.randomUUID(),
    seq,
    timestamp: now,
    ...event,
  };
  eventsBuffer.push(full);
  seenEventIds.add(full.eventId);
  if (eventsBuffer.length > MAX_IN_MEMORY_EVENTS) {
    const dropped = eventsBuffer.shift();
    if (dropped) seenEventIds.delete(dropped.eventId);
  }
  appendEventToDisk(full);
  if (remoteActivityPublisher) {
    try {
      remoteActivityPublisher(full);
    } catch {
      // Never let replication affect local MCP tool execution.
    }
  }
  for (const listener of listeners) {
    try {
      listener(full);
    } catch {
      // Never let a subscriber error affect MCP tool execution.
    }
  }
  return full;
}

/**
 * Ingests an activity event replicated from another gateway node via NATS JetStream.
 * Deduplicates by eventId and assigns a local monotonic sequence without re-publishing.
 */
export function ingestRemoteMcpActivityEvent(
  remote: McpActivityEventV1,
): McpActivityEventV1 | null {
  if (!remote?.eventId || seenEventIds.has(remote.eventId)) return null;
  const full: McpActivityEventV1 = {
    ...remote,
    seq: nextSeq++,
  };
  eventsBuffer.push(full);
  seenEventIds.add(full.eventId);
  if (eventsBuffer.length > MAX_IN_MEMORY_EVENTS) {
    const dropped = eventsBuffer.shift();
    if (dropped) seenEventIds.delete(dropped.eventId);
  }
  appendEventToDisk(full);
  for (const listener of listeners) {
    try {
      listener(full);
    } catch {}
  }
  return full;
}
export function readMcpActivityAfter(
  afterSeq: number,
  filter: McpActivityFilter = {},
): ReadonlyArray<McpActivityEventV1> {
  const floor = Number.isFinite(afterSeq) && afterSeq >= 0 ? afterSeq : 0;
  return eventsBuffer.filter(
    (event) => event.seq > floor && matchesMcpActivityFilter(event, filter),
  );
}

/**
 * Gap-free subscription with cursor replay:
 * Registers the live listener FIRST while buffering live events, emits all
 * persisted events with `seq > afterSeq`, then flushes buffered live events
 * with `seq > lastReplayedSeq` before switching to direct live delivery.
 */
export function subscribeMcpActivityWithReplay(
  options: {
    readonly afterSeq?: number | null;
    readonly filter?: McpActivityFilter;
  },
  listener: ActivityListener,
): () => void {
  const filter = options.filter ?? {};
  const shouldReplay =
    typeof options.afterSeq === "number" && Number.isFinite(options.afterSeq) && options.afterSeq >= 0;

  if (!shouldReplay) {
    const wrapped: ActivityListener = (event) => {
      if (matchesMcpActivityFilter(event, filter)) {
        listener(event);
      }
    };
    listeners.add(wrapped);
    return () => {
      listeners.delete(wrapped);
    };
  }

  let replaying = true;
  // If the client's cursor is ahead of the current monotonic sequence (e.g., log was reset/restarted
  // from seq=1 while the client still held seq=5002), resync from 0 so new events are never dropped.
  const currentLatestSeq = nextSeq - 1;
  const effectiveAfterSeq = options.afterSeq! > currentLatestSeq ? 0 : options.afterSeq!;
  let lastDeliveredSeq = effectiveAfterSeq;
  const pendingLive: Array<McpActivityEventV1> = [];

  const wrapped: ActivityListener = (event) => {
    if (!matchesMcpActivityFilter(event, filter)) return;
    if (replaying) {
      pendingLive.push(event);
      return;
    }
    if (event.seq <= lastDeliveredSeq) return;
    lastDeliveredSeq = event.seq;
    listener(event);
  };

  listeners.add(wrapped);

  try {
    const historical = readMcpActivityAfter(effectiveAfterSeq, filter);
    for (const event of historical) {
      if (event.seq <= lastDeliveredSeq) continue;
      lastDeliveredSeq = event.seq;
      listener(event);
    }
    replaying = false;
    for (const event of pendingLive) {
      if (event.seq <= lastDeliveredSeq) continue;
      lastDeliveredSeq = event.seq;
      listener(event);
    }
    pendingLive.length = 0;
  } catch {
    replaying = false;
  }

  return () => {
    listeners.delete(wrapped);
  };
}

export function recordUnassignedMcpAudit(
  input: Omit<McpUnassignedAuditEvent, "schemaVersion" | "eventId" | "timestamp">,
): McpUnassignedAuditEvent {
  const entry: McpUnassignedAuditEvent = {
    schemaVersion: 1,
    eventId: NodeCrypto.randomUUID(),
    timestamp: Date.now(),
    ...input,
  };
  unassignedAuditBuffer.push(entry);
  if (unassignedAuditBuffer.length > MAX_UNASSIGNED_AUDIT) {
    unassignedAuditBuffer.shift();
  }
  return entry;
}

export function listUnassignedMcpAudit(limit = 50): ReadonlyArray<McpUnassignedAuditEvent> {
  return unassignedAuditBuffer.slice(-Math.max(1, limit));
}

function pruneSessionLeases(now = Date.now()): void {
  for (const [sid, entry] of sessionLeases) {
    for (const [turnRefId, expiresAt] of entry.turnRefIds) {
      if (expiresAt <= now) {
        entry.turnRefIds.delete(turnRefId);
      }
    }
    if (entry.turnRefIds.size === 0) {
      sessionLeases.delete(sid);
    }
  }
}

/**
 * Associates an MCP transport session (`Mcp-Session-Id`) with a verified active
 * turn binding. Never overwrites concurrent turns; tracks the exact set so
 * fallback lookup only succeeds when unambiguous (size === 1).
 */
export function bindMcpSessionLease(
  mcpSessionId: string | null | undefined,
  turnRefId: string | null | undefined,
  ttlMs = DEFAULT_SESSION_LEASE_TTL_MS,
): void {
  const sid = mcpSessionId?.trim();
  const tid = turnRefId?.trim();
  if (!sid || !tid) return;
  const now = Date.now();
  pruneSessionLeases(now);
  let entry = sessionLeases.get(sid);
  if (!entry) {
    entry = { turnRefIds: new Map() };
    sessionLeases.set(sid, entry);
  }
  entry.turnRefIds.set(tid, now + Math.max(60_000, ttlMs));
}

export function unbindMcpSessionLeasesForTurn(turnRefId: string | null | undefined): void {
  const tid = turnRefId?.trim();
  if (!tid) return;
  for (const [sid, entry] of sessionLeases) {
    entry.turnRefIds.delete(tid);
    if (entry.turnRefIds.size === 0) {
      sessionLeases.delete(sid);
    }
  }
}

export type McpSessionLeaseResolution =
  | { readonly status: "matched"; readonly turnRefId: string }
  | { readonly status: "ambiguous"; readonly candidateCount: number }
  | { readonly status: "missing" };

/**
 * Resolves a fallback turnRefId from an MCP transport session ONLY when the
 * session maps to a single live turn validated by `isTurnActive`.
 */
export function resolveMcpSessionLease(
  mcpSessionId: string | null | undefined,
  isTurnActive: (turnRefId: string) => boolean,
): McpSessionLeaseResolution {
  const sid = mcpSessionId?.trim();
  if (!sid) return { status: "missing" };
  const now = Date.now();
  pruneSessionLeases(now);
  const entry = sessionLeases.get(sid);
  if (!entry) return { status: "missing" };

  const activeCandidates: Array<string> = [];
  for (const [turnRefId, expiresAt] of entry.turnRefIds) {
    if (expiresAt <= now || !isTurnActive(turnRefId)) {
      entry.turnRefIds.delete(turnRefId);
      continue;
    }
    activeCandidates.push(turnRefId);
  }
  if (entry.turnRefIds.size === 0) {
    sessionLeases.delete(sid);
  }
  if (activeCandidates.length === 1) {
    return { status: "matched", turnRefId: activeCandidates[0]! };
  }
  if (activeCandidates.length > 1) {
    return { status: "ambiguous", candidateCount: activeCandidates.length };
  }
  return { status: "missing" };
}

/** Test-only reset helper. */
export function resetMcpActivityIngressForTests(): void {
  nextSeq = 1;
  persistencePath = null;
  persistedLineCount = 0;
  eventsBuffer.length = 0;
  unassignedAuditBuffer.length = 0;
  listeners.clear();
  sessionLeases.clear();
  seenEventIds.clear();
  remoteActivityPublisher = null;
}
