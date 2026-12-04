// @effect-diagnostics globalRandom:off
// @effect-diagnostics globalTimers:off
// @effect-diagnostics nodeBuiltinImport:off globalDate:off
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import { resolveGeminiTurnBinding } from "./GeminiTurnBindings.ts";

/**
 * Thread-scoped piggyback inbox & idle auto-wake coordinator for Gemini Web (ACP/MCP) turns.
 *
 * State machine for async subagent completion:
 * 1. Parent Gemini thread is ACTIVE (running current turn or user started a new turn):
 *    - Enqueue subagent result into inboxByThread.
 *    - Next MCP tool call drains inboxByThread and appends it to the tool response (zero extra turns).
 * 2. Parent Gemini thread is IDLE (turn ended before subagent finished, or subagent missed last tool call):
 *    - Start/reset a short grace debounce timer (default 5s) to coalesce concurrent subagent finishes
 *      and avoid racing if the user is about to send a follow-up message.
 *    - If the user starts a new turn during the grace window, registerActiveGeminiThread cancels the
 *      wake timer and Branch 1 (piggyback) takes over cleanly with zero duplicate delivery.
 *    - If the parent stays idle when the timer fires, atomically pop pending subagent results and
 *      invoke the registered wake handler to send a standalone continuation turn to Gemini.
 */

export interface ActiveGeminiThread {
  readonly threadId: string;
  readonly projectId: string;
  readonly startedAt: number;
}

export interface PendingSubagentUpdate {
  readonly kind: "subagent";
  readonly taskId: string;
  readonly title: string;
  readonly status: string;
  readonly output: string;
  readonly childThreadId?: string;
  readonly runId?: string;
  readonly createdAt: number;
}

export interface PendingUserSteer {
  readonly kind: "steer";
  readonly messageId: string;
  readonly text: string;
  readonly attachmentPaths: ReadonlyArray<string>;
  readonly createdAt: number;
}

export interface UserProgressNote {
  readonly id: string;
  readonly threadId: string;
  readonly message: string;
  readonly createdAt: number;
}

export type IdleSubagentWakeHandler = (input: {
  readonly threadId: string;
  readonly items: ReadonlyArray<PendingSubagentUpdate>;
  readonly promptText: string;
}) => void;

type InboxItem = PendingSubagentUpdate | PendingUserSteer;

const DEFAULT_IDLE_WAKE_GRACE_MS = 5_000;

const activeThreads = new Map<string, ActiveGeminiThread>();
const inboxByThread = new Map<string, Array<InboxItem>>();
const returnedSteersByThread = new Map<string, Array<PendingUserSteer>>();
const progressNotesByThread = new Map<string, Array<UserProgressNote>>();
const idleWakeTimersByThread = new Map<string, ReturnType<typeof setTimeout>>();
const consumedSubagentKeysByThread = new Map<string, Set<string>>();

const MAX_CONSUMED_KEYS_PER_THREAD = 256;

function recordConsumedKey(parentThreadId: string, key: string): void {
  let set = consumedSubagentKeysByThread.get(parentThreadId);
  if (!set) {
    set = new Set<string>();
    consumedSubagentKeysByThread.set(parentThreadId, set);
  }
  set.add(key);
  if (set.size > MAX_CONSUMED_KEYS_PER_THREAD) {
    const oldest = set.values().next().value;
    if (oldest !== undefined) set.delete(oldest);
  }
}

function isSubagentUpdateConsumed(
  parentThreadId: string,
  entry: { readonly taskId: string; readonly childThreadId?: string; readonly runId?: string },
): boolean {
  const set = consumedSubagentKeysByThread.get(parentThreadId);
  if (!set || set.size === 0) return false;
  if (entry.runId) {
    if (set.has(`run:${entry.runId}`)) return true;
    if (entry.childThreadId && set.has(`thread-run:${entry.childThreadId}:${entry.runId}`)) {
      return true;
    }
  }
  return set.has(`task:${entry.taskId}`);
}

let idleWakeHandler: IdleSubagentWakeHandler | null = null;
let idleWakeGraceMs = DEFAULT_IDLE_WAKE_GRACE_MS;
let persistencePath: string | null = null;

function persistInbox(): void {
  if (!persistencePath) return;
  try {
    const dir = NodePath.dirname(persistencePath);
    NodeFS.mkdirSync(dir, { recursive: true });
    const tmpPath = `${persistencePath}.${process.pid}.${Math.random().toString(36).slice(2, 10)}.tmp`;
    const payload = JSON.stringify({
      version: 1,
      inboxByThread: Object.fromEntries(inboxByThread.entries()),
    });
    NodeFS.writeFileSync(tmpPath, payload, "utf8");
    NodeFS.renameSync(tmpPath, persistencePath);
  } catch {
    // Best-effort persistence; never break live inbox delivery on IO errors.
  }
}

/**
 * Enables best-effort atomic JSON persistence for queued subagent results and
 * steers so gateway restarts never lose pending async subagent updates.
 */
export function configureGeminiPiggybackPersistence(filePath: string | null): void {
  persistencePath = filePath?.trim() || null;
  if (!persistencePath) return;
  try {
    if (!NodeFS.existsSync(persistencePath)) return;
    const raw = JSON.parse(NodeFS.readFileSync(persistencePath, "utf8")) as {
      readonly inboxByThread?: Record<string, ReadonlyArray<InboxItem>>;
    };
    if (raw?.inboxByThread && typeof raw.inboxByThread === "object") {
      for (const [threadId, items] of Object.entries(raw.inboxByThread)) {
        if (!Array.isArray(items) || items.length === 0) continue;
        const existing = inboxByThread.get(threadId) ?? [];
        inboxByThread.set(threadId, [...existing, ...items]);
        if (!activeThreads.has(threadId) && items.some((i) => i.kind === "subagent")) {
          scheduleIdleWakeIfNeeded(threadId);
        }
      }
    }
  } catch {
    // Ignore corrupt snapshot; next mutation overwrites cleanly.
  }
}

export function setIdleSubagentWakeHandler(
  handler: IdleSubagentWakeHandler | null,
  options?: { readonly graceMs?: number },
): void {
  idleWakeHandler = handler;
  if (options?.graceMs !== undefined && options.graceMs >= 0) {
    idleWakeGraceMs = options.graceMs;
  }
  if (handler) {
    for (const threadId of inboxByThread.keys()) {
      scheduleIdleWakeIfNeeded(threadId);
    }
  }
}

export function cancelPendingIdleWake(threadId: string): void {
  const existing = idleWakeTimersByThread.get(threadId);
  if (existing !== undefined) {
    clearTimeout(existing);
    idleWakeTimersByThread.delete(threadId);
  }
}

export function formatStandaloneSubagentWakeText(
  items: ReadonlyArray<PendingSubagentUpdate>,
): string {
  const sections = items.map(
    (item) =>
      `### [Subagent Completed: ${item.title} (${item.taskId}) ? ${item.status}]\n${item.output}`,
  );
  return [
    "[T3-Mesh Async Subagent Update]",
    "The following background subagent(s) finished after your previous turn ended. Please review their results and continue handling the user's task.",
    "",
    sections.join("\n\n"),
  ].join("\n");
}

function popPendingSubagents(threadId: string): ReadonlyArray<PendingSubagentUpdate> {
  const items = inboxByThread.get(threadId);
  if (!items || items.length === 0) return [];
  const subagents: Array<PendingSubagentUpdate> = [];
  const remaining: Array<InboxItem> = [];
  for (const item of items) {
    if (item.kind === "subagent") {
      subagents.push(item);
    } else {
      remaining.push(item);
    }
  }
  if (remaining.length === 0) inboxByThread.delete(threadId);
  else inboxByThread.set(threadId, remaining);
  persistInbox();
  return subagents;
}

export function requeueSubagentResults(
  parentThreadId: string,
  items: ReadonlyArray<PendingSubagentUpdate>,
): void {
  if (items.length === 0) return;
  const list = inboxByThread.get(parentThreadId) ?? [];
  inboxByThread.set(parentThreadId, [...items, ...list]);
  persistInbox();
}

function scheduleIdleWakeIfNeeded(threadId: string): void {
  if (!idleWakeHandler) return;
  if (activeThreads.has(threadId)) return;
  const items = inboxByThread.get(threadId);
  if (!items || !items.some((item) => item.kind === "subagent")) return;

  cancelPendingIdleWake(threadId);
  const timer = setTimeout(() => {
    idleWakeTimersByThread.delete(threadId);
    // Branch 1 race guard: if the user started a new turn during the grace window,
    // keep results in inboxByThread for next MCP tool piggyback.
    if (activeThreads.has(threadId)) return;
    const handler = idleWakeHandler;
    if (!handler) return;
    const subagents = popPendingSubagents(threadId);
    if (subagents.length === 0) return;
    const promptText = formatStandaloneSubagentWakeText(subagents);
    try {
      handler({ threadId, items: subagents, promptText });
    } catch {
      requeueSubagentResults(threadId, subagents);
    }
  }, idleWakeGraceMs);
  if (typeof timer.unref === "function") timer.unref();
  idleWakeTimersByThread.set(threadId, timer);
}

export function registerActiveGeminiThread(threadId: string, projectId: string): void {
  cancelPendingIdleWake(threadId);
  activeThreads.set(threadId, { threadId, projectId, startedAt: Date.now() });
}

export function unregisterActiveGeminiThread(threadId: string): ReadonlyArray<PendingUserSteer> {
  activeThreads.delete(threadId);
  const items = inboxByThread.get(threadId) ?? [];
  const undeliveredSteers: Array<PendingUserSteer> = [];
  const remaining: Array<InboxItem> = [];
  for (const item of items) {
    if (item.kind === "steer") {
      undeliveredSteers.push(item);
    } else {
      remaining.push(item);
    }
  }
  if (remaining.length === 0) inboxByThread.delete(threadId);
  else inboxByThread.set(threadId, remaining);
  persistInbox();

  if (undeliveredSteers.length > 0) {
    const prev = returnedSteersByThread.get(threadId) ?? [];
    returnedSteersByThread.set(threadId, [...prev, ...undeliveredSteers]);
  }
  // If any subagent completed near the end of the turn and missed the last MCP tool call,
  // schedule an idle wake so its result is never stranded.
  if (remaining.some((item) => item.kind === "subagent")) {
    scheduleIdleWakeIfNeeded(threadId);
  }
  return undeliveredSteers;
}

export function enqueueSubagentResult(
  parentThreadId: string,
  entry: Omit<PendingSubagentUpdate, "kind" | "createdAt">,
): void {
  if (isSubagentUpdateConsumed(parentThreadId, entry)) {
    return;
  }
  const list = inboxByThread.get(parentThreadId) ?? [];
  // Deduplicate identical (taskId, runId) entries already queued in the inbox.
  const duplicate = list.some(
    (existing) =>
      existing.kind === "subagent" &&
      existing.taskId === entry.taskId &&
      (entry.runId === undefined || existing.runId === entry.runId),
  );
  if (duplicate) return;
  list.push({ ...entry, kind: "subagent", createdAt: Date.now() });
  inboxByThread.set(parentThreadId, list);
  persistInbox();
  if (!activeThreads.has(parentThreadId)) {
    scheduleIdleWakeIfNeeded(parentThreadId);
  }
}

/**
 * Marks a subagent's terminal output as already consumed by the parent thread
 * (e.g. via `t3_delegate_status` or `t3_thread_read`), purging any queued duplicate
 * from `inboxByThread`, cancelling idle wake timers if no unconsumed subagent updates
 * remain, and suppressing late watcher enqueues for the same run/task.
 */
export function acknowledgeConsumedSubagentResult(
  parentThreadId: string,
  input: {
    readonly taskIds?: ReadonlyArray<string>;
    readonly childThreadId?: string;
    readonly runId?: string;
  },
): number {
  const taskIdSet = new Set(
    (input.taskIds ?? []).map((id) => id.trim()).filter((id) => id.length > 0),
  );
  if (input.runId) {
    recordConsumedKey(parentThreadId, `run:${input.runId}`);
    if (input.childThreadId) {
      recordConsumedKey(parentThreadId, `thread-run:${input.childThreadId}:${input.runId}`);
    }
  } else {
    for (const taskId of taskIdSet) {
      recordConsumedKey(parentThreadId, `task:${taskId}`);
    }
  }

  const existing = inboxByThread.get(parentThreadId);
  if (!existing || existing.length === 0) return 0;
  let removed = 0;
  const remaining: Array<InboxItem> = [];
  for (const item of existing) {
    const matches =
      item.kind === "subagent" &&
      ((input.runId !== undefined && item.runId !== undefined && item.runId === input.runId) ||
        taskIdSet.has(item.taskId) ||
        (input.childThreadId !== undefined &&
          (item.childThreadId === input.childThreadId || item.taskId === input.childThreadId) &&
          (input.runId === undefined || item.runId === undefined || item.runId === input.runId)));
    if (matches) {
      removed += 1;
    } else {
      remaining.push(item);
    }
  }
  if (removed > 0) {
    if (remaining.length === 0) {
      inboxByThread.delete(parentThreadId);
    } else {
      inboxByThread.set(parentThreadId, remaining);
    }
    persistInbox();
  }
  if (!remaining.some((item) => item.kind === "subagent")) {
    cancelPendingIdleWake(parentThreadId);
  }
  return removed;
}

export function enqueueUserSteer(
  threadId: string,
  entry: Omit<PendingUserSteer, "kind" | "createdAt">,
): void {
  const list = inboxByThread.get(threadId) ?? [];
  list.push({ ...entry, kind: "steer", createdAt: Date.now() });
  inboxByThread.set(threadId, list);
  persistInbox();
}

export function recordUserProgressNote(threadId: string, message: string): UserProgressNote {
  const note: UserProgressNote = {
    id: `note-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
    threadId,
    message,
    createdAt: Date.now(),
  };
  const list = progressNotesByThread.get(threadId) ?? [];
  list.push(note);
  if (list.length > 50) list.shift();
  progressNotesByThread.set(threadId, list);
  return note;
}

export function popReturnedSteers(threadId: string): ReadonlyArray<PendingUserSteer> {
  const list = returnedSteersByThread.get(threadId) ?? [];
  returnedSteersByThread.delete(threadId);
  return list;
}

export function popProgressNotes(threadId: string): ReadonlyArray<UserProgressNote> {
  const list = progressNotesByThread.get(threadId) ?? [];
  progressNotesByThread.delete(threadId);
  return list;
}

export function getActiveGeminiThread(threadId: string): ActiveGeminiThread | undefined {
  return activeThreads.get(threadId);
}

function resolveTargetThreadId(payload: unknown): string | undefined {
  if (activeThreads.size === 0) return undefined;
  const obj =
    payload !== null && typeof payload === "object"
      ? (payload as Record<string, unknown>)
      : undefined;
  const rawTurnRefId =
    typeof obj?.turnRefId === "string" && obj.turnRefId.trim() ? obj.turnRefId.trim() : undefined;
  const rawParentThreadId =
    typeof obj?.parentThreadId === "string" && obj.parentThreadId.trim()
      ? obj.parentThreadId.trim()
      : undefined;
  const rawThreadId =
    typeof obj?.threadId === "string" && obj.threadId.trim() ? obj.threadId.trim() : undefined;
  if (rawParentThreadId && rawThreadId && rawParentThreadId !== rawThreadId) {
    return undefined;
  }
  const explicitThreadId = rawParentThreadId ?? rawThreadId;
  if (rawTurnRefId) {
    const binding = resolveGeminiTurnBinding(rawTurnRefId);
    if (!binding) return undefined;
    if (explicitThreadId && explicitThreadId !== binding.parentThreadId) {
      return undefined;
    }
    return activeThreads.has(binding.parentThreadId) ? binding.parentThreadId : undefined;
  }
  if (explicitThreadId && activeThreads.has(explicitThreadId)) {
    return explicitThreadId;
  }
  // Never guess a target thread by projectId or recency when explicit attribution is absent.
  return undefined;
}

export function resolveActiveGeminiThreadId(payload?: unknown): string | undefined {
  return resolveTargetThreadId(payload);
}

export function drainPiggybackTextForMcpCall(payload: unknown): string | null {
  const threadId = resolveTargetThreadId(payload);
  if (!threadId) return null;
  const items = inboxByThread.get(threadId);
  if (!items || items.length === 0) return null;
  cancelPendingIdleWake(threadId);
  inboxByThread.delete(threadId);
  persistInbox();

  const sections: Array<string> = [];
  for (const item of items) {
    if (item.kind === "subagent") {
      sections.push(
        `### [Subagent Completed: ${item.title} (${item.taskId}) ? ${item.status}]\n${item.output}`,
      );
    } else {
      const attachNote =
        item.attachmentPaths.length > 0
          ? `\n(User attached local files ? read by path if needed: ${item.attachmentPaths.join(", ")})`
          : "";
      sections.push(
        `### [User Steer (mid-turn message ? reply via t3_notify_user if helpful)]\n${item.text}${attachNote}`,
      );
    }
  }
  return `\n\n---\n[T3-Mesh Live Updates for thread ${threadId}]\n\n${sections.join("\n\n")}`;
}

/** Test-only reset helper. */
export function resetGeminiPiggybackStateForTests(): void {
  for (const timer of idleWakeTimersByThread.values()) clearTimeout(timer);
  idleWakeTimersByThread.clear();
  activeThreads.clear();
  inboxByThread.clear();
  returnedSteersByThread.clear();
  progressNotesByThread.clear();
  consumedSubagentKeysByThread.clear();
  idleWakeHandler = null;
  idleWakeGraceMs = DEFAULT_IDLE_WAKE_GRACE_MS;
  persistencePath = null;
}
