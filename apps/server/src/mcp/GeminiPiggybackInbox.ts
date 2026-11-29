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

let idleWakeHandler: IdleSubagentWakeHandler | null = null;
let idleWakeGraceMs = DEFAULT_IDLE_WAKE_GRACE_MS;

export function setIdleSubagentWakeHandler(
  handler: IdleSubagentWakeHandler | null,
  options?: { readonly graceMs?: number },
): void {
  idleWakeHandler = handler;
  if (options?.graceMs !== undefined && options.graceMs >= 0) {
    idleWakeGraceMs = options.graceMs;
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
  return subagents;
}

export function requeueSubagentResults(
  parentThreadId: string,
  items: ReadonlyArray<PendingSubagentUpdate>,
): void {
  if (items.length === 0) return;
  const list = inboxByThread.get(parentThreadId) ?? [];
  inboxByThread.set(parentThreadId, [...items, ...list]);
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
  const list = inboxByThread.get(parentThreadId) ?? [];
  list.push({ ...entry, kind: "subagent", createdAt: Date.now() });
  inboxByThread.set(parentThreadId, list);
  if (!activeThreads.has(parentThreadId)) {
    scheduleIdleWakeIfNeeded(parentThreadId);
  }
}

export function enqueueUserSteer(
  threadId: string,
  entry: Omit<PendingUserSteer, "kind" | "createdAt">,
): void {
  const list = inboxByThread.get(threadId) ?? [];
  list.push({ ...entry, kind: "steer", createdAt: Date.now() });
  inboxByThread.set(threadId, list);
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
  const explicitThreadId =
    (typeof obj?.parentThreadId === "string" && obj.parentThreadId) ||
    (typeof obj?.threadId === "string" && obj.threadId) ||
    undefined;
  if (explicitThreadId && activeThreads.has(explicitThreadId)) {
    return explicitThreadId;
  }
  const projectId = typeof obj?.projectId === "string" ? obj.projectId : undefined;
  if (projectId) {
    const matched = [...activeThreads.values()].filter((t) => t.projectId === projectId);
    if (matched.length === 1) return matched[0]!.threadId;
    if (matched.length > 1) return matched.at(-1)!.threadId;
  }
  if (activeThreads.size === 1) {
    return activeThreads.keys().next().value;
  }
  return [...activeThreads.values()].at(-1)?.threadId;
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
  idleWakeHandler = null;
  idleWakeGraceMs = DEFAULT_IDLE_WAKE_GRACE_MS;
}
