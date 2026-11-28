/**
 * Lightweight in-memory broadcast bus for live MCP tool activity.
 * Used by read-only SSE subscribers (e.g. external ACP bridges) to mirror
 * real MCP tool calls as native tool cards without DOM scraping.
 */

export interface McpActivityEvent {
  readonly seq: number;
  readonly callId: string;
  readonly timestamp: number;
  readonly clientLabel: string | null;
  readonly clientSessionId?: string | null;
  readonly toolName: string;
  readonly kind?: "execute" | "edit" | "read" | "other";
  readonly workspace: string | null;
  readonly taskId: string | null;
  readonly command: string | null;
  readonly paths?: ReadonlyArray<string>;
  readonly diffPreview?: string;
  readonly terminalSessionId?: string | null;
  readonly summary: string;
  readonly status: "in_progress" | "completed" | "failed";
  readonly durationMs?: number;
  readonly outputPreview?: string;
}

type Listener = (event: McpActivityEvent) => void;

const MAX_RECENT_EVENTS = 64;
const MAX_SUMMARY_CHARS = 180;
const MAX_OUTPUT_CHARS = 500;

let nextSeq = 1;
const recentEvents: Array<McpActivityEvent> = [];
const listeners = new Set<Listener>();

function truncate(text: string, max: number): string {
  const clean = text.replace(/\s+/g, " ").trim();
  return clean.length <= max ? clean : `${clean.slice(0, max - 1)}?`;
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function pickString(obj: Record<string, unknown> | undefined, ...keys: ReadonlyArray<string>): string | null {
  if (!obj) return null;
  for (const key of keys) {
    const val = obj[key];
    if (typeof val === "string" && val.trim().length > 0) return val.trim();
  }
  return null;
}

function extractPatchPaths(patchText: string): ReadonlyArray<string> {
  const paths: Array<string> = [];
  const re = /^\*\*\* (?:Add|Update|Delete) File:\s*(.+)$/gm;
  let match: RegExpExecArray | null;
  while ((match = re.exec(patchText)) !== null) {
    const p = match[1]?.trim();
    if (p && !paths.includes(p)) paths.push(p);
  }
  return paths;
}

function extractTerminalSessionIdFromArgs(
  obj: Record<string, unknown> | undefined,
  nestedArgs: Record<string, unknown> | undefined,
): string | null {
  const raw = nestedArgs?.session_id ?? obj?.session_id;
  if (typeof raw === "number" && Number.isFinite(raw)) return String(raw);
  if (typeof raw === "string" && raw.trim().length > 0) return raw.trim();
  return null;
}

export function extractMcpCallMetadata(
  toolName: string,
  payload: unknown,
): {
  readonly kind: "execute" | "edit" | "read" | "other";
  readonly workspace: string | null;
  readonly taskId: string | null;
  readonly command: string | null;
  readonly paths?: ReadonlyArray<string>;
  readonly diffPreview?: string;
  readonly terminalSessionId?: string | null;
  readonly summary: string;
} {
  const obj = asRecord(payload);
  const nestedArgs = asRecord(obj?.arguments);
  const workspace = pickString(obj, "workspace", "projectId");
  const taskId = pickString(obj, "t3TaskId", "turnRefId", "taskId");

  if (toolName === "apply_patch") {
    const rawPatch =
      typeof obj?.arguments === "string"
        ? obj.arguments
        : pickString(nestedArgs, "patch", "input") ?? pickString(obj, "patch", "input") ?? "";
    const paths = extractPatchPaths(rawPatch);
    return {
      kind: "edit",
      workspace,
      taskId,
      command: null,
      ...(paths.length > 0 ? { paths } : {}),
      ...(rawPatch ? { diffPreview: rawPatch.slice(0, 2_000) } : {}),
      summary:
        paths.length > 0
          ? truncate(paths.join(", "), MAX_SUMMARY_CHARS)
          : workspace
            ? `apply_patch (${workspace})`
            : "apply_patch",
    };
  }

  if (toolName === "write_stdin") {
    const terminalSessionId = extractTerminalSessionIdFromArgs(obj, nestedArgs);
    return {
      kind: "execute",
      workspace,
      taskId,
      command: null,
      terminalSessionId,
      summary: terminalSessionId ? `terminal #${terminalSessionId}` : "write_stdin",
    };
  }

  const cmd =
    pickString(nestedArgs, "cmd", "command") ??
    pickString(obj, "cmd", "command");
  if (cmd) {
    return {
      kind: "execute",
      workspace,
      taskId,
      command: cmd.slice(0, 400),
      summary: truncate(cmd, MAX_SUMMARY_CHARS),
    };
  }

  const targetPath =
    pickString(obj, "relativePath", "path") ??
    pickString(nestedArgs, "path", "relativePath");
  if (targetPath) {
    const isReadTool =
      toolName === "t3_workspace_read_file" ||
      toolName === "view_image" ||
      toolName.endsWith("_read_file");
    return {
      kind: isReadTool ? "read" : "other",
      workspace,
      taskId,
      command: null,
      paths: [targetPath],
      summary: truncate(workspace ? `${workspace}: ${targetPath}` : targetPath, MAX_SUMMARY_CHARS),
    };
  }

  const descriptor =
    pickString(obj, "title", "query", "message", "task", "threadId", "name") ??
    pickString(nestedArgs, "title", "query", "message", "task");
  if (descriptor) {
    return {
      kind: "other",
      workspace,
      taskId,
      command: null,
      summary: truncate(descriptor, MAX_SUMMARY_CHARS),
    };
  }

  return {
    kind: "other",
    workspace,
    taskId,
    command: null,
    summary: workspace ? `${toolName} (${workspace})` : toolName,
  };
}

export function extractMcpOutputPreview(result: unknown): {
  readonly isError: boolean;
  readonly preview: string | undefined;
  readonly terminalSessionId?: string | null;
} {
  const obj = asRecord(result);
  const isError = obj?.isError === true;
  const content = obj?.content;
  if (Array.isArray(content)) {
    const texts: Array<string> = [];
    for (const block of content) {
      const rec = asRecord(block);
      if (rec?.type === "text" && typeof rec.text === "string" && rec.text.trim()) {
        texts.push(rec.text.trim());
      }
    }
    if (texts.length > 0) {
      const joined = texts.join(" ");
      const sessionMatch = /session ID (\d+)/i.exec(joined);
      return {
        isError,
        preview: truncate(joined, MAX_OUTPUT_CHARS),
        ...(sessionMatch?.[1] ? { terminalSessionId: sessionMatch[1] } : {}),
      };
    }
  }
  return { isError, preview: undefined };
}

export function publishMcpActivity(
  event: Omit<McpActivityEvent, "seq" | "timestamp">,
): McpActivityEvent {
  const full: McpActivityEvent = {
    ...event,
    seq: nextSeq++,
    timestamp: Date.now(),
  };
  recentEvents.push(full);
  if (recentEvents.length > MAX_RECENT_EVENTS) {
    recentEvents.shift();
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

export function subscribeMcpActivity(listener: Listener): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export function getRecentMcpActivity(sinceSeq = 0): ReadonlyArray<McpActivityEvent> {
  return recentEvents.filter((event) => event.seq > sinceSeq);
}
