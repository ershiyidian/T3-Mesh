import {
  appendMcpActivityEvent,
  readMcpActivityAfter,
  subscribeMcpActivityWithReplay,
  type McpActivityEventV1,
  type McpActivityMediaRef,
} from "./McpActivityIngress.ts";

/**
 * Broadcast & metadata extraction facade over durable McpActivityIngress.
 * Preserves backwards-compatible API while backing all activity with monotonic
 * persisted sequence numbers and Last-Event-ID replay.
 */

export type McpActivityEvent = McpActivityEventV1;

type Listener = (event: McpActivityEvent) => void;

const MAX_SUMMARY_CHARS = 180;
const MAX_OUTPUT_CHARS = 500;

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
  readonly taskIdConflict: boolean;
  readonly command: string | null;
  readonly paths?: ReadonlyArray<string>;
  readonly diffPreview?: string;
  readonly terminalSessionId?: string | null;
  readonly summary: string;
} {
  const obj = asRecord(payload);
  const nestedArgs = asRecord(obj?.arguments);
  const workspace = pickString(obj, "workspace", "projectId");
  const topLevelTaskId = pickString(obj, "t3TaskId", "turnRefId", "taskId");
  const nestedTaskId = pickString(nestedArgs, "t3TaskId", "turnRefId", "taskId");
  const taskIdConflict = Boolean(
    topLevelTaskId && nestedTaskId && topLevelTaskId !== nestedTaskId,
  );
  const taskId = taskIdConflict ? null : (topLevelTaskId ?? nestedTaskId);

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
      taskIdConflict,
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
      taskIdConflict,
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
      taskIdConflict,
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
      taskIdConflict,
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
      taskIdConflict,
      command: null,
      summary: truncate(descriptor, MAX_SUMMARY_CHARS),
    };
  }

  return {
    kind: "other",
    workspace,
    taskId,
    taskIdConflict,
    command: null,
    summary: workspace ? `${toolName} (${workspace})` : toolName,
  };
}

function extractMeshMediaRef(candidate: unknown): McpActivityMediaRef | undefined {
  const rec = asRecord(candidate);
  if (!rec) return undefined;
  if (
    typeof rec.mediaId === "string" &&
    typeof rec.ownerEnvironmentId === "string" &&
    typeof rec.mimeType === "string" &&
    typeof rec.byteLength === "number" &&
    typeof rec.url === "string" &&
    typeof rec.originalPath === "string"
  ) {
    return {
      mediaId: rec.mediaId,
      ownerEnvironmentId: rec.ownerEnvironmentId,
      mimeType: rec.mimeType,
      byteLength: rec.byteLength,
      ...(typeof rec.fileName === "string" && rec.fileName.length > 0
        ? { fileName: rec.fileName }
        : {}),
      url: rec.url,
      originalPath: rec.originalPath,
    };
  }
  return undefined;
}

export function extractMcpOutputPreview(result: unknown): {
  readonly isError: boolean;
  readonly preview: string | undefined;
  readonly terminalSessionId?: string | null;
  readonly mediaRef?: McpActivityMediaRef;
} {
  const obj = asRecord(result);
  const isError = obj?.isError === true;
  const structured = asRecord(obj?.structuredContent);
  let mediaRef = extractMeshMediaRef(structured?.meshMedia);
  const content = obj?.content;
  if (Array.isArray(content)) {
    const texts: Array<string> = [];
    for (const block of content) {
      const rec = asRecord(block);
      if (rec?.type === "text" && typeof rec.text === "string" && rec.text.trim()) {
        texts.push(rec.text.trim());
        if (!mediaRef && rec.text.includes("\"meshMedia\"")) {
          try {
            const parsed = JSON.parse(rec.text) as Record<string, unknown>;
            mediaRef = extractMeshMediaRef(parsed?.meshMedia);
          } catch {
            // Ignore non-JSON text blocks.
          }
        }
      }
    }
    if (texts.length > 0) {
      const joined = texts.join(" ");
      const sessionMatch = /session ID (\d+)/i.exec(joined);
      return {
        isError,
        preview: truncate(joined, MAX_OUTPUT_CHARS),
        ...(sessionMatch?.[1] ? { terminalSessionId: sessionMatch[1] } : {}),
        ...(mediaRef ? { mediaRef } : {}),
      };
    }
  }
  return { isError, preview: undefined, ...(mediaRef ? { mediaRef } : {}) };
}

export function publishMcpActivity(
  event: Omit<McpActivityEvent, "schemaVersion" | "eventId" | "seq" | "timestamp">,
): McpActivityEvent {
  return appendMcpActivityEvent(event);
}

export function subscribeMcpActivity(listener: Listener): () => void {
  return subscribeMcpActivityWithReplay({}, listener);
}

export function getRecentMcpActivity(sinceSeq = 0): ReadonlyArray<McpActivityEvent> {
  return readMcpActivityAfter(sinceSeq);
}
