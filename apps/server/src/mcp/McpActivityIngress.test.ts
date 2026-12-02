// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { afterEach, describe, expect, it } from "vite-plus/test";
import {
  GeminiTurnBindingConflictError,
  registerGeminiTurnBinding,
  resetGeminiTurnBindingsForTests,
  resolveGeminiTurnBinding,
  unregisterGeminiTurnBinding,
} from "./GeminiTurnBindings.ts";
import {
  buildLocalClusterFieldSyncState,
  mergeClusterFieldSyncState,
} from "../mesh/ClusterConfigSync.ts";
import { extractMcpCallMetadata, publishMcpActivity } from "./McpActivityBus.ts";
import {
  bindMcpSessionLease,
  configureMcpActivityPersistence,
  listUnassignedMcpAudit,
  readMcpActivityAfter,
  recordUnassignedMcpAudit,
  resetMcpActivityIngressForTests,
  resolveMcpSessionLease,
  subscribeMcpActivityWithReplay,
} from "./McpActivityIngress.ts";

describe("McpActivityIngress (Phase 0/1A durable log, replay & session lease)", () => {
  afterEach(() => {
    resetMcpActivityIngressForTests();
    resetGeminiTurnBindingsForTests();
  });

  it("persists events to NDJSON and recovers monotonic seq across restarts", () => {
    const tmpDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-mcp-ingress-"));
    const logFile = NodePath.join(tmpDir, "mcp-activity-log.ndjson");
    try {
      configureMcpActivityPersistence(logFile);
      const e1 = publishMcpActivity({
        callId: "call-1",
        clientLabel: "Google",
        toolName: "exec_command",
        kind: "execute",
        workspace: "laptop/T3-Mesh",
        taskId: "task-A",
        command: "echo hi",
        summary: "echo hi",
        status: "in_progress",
      });
      const e2 = publishMcpActivity({
        callId: "call-1",
        clientLabel: "Google",
        toolName: "exec_command",
        kind: "execute",
        workspace: "laptop/T3-Mesh",
        taskId: "task-A",
        command: "echo hi",
        summary: "echo hi",
        status: "completed",
      });
      expect(e1.seq).toBe(1);
      expect(e2.seq).toBe(2);

      // Simulate server restart
      resetMcpActivityIngressForTests();
      configureMcpActivityPersistence(logFile);
      const replayed = readMcpActivityAfter(0, { taskId: "task-A", strictTaskId: true });
      expect(replayed.map((e) => e.seq)).toEqual([1, 2]);

      const e3 = publishMcpActivity({
        callId: "call-2",
        clientLabel: "Google",
        toolName: "t3_workspace_read_file",
        kind: "read",
        workspace: "laptop/T3-Mesh",
        taskId: "task-A",
        command: null,
        summary: "README.md",
        status: "completed",
      });
      expect(e3.seq).toBe(3);
    } finally {
      NodeFS.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("replays pre-subscribe events via afterSeq and transitions gap-free to live events", () => {
    const e1 = publishMcpActivity({
      callId: "c1",
      clientLabel: "Google",
      toolName: "exec_command",
      workspace: "s1/ViCoR",
      taskId: "turn-1",
      command: "ls",
      summary: "ls",
      status: "in_progress",
    });
    const e2 = publishMcpActivity({
      callId: "c1",
      clientLabel: "Google",
      toolName: "exec_command",
      workspace: "s1/ViCoR",
      taskId: "turn-1",
      command: "ls",
      summary: "ls",
      status: "completed",
    });
    // Unrelated turn event must be filtered out
    publishMcpActivity({
      callId: "c-other",
      clientLabel: "Google",
      toolName: "exec_command",
      workspace: "s1/ViCoR",
      taskId: "turn-2",
      command: "pwd",
      summary: "pwd",
      status: "completed",
    });

    const seen: Array<number> = [];
    const unsub = subscribeMcpActivityWithReplay(
      {
        afterSeq: 0,
        filter: { clientLabel: "Google", taskId: "turn-1", strictTaskId: true },
      },
      (ev) => seen.push(ev.seq),
    );
    const e4 = publishMcpActivity({
      callId: "c2",
      clientLabel: "Google",
      toolName: "exec_command",
      workspace: "s1/ViCoR",
      taskId: "turn-1",
      command: "uname -a",
      summary: "uname -a",
      status: "completed",
    });
    unsub();

    expect(seen).toEqual([e1.seq, e2.seq, e4.seq]);
  });

  it("extracts both top-level and nested arguments.t3TaskId and flags conflicts", () => {
    const topOnly = extractMcpCallMetadata("exec_command", {
      t3TaskId: "turn-top",
      arguments: { cmd: "echo 1" },
    });
    expect(topOnly.taskId).toBe("turn-top");
    expect(topOnly.taskIdConflict).toBe(false);

    const nestedOnly = extractMcpCallMetadata("exec_command", {
      arguments: { cmd: "echo 2", t3TaskId: "turn-nested" },
    });
    expect(nestedOnly.taskId).toBe("turn-nested");
    expect(nestedOnly.taskIdConflict).toBe(false);

    const conflict = extractMcpCallMetadata("exec_command", {
      t3TaskId: "turn-A",
      arguments: { cmd: "echo 3", t3TaskId: "turn-B" },
    });
    expect(conflict.taskId).toBeNull();
    expect(conflict.taskIdConflict).toBe(true);
  });

  it("resolves mcpSessionId lease only when uniquely bound to one active turn and clears on unregister", () => {
    registerGeminiTurnBinding({ turnRefId: "turn-1", parentThreadId: "thread-1" });
    bindMcpSessionLease("mcp-sess-1", "turn-1");
    expect(
      resolveMcpSessionLease("mcp-sess-1", (id) => resolveGeminiTurnBinding(id) !== undefined),
    ).toEqual({ status: "matched", turnRefId: "turn-1" });

    // Adding a second concurrent active turn on the same session makes it ambiguous
    registerGeminiTurnBinding({ turnRefId: "turn-2", parentThreadId: "thread-2" });
    bindMcpSessionLease("mcp-sess-1", "turn-2");
    expect(
      resolveMcpSessionLease("mcp-sess-1", (id) => resolveGeminiTurnBinding(id) !== undefined),
    ).toEqual({ status: "ambiguous", candidateCount: 2 });

    // Unregistering turn-2 restores unambiguous resolution to turn-1
    unregisterGeminiTurnBinding("turn-2");
    expect(
      resolveMcpSessionLease("mcp-sess-1", (id) => resolveGeminiTurnBinding(id) !== undefined),
    ).toEqual({ status: "matched", turnRefId: "turn-1" });

    // Unregistering turn-1 clears the lease completely
    unregisterGeminiTurnBinding("turn-1");
    expect(
      resolveMcpSessionLease("mcp-sess-1", (id) => resolveGeminiTurnBinding(id) !== undefined),
    ).toEqual({ status: "missing" });
  });

  it("records unassigned MCP audit entries for diagnostics", () => {
    const audit = recordUnassignedMcpAudit({
      clientLabel: "Google",
      clientSessionId: "sess-x",
      toolName: "exec_command",
      rawTaskId: null,
      reason: "missing_task_id",
      workspace: "s1/ViCoR",
    });
    expect(audit.eventId).toBeTruthy();
    expect(listUnassignedMcpAudit(5).some((a) => a.eventId === audit.eventId)).toBe(true);
  });

  it("resyncs from 0 when client afterSeq cursor is ahead of current log sequence (post-reset)", () => {
    const e1 = publishMcpActivity({
      callId: "c-reset-1",
      clientLabel: "Google",
      toolName: "exec_command",
      workspace: "s1/ViCoR",
      taskId: "turn-reset",
      command: "echo ok",
      summary: "echo ok",
      status: "completed",
    });
    const seen: Array<number> = [];
    const unsub = subscribeMcpActivityWithReplay(
      {
        afterSeq: 5002,
        filter: { clientLabel: "Google", taskId: "turn-reset", strictTaskId: true },
      },
      (ev) => seen.push(ev.seq),
    );
    const e2 = publishMcpActivity({
      callId: "c-reset-2",
      clientLabel: "Google",
      toolName: "exec_command",
      workspace: "s1/ViCoR",
      taskId: "turn-reset",
      command: "echo ok2",
      summary: "echo ok2",
      status: "completed",
    });
    unsub();
    expect(seen).toEqual([e1.seq, e2.seq]);
  });

  it("rejects late renewOnly renewal after a turn binding was unregistered", () => {
    registerGeminiTurnBinding({ turnRefId: "turn-late", parentThreadId: "thread-late" });
    expect(unregisterGeminiTurnBinding("turn-late")).toBe(true);
    expect(() =>
      registerGeminiTurnBinding({
        turnRefId: "turn-late",
        parentThreadId: "thread-late",
        renewOnly: true,
      }),
    ).toThrow(GeminiTurnBindingConflictError);
    expect(resolveGeminiTurnBinding("turn-late")).toBeUndefined();
  });

  it("advances Lamport rev clocks across consecutive ClusterConfigSync updates", () => {
    const s1 = buildLocalClusterFieldSyncState({
      clusterId: "cluster-1",
      environmentId: "env-1" as any,
      globalSystemPrompt: "v1",
    });
    const s2 = buildLocalClusterFieldSyncState({
      clusterId: "cluster-1",
      environmentId: "env-1" as any,
      globalSystemPrompt: "v2",
    });
    const merged = mergeClusterFieldSyncState(s1, s2);
    expect(merged.changedFields).toEqual(["globalSystemPrompt"]);
    expect(merged.next.fields.globalSystemPrompt?.value).toBe("v2");
  });
});
