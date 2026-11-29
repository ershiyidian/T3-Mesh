import { describe, expect, it } from "@effect/vitest";
import {
  extractMcpCallMetadata,
  extractMcpOutputPreview,
  getRecentMcpActivity,
  publishMcpActivity,
  subscribeMcpActivity,
  type McpActivityEvent,
} from "./McpActivityBus.ts";

describe("McpActivityBus", () => {
  it("extracts command, path, workspace, and taskId metadata", () => {
    const cmdMeta = extractMcpCallMetadata("exec_command", {
      workspace: "laptop/T3-Mesh",
      t3TaskId: "task-123",
      arguments: { cmd: "git status --short" },
    });
    expect(cmdMeta.workspace).toBe("laptop/T3-Mesh");
    expect(cmdMeta.taskId).toBe("task-123");
    expect(cmdMeta.command).toBe("git status --short");
    expect(cmdMeta.summary).toBe("git status --short");

    const fileMeta = extractMcpCallMetadata("t3_workspace_read_file", {
      workspace: "laptop/T3-Mesh",
      relativePath: "apps/server/src/http.ts",
    });
    expect(fileMeta.command).toBeNull();
    expect(fileMeta.summary).toBe("laptop/T3-Mesh: apps/server/src/http.ts");
  });

  it("extracts and truncates tool output previews", () => {
    const ok = extractMcpOutputPreview({
      isError: false,
      content: [{ type: "text", text: "a".repeat(600) }],
    });
    expect(ok.isError).toBe(false);
    expect(ok.preview?.length).toBe(500);
    expect(ok.preview?.endsWith("?")).toBe(true);

    const err = extractMcpOutputPreview({
      isError: true,
      content: [{ type: "text", text: "boom" }],
    });
    expect(err).toEqual({ isError: true, preview: "boom" });
  });

  it("broadcasts events to subscribers and isolates subscriber errors", () => {
    const received: Array<McpActivityEvent> = [];
    const unsubBad = subscribeMcpActivity(() => {
      throw new Error("subscriber failure");
    });
    const unsubGood = subscribeMcpActivity((evt) => {
      received.push(evt);
    });
    try {
      const emitted = publishMcpActivity({
        callId: "call-1",
        clientLabel: "Google",
        toolName: "exec_command",
        workspace: "laptop/T3-Mesh",
        taskId: "t-1",
        command: "echo hi",
        summary: "echo hi",
        status: "in_progress",
      });
      expect(received).toHaveLength(1);
      expect(received[0]?.seq).toBe(emitted.seq);
      expect(getRecentMcpActivity(emitted.seq - 1).some((e) => e.callId === "call-1")).toBe(true);
    } finally {
      unsubBad();
      unsubGood();
    }
  });
});
