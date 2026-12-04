// @effect-diagnostics globalDate:off
// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { afterEach, describe, expect, it, vi } from "@effect/vitest";
import {
  acknowledgeConsumedSubagentResult,
  configureGeminiPiggybackPersistence,
  drainPiggybackTextForMcpCall,
  enqueueSubagentResult,
  enqueueUserSteer,
  registerActiveGeminiThread,
  requeueSubagentResults,
  resetGeminiPiggybackStateForTests,
  setIdleSubagentWakeHandler,
  unregisterActiveGeminiThread,
} from "./GeminiPiggybackInbox.ts";

describe("GeminiPiggybackInbox idle auto-wake & piggyback state machine", () => {
  afterEach(() => {
    resetGeminiPiggybackStateForTests();
    vi.useRealTimers();
  });

  it("Branch 1: piggybacks onto next MCP tool call when parent is active (no idle wake)", () => {
    vi.useFakeTimers();
    const wakeSpy = vi.fn();
    setIdleSubagentWakeHandler(wakeSpy, { graceMs: 100 });

    registerActiveGeminiThread("thread-1", "proj-1");
    enqueueSubagentResult("thread-1", {
      taskId: "sub-1",
      title: "Audit code",
      status: "completed",
      output: "All good",
    });

    vi.advanceTimersByTime(500);
    expect(wakeSpy).not.toHaveBeenCalled();

    const piggyback = drainPiggybackTextForMcpCall({ threadId: "thread-1" });
    expect(piggyback).toContain("[Subagent Completed: Audit code (sub-1) ? completed]");
    expect(piggyback).toContain("All good");
    expect(drainPiggybackTextForMcpCall({ threadId: "thread-1" })).toBeNull();
  });

  it("Branch 1b: user starts next turn before subagent finishes -> piggybacks cleanly, no wake", () => {
    vi.useFakeTimers();
    const wakeSpy = vi.fn();
    setIdleSubagentWakeHandler(wakeSpy, { graceMs: 100 });

    registerActiveGeminiThread("thread-1", "proj-1");
    unregisterActiveGeminiThread("thread-1");
    // User sends next turn before subagent finishes
    registerActiveGeminiThread("thread-1", "proj-1");

    enqueueSubagentResult("thread-1", {
      taskId: "sub-2",
      title: "Run benchmark",
      status: "completed",
      output: "120ms",
    });

    vi.advanceTimersByTime(500);
    expect(wakeSpy).not.toHaveBeenCalled();
    expect(drainPiggybackTextForMcpCall({ threadId: "thread-1" })).toContain("120ms");
  });

  it("Branch 1c: user sends next turn during grace window -> cancels wake, zero duplicate delivery", () => {
    vi.useFakeTimers();
    const wakeSpy = vi.fn();
    setIdleSubagentWakeHandler(wakeSpy, { graceMs: 200 });

    registerActiveGeminiThread("thread-1", "proj-1");
    unregisterActiveGeminiThread("thread-1");

    enqueueSubagentResult("thread-1", {
      taskId: "sub-3",
      title: "Late finish",
      status: "completed",
      output: "Done",
    });

    vi.advanceTimersByTime(100);
    expect(wakeSpy).not.toHaveBeenCalled();

    // User sends a new message during grace window
    registerActiveGeminiThread("thread-1", "proj-1");
    vi.advanceTimersByTime(500);
    expect(wakeSpy).not.toHaveBeenCalled();

    const piggyback = drainPiggybackTextForMcpCall({ threadId: "thread-1" });
    expect(piggyback).toContain("Late finish");
  });

  it("Branch 2: parent is idle -> coalesces concurrent subagents and triggers standalone wake", () => {
    vi.useFakeTimers();
    const wakeSpy = vi.fn();
    setIdleSubagentWakeHandler(wakeSpy, { graceMs: 150 });

    registerActiveGeminiThread("thread-1", "proj-1");
    unregisterActiveGeminiThread("thread-1");

    enqueueSubagentResult("thread-1", {
      taskId: "sub-a",
      title: "Task A",
      status: "completed",
      output: "Result A",
    });
    vi.advanceTimersByTime(50);
    enqueueSubagentResult("thread-1", {
      taskId: "sub-b",
      title: "Task B",
      status: "completed",
      output: "Result B",
    });

    vi.advanceTimersByTime(100);
    expect(wakeSpy).not.toHaveBeenCalled();

    vi.advanceTimersByTime(60);
    expect(wakeSpy).toHaveBeenCalledTimes(1);
    const arg = wakeSpy.mock.calls[0]?.[0];
    expect(arg.threadId).toBe("thread-1");
    expect(arg.items).toHaveLength(2);
    expect(arg.promptText).toContain("Task A");
    expect(arg.promptText).toContain("Task B");
    expect(arg.promptText).toContain("[T3-Mesh Async Subagent Update]");
  });

  it("Branch 2b: subagent finished right before turn ended (missed last MCP call) -> wakes on idle while returning steers", () => {
    vi.useFakeTimers();
    const wakeSpy = vi.fn();
    setIdleSubagentWakeHandler(wakeSpy, { graceMs: 100 });

    registerActiveGeminiThread("thread-1", "proj-1");
    enqueueUserSteer("thread-1", {
      messageId: "m-1",
      text: "also check X",
      attachmentPaths: [],
    });
    enqueueSubagentResult("thread-1", {
      taskId: "sub-late",
      title: "Missed tool window",
      status: "completed",
      output: "Final summary",
    });

    const returnedSteers = unregisterActiveGeminiThread("thread-1");
    expect(returnedSteers).toHaveLength(1);
    expect(returnedSteers[0]?.text).toBe("also check X");

    vi.advanceTimersByTime(120);
    expect(wakeSpy).toHaveBeenCalledTimes(1);
    expect(wakeSpy.mock.calls[0]?.[0]?.promptText).toContain("Missed tool window");
  });

  it("purges queued subagent result, cancels idle wake, and suppresses late watcher duplicates when parent already consumed output", () => {
    vi.useFakeTimers();
    const wakeSpy = vi.fn();
    setIdleSubagentWakeHandler(wakeSpy, { graceMs: 100 });

    enqueueSubagentResult("thread-parent", {
      taskId: "node:delegated-task:1",
      title: "Audit",
      status: "completed",
      output: "Done",
      childThreadId: "thread:delegated-task:1",
      runId: "run-child-1",
    });

    const removed = acknowledgeConsumedSubagentResult("thread-parent", {
      taskIds: ["node:delegated-task:1", "thread:delegated-task:1"],
      childThreadId: "thread:delegated-task:1",
      runId: "run-child-1",
    });
    expect(removed).toBe(1);

    enqueueSubagentResult("thread-parent", {
      taskId: "node:delegated-task:1",
      title: "Audit",
      status: "completed",
      output: "Done",
      childThreadId: "thread:delegated-task:1",
      runId: "run-child-1",
    });

    vi.advanceTimersByTime(500);
    expect(wakeSpy).not.toHaveBeenCalled();

    enqueueSubagentResult("thread-parent", {
      taskId: "node:delegated-task:1",
      title: "Audit round 2",
      status: "completed",
      output: "Round 2 done",
      childThreadId: "thread:delegated-task:1",
      runId: "run-child-2",
    });
    vi.advanceTimersByTime(150);
    expect(wakeSpy).toHaveBeenCalledTimes(1);
    expect(wakeSpy.mock.calls[0]?.[0]?.promptText).toContain("Round 2 done");
  });

  it("requeues subagent items cleanly if wake handler defers or fails", () => {
    registerActiveGeminiThread("thread-1", "proj-1");
    requeueSubagentResults("thread-1", [
      {
        kind: "subagent",
        taskId: "sub-rq",
        title: "Requeued",
        status: "completed",
        output: "Preserved",
        createdAt: Date.now(),
      },
    ]);
    expect(drainPiggybackTextForMcpCall({ threadId: "thread-1" })).toContain("Preserved");
  });

  it("persists queued subagent results across simulated gateway restarts", async () => {
    const dir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-piggyback-"));
    const file = NodePath.join(dir, "piggyback-inbox.json");
    try {
      configureGeminiPiggybackPersistence(file);
      registerActiveGeminiThread("thread-persist", "proj-1");
      enqueueSubagentResult("thread-persist", {
        taskId: "sub-persist",
        title: "Persisted audit",
        status: "completed",
        output: "Survived restart",
      });

      // Simulate restart
      resetGeminiPiggybackStateForTests();
      registerActiveGeminiThread("thread-persist", "proj-1");
      configureGeminiPiggybackPersistence(file);

      const drained = drainPiggybackTextForMcpCall({ threadId: "thread-persist" });
      expect(drained).toContain("Survived restart");
      expect(drained).toContain("sub-persist");
    } finally {
      resetGeminiPiggybackStateForTests();
      await NodeFSP.rm(dir, { recursive: true, force: true });
    }
  });

  it("wakes idle thread when persisted inbox is hydrated before wake handler registration", async () => {
    vi.useFakeTimers();
    const dir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-piggyback-wake-"));
    const file = NodePath.join(dir, "piggyback-inbox.json");
    try {
      configureGeminiPiggybackPersistence(file);
      enqueueSubagentResult("thread-idle-persist", {
        taskId: "sub-wake",
        title: "Persisted idle wake",
        status: "completed",
        output: "Woke after restart",
      });

      // Simulate restart: hydrate BEFORE registering wake handler
      resetGeminiPiggybackStateForTests();
      configureGeminiPiggybackPersistence(file);

      const wakeSpy = vi.fn();
      setIdleSubagentWakeHandler(wakeSpy, { graceMs: 100 });
      vi.advanceTimersByTime(150);

      expect(wakeSpy).toHaveBeenCalledTimes(1);
      expect(wakeSpy.mock.calls[0]?.[0]?.threadId).toBe("thread-idle-persist");
      expect(wakeSpy.mock.calls[0]?.[0]?.promptText).toContain("Woke after restart");
    } finally {
      resetGeminiPiggybackStateForTests();
      await NodeFSP.rm(dir, { recursive: true, force: true });
    }
  });
});
