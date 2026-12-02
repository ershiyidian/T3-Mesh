// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { describe, expect, it } from "vite-plus/test";
import {
  configureGeminiTurnBindingsPersistence,
  listActiveGeminiTurnBindings,
  GeminiTurnBindingConflictError,
  registerGeminiTurnBinding,
  resetGeminiTurnBindingsForTests,
  resolveGeminiTurnBinding,
  unregisterGeminiTurnBinding,
  usesExternalMcpTurnChannel,
} from "./GeminiTurnBindings.ts";

describe("GeminiTurnBindings", () => {
  it("registers, resolves explicitly, never falls back when turnRefId is omitted, and unregisters cleanly", () => {
    // Clean slate
    for (const b of listActiveGeminiTurnBindings()) {
      unregisterGeminiTurnBinding(b.turnRefId);
    }

    registerGeminiTurnBinding({
      turnRefId: "turn-a",
      parentThreadId: "thread-a",
      ownerEnvironmentId: "env-laptop",
    });
    expect(resolveGeminiTurnBinding("turn-a")?.parentThreadId).toBe("thread-a");
    expect(resolveGeminiTurnBinding(undefined)).toBeUndefined();

    registerGeminiTurnBinding({
      turnRefId: "turn-b",
      parentThreadId: "thread-b",
      ownerEnvironmentId: "env-s2",
    });
    // Ambiguous without explicit turnRefId when 2 turns are active
    expect(resolveGeminiTurnBinding(undefined)).toBeUndefined();
    expect(resolveGeminiTurnBinding("turn-b")?.parentThreadId).toBe("thread-b");

    unregisterGeminiTurnBinding("turn-a");
    unregisterGeminiTurnBinding("turn-b");
    expect(listActiveGeminiTurnBindings()).toHaveLength(0);
  });

  it("persists active bindings across simulated restarts and prunes expired entries", async () => {
    const dir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-turn-bindings-"));
    const file = NodePath.join(dir, "turn-bindings.json");
    try {
      resetGeminiTurnBindingsForTests();
      configureGeminiTurnBindingsPersistence(file);
      registerGeminiTurnBinding({
        turnRefId: "turn-persist",
        parentThreadId: "thread-persist",
        ownerEnvironmentId: "env-gw",
        ttlMs: 300_000,
      });

      // Simulate gateway restart
      resetGeminiTurnBindingsForTests();
      expect(resolveGeminiTurnBinding("turn-persist")).toBeUndefined();

      configureGeminiTurnBindingsPersistence(file);
      expect(resolveGeminiTurnBinding("turn-persist")?.parentThreadId).toBe("thread-persist");
      expect(resolveGeminiTurnBinding("turn-persist")?.ownerEnvironmentId).toBe("env-gw");
    } finally {
      resetGeminiTurnBindingsForTests();
      await NodeFSP.rm(dir, { recursive: true, force: true });
    }
  });

  it("recognizes external MCP turn channel providers via capability helper", () => {
    expect(usesExternalMcpTurnChannel("gemini-web")).toBe(true);
    expect(usesExternalMcpTurnChannel("codex")).toBe(false);
    expect(usesExternalMcpTurnChannel(null)).toBe(false);
  });

  it("allows idempotent same-run renewal and rejects rebinding to a different thread or run", () => {
    registerGeminiTurnBinding({
      turnRefId: "ref-conflict-1",
      ownerEnvironmentId: "env-laptop",
      parentThreadId: "thread-A",
      parentRunId: "run-1",
    });

    // Same thread + same run renews idempotently
    const renewed = registerGeminiTurnBinding({
      turnRefId: "ref-conflict-1",
      ownerEnvironmentId: "env-laptop",
      parentThreadId: "thread-A",
      parentRunId: "run-1",
    });
    expect(renewed.parentThreadId).toBe("thread-A");

    // Different thread must fail with conflict
    expect(() =>
      registerGeminiTurnBinding({
        turnRefId: "ref-conflict-1",
        ownerEnvironmentId: "env-laptop",
        parentThreadId: "thread-B",
        parentRunId: "run-1",
      }),
    ).toThrow(GeminiTurnBindingConflictError);

    // Different run must fail with conflict
    expect(() =>
      registerGeminiTurnBinding({
        turnRefId: "ref-conflict-1",
        ownerEnvironmentId: "env-laptop",
        parentThreadId: "thread-A",
        parentRunId: "run-2",
      }),
    ).toThrow(GeminiTurnBindingConflictError);
  });

  it("enforces owner check on unregister so stale requests cannot delete another owner binding", () => {
    registerGeminiTurnBinding({
      turnRefId: "ref-owner-1",
      ownerEnvironmentId: "env-laptop",
      parentThreadId: "thread-A",
      parentRunId: "run-1",
    });

    expect(
      unregisterGeminiTurnBinding("ref-owner-1", {
        parentThreadId: "thread-B",
        ownerEnvironmentId: "env-laptop",
      }),
    ).toBe(false);
    expect(resolveGeminiTurnBinding("ref-owner-1")?.parentThreadId).toBe("thread-A");

    expect(
      unregisterGeminiTurnBinding("ref-owner-1", {
        parentThreadId: "thread-A",
        parentRunId: "run-stale",
        ownerEnvironmentId: "env-laptop",
      }),
    ).toBe(false);
    expect(
      unregisterGeminiTurnBinding("ref-owner-1", {
        parentThreadId: "thread-A",
        parentRunId: "run-1",
        ownerEnvironmentId: "env-laptop",
      }),
    ).toBe(true);
    expect(resolveGeminiTurnBinding("ref-owner-1")).toBeUndefined();
  });
});
