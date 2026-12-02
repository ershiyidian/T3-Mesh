// @effect-diagnostics nodeBuiltinImport:off globalDate:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { afterEach, describe, expect, it } from "vite-plus/test";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as Layer from "effect/Layer";
import { EnvironmentId } from "@t3tools/contracts";
import * as PeerForwarding from "../peer/PeerForwarding.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import * as McpToolAccess from "./McpToolAccess.ts";
import * as OrchestratorMcpService from "./OrchestratorMcpService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as OrchestratorHandlers from "./toolkits/orchestrator/handlers.ts";
import { OrchestratorToolkit } from "./toolkits/orchestrator/tools.ts";
import {
  configureGeminiTurnBindingsPersistence,
  registerGeminiTurnBinding,
  resetGeminiTurnBindingsForTests,
  resolveGeminiTurnBinding,
  resolveGeminiTurnBindingStatus,
  unregisterGeminiTurnBinding,
} from "./GeminiTurnBindings.ts";
import {
  drainPiggybackTextForMcpCall,
  enqueueSubagentResult,
  registerActiveGeminiThread,
  resetGeminiPiggybackStateForTests,
  resolveActiveGeminiThreadId,
} from "./GeminiPiggybackInbox.ts";

describe("Strict Gemini turn attribution & cross-thread isolation", () => {
  afterEach(() => {
    resetGeminiTurnBindingsForTests();
    resetGeminiPiggybackStateForTests();
  });

  it("never resolves a turn binding when turnRefId is omitted, even with only 1 active binding", () => {
    registerGeminiTurnBinding({
      turnRefId: "turn-a",
      parentThreadId: "thread-a",
      projectId: "proj-a",
    });
    expect(resolveGeminiTurnBinding(undefined)).toBeUndefined();
    expect(resolveGeminiTurnBinding("")).toBeUndefined();
    expect(resolveGeminiTurnBindingStatus(undefined)).toEqual({ status: "missing" });
    expect(resolveGeminiTurnBinding("turn-a")?.parentThreadId).toBe("thread-a");
  });

  it("distinguishes expired/unregistered turnRefId from unknown turnRefId and persists tombstones across restart", async () => {
    const dir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-turn-bindings-"));
    const file = NodePath.join(dir, "turn-bindings.json");
    try {
      configureGeminiTurnBindingsPersistence(file);
      registerGeminiTurnBinding({
        turnRefId: "turn-old",
        parentThreadId: "thread-a",
      });
      unregisterGeminiTurnBinding("turn-old");
      expect(resolveGeminiTurnBindingStatus("turn-old")).toEqual({ status: "expired" });
      expect(resolveGeminiTurnBindingStatus("turn-never-existed")).toEqual({ status: "missing" });

      // Simulate gateway restart
      resetGeminiTurnBindingsForTests();
      configureGeminiTurnBindingsPersistence(file);
      expect(resolveGeminiTurnBindingStatus("turn-old")).toEqual({ status: "expired" });
      expect(resolveGeminiTurnBindingStatus("turn-never-existed")).toEqual({ status: "missing" });
    } finally {
      resetGeminiTurnBindingsForTests();
      await NodeFSP.rm(dir, { recursive: true, force: true });
    }
  });

  it("never leaks piggyback or resolves target thread by recency/projectId or conflicting dual fields", () => {
    registerActiveGeminiThread("thread-miliastra", "proj-miliastra");
    registerActiveGeminiThread("thread-guangdian", "proj-guangdian");
    registerGeminiTurnBinding({
      turnRefId: "ref-miliastra",
      parentThreadId: "thread-miliastra",
      projectId: "proj-miliastra",
    });
    registerGeminiTurnBinding({
      turnRefId: "ref-guangdian",
      parentThreadId: "thread-guangdian",
      projectId: "proj-guangdian",
    });

    enqueueSubagentResult("thread-guangdian", {
      taskId: "sub-gd-1",
      title: "OnePlus 12 Guangdian 5G",
      status: "completed",
      output: "GUANGDIAN_SECRET_OUTPUT",
    });

    // Unattributed MCP calls must NEVER drain
    expect(resolveActiveGeminiThreadId({})).toBeUndefined();
    expect(resolveActiveGeminiThreadId({ projectId: "proj-guangdian" })).toBeUndefined();
    expect(drainPiggybackTextForMcpCall({})).toBeNull();
    expect(drainPiggybackTextForMcpCall({ projectId: "proj-guangdian" })).toBeNull();

    // Conflicting parentThreadId vs threadId must refuse to drain
    expect(
      drainPiggybackTextForMcpCall({
        parentThreadId: "thread-guangdian",
        threadId: "thread-miliastra",
      }),
    ).toBeNull();
    expect(
      drainPiggybackTextForMcpCall({
        turnRefId: "ref-guangdian",
        parentThreadId: "thread-guangdian",
        threadId: "thread-miliastra",
      }),
    ).toBeNull();

    // Mismatched turnRefId + parentThreadId must refuse to drain
    expect(
      drainPiggybackTextForMcpCall({
        turnRefId: "ref-guangdian",
        parentThreadId: "thread-miliastra",
      }),
    ).toBeNull();

    // Miliastra's own turnRefId must NOT see Guangdian's subagent result
    expect(drainPiggybackTextForMcpCall({ turnRefId: "ref-miliastra" })).toBeNull();

    // Guangdian's own turnRefId drains ONLY Guangdian's result
    const drained = drainPiggybackTextForMcpCall({ turnRefId: "ref-guangdian" });
    expect(drained).toContain("GUANGDIAN_SECRET_OUTPUT");
    expect(drained).toContain("thread-guangdian");
  });

  it("migrates expired persisted bindings to tombstones without extending TTL across restarts", async () => {
    const dir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-turn-p2-"));
    const file = NodePath.join(dir, "bindings.json");
    try {
      const expiredAt = Date.now() - 10_000;
      await NodeFSP.writeFile(
        file,
        JSON.stringify({
          bindings: [
            {
              turnRefId: "turn-expired-on-disk",
              parentThreadId: "thread-old",
              expiresAt: expiredAt,
              createdAt: expiredAt - 60_000,
            },
          ],
          expiredTombstones: [],
        }),
        "utf8",
      );
      resetGeminiTurnBindingsForTests();
      configureGeminiTurnBindingsPersistence(file);
      expect(resolveGeminiTurnBindingStatus("turn-expired-on-disk").status).toBe("expired");

      const persistedAfterFirstRestart = JSON.parse(await NodeFSP.readFile(file, "utf8"));
      expect(persistedAfterFirstRestart.bindings).toHaveLength(0);
      const t1 = persistedAfterFirstRestart.expiredTombstones.find(
        (x: any) => x.turnRefId === "turn-expired-on-disk",
      );
      expect(t1).toBeDefined();
      expect(t1.until).toBe(expiredAt + 2 * 60 * 60 * 1000);

      // Second restart must keep the exact same until without extending it.
      resetGeminiTurnBindingsForTests();
      configureGeminiTurnBindingsPersistence(file);
      expect(resolveGeminiTurnBindingStatus("turn-expired-on-disk").status).toBe("expired");
      const persistedAfterSecondRestart = JSON.parse(await NodeFSP.readFile(file, "utf8"));
      const t2 = persistedAfterSecondRestart.expiredTombstones.find(
        (x: any) => x.turnRefId === "turn-expired-on-disk",
      );
      expect(t2.until).toBe(t1.until);
    } finally {
      resetGeminiTurnBindingsForTests();
      await NodeFSP.rm(dir, { recursive: true, force: true });
    }
  });

  it("enforces parentRunId and owner attribution across t3_delegate_async peer forwarding", async () => {
    resetGeminiTurnBindingsForTests();
    const localEnvId = EnvironmentId.make("env:gateway-local");
    const ownerEnvId = EnvironmentId.make("env:laptop-owner");
    const otherEnvId = EnvironmentId.make("env:s2-other");

    const forwardedCalls: Array<{ readonly target: string; readonly input: unknown }> = [];
    const mockScope: McpInvocationContext.McpInvocationScope = {
      environmentId: localEnvId,
      access: { kind: "full" },
    } as any;

    const testLayer = Layer.mergeAll(
      Layer.succeed(McpInvocationContext.McpInvocationContext, mockScope),
      Layer.succeed(PeerForwarding.PeerForwarding, {
        call: (_scope: unknown, _tool: unknown, target: string, input: unknown) =>
          Effect.sync(() => {
            forwardedCalls.push({ target, input });
            return {
              taskId: "task-forwarded",
              threadId: "thread-forwarded",
              status: "running",
              note: "forwarded",
            };
          }),
      } as any),
      Layer.succeed(OrchestratorMcpService.OrchestratorMcpService, {} as any),
      Layer.succeed(ThreadManagementService.ThreadManagementService, {} as any),
    );

    const combinedLayer = Layer.provideMerge(
      McpToolAccess.HandlersLayer.layer(OrchestratorHandlers.layer),
      testLayer,
    );

    const runDelegate = (input: {
      readonly task: string;
      readonly turnRefId?: string;
      readonly parentThreadId?: string;
      readonly environmentId?: any;
    }) =>
      Effect.runPromise(
        Effect.gen(function* () {
          const toolkit = yield* OrchestratorToolkit;
          const handled = yield* toolkit.handle("t3_delegate_async", input as any);
          const raw = Stream.isStream(handled)
            ? yield* Stream.runLast(handled).pipe(
                Effect.map((opt: any) => opt?.value ?? opt),
                Effect.catch((err) => Effect.succeed({ isFailure: true, result: err })),
              )
            : handled;
          return {
            isFailure: Boolean((raw as any)?.isFailure),
            result: (raw as any)?.result ?? raw,
          };
        }).pipe(Effect.provide(combinedLayer)),
      );

    try {
      // 1. Cross-node binding WITHOUT parentRunId must be rejected before forwarding
      registerGeminiTurnBinding({
        turnRefId: "turn-no-run",
        parentThreadId: "thread-laptop-1",
        ownerEnvironmentId: ownerEnvId,
      });
      const resNoRun = await runDelegate({ task: "test", turnRefId: "turn-no-run" });
      expect(resNoRun.isFailure).toBe(true);
      expect(JSON.stringify(resNoRun.result)).toContain("TURN_CONTEXT_MISMATCH");
      expect(forwardedCalls).toHaveLength(0);

      // 2. Cross-node binding WITH parentRunId rejects conflicting environmentId
      registerGeminiTurnBinding({
        turnRefId: "turn-with-run",
        parentThreadId: "thread-laptop-2",
        parentRunId: "run:active-42",
        ownerEnvironmentId: ownerEnvId,
      });
      const resWrongEnv = await runDelegate({
        task: "test",
        turnRefId: "turn-with-run",
        environmentId: otherEnvId,
      });
      expect(resWrongEnv.isFailure).toBe(true);
      expect(JSON.stringify(resWrongEnv.result)).toContain("TURN_CONTEXT_MISMATCH");
      expect(forwardedCalls).toHaveLength(0);

      // 3. Valid cross-node binding forwards parentThreadId + parentRunId and strips turnRefId
      const resOk = await runDelegate({ task: "run subagent", turnRefId: "turn-with-run" });
      expect(resOk.isFailure).toBe(false);
      expect(forwardedCalls).toHaveLength(1);
      expect(forwardedCalls[0]!.target).toBe(ownerEnvId);
      expect(forwardedCalls[0]!.input).toEqual({
        task: "run subagent",
        parentThreadId: "thread-laptop-2",
        parentRunId: "run:active-42",
      });

      // 4. Expired binding is rejected before forwarding
      unregisterGeminiTurnBinding("turn-with-run");
      const resExpired = await runDelegate({
        task: "late call",
        turnRefId: "turn-with-run",
        environmentId: ownerEnvId,
      });
      expect(resExpired.isFailure).toBe(true);
      expect(JSON.stringify(resExpired.result)).toContain("TURN_CONTEXT_EXPIRED");
      expect(forwardedCalls).toHaveLength(1);
    } finally {
      resetGeminiTurnBindingsForTests();
    }
  });
});
