// @effect-diagnostics nodeBuiltinImport:off -- Deterministic test encryption key generation.
import {
  CommandId,
  EnvironmentId,
  MESH_CODEX,
  ProjectId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeCrypto from "node:crypto";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import { describe, expect, it } from "@effect/vitest";
import {
  MeshSessionReplicaError,
  selectReplicaComputeTargets,
  type ReplicaBoundary,
  type ReplicaCandidateNode,
  type ReplicaT3HistoryRecord,
  type RolloutChunkFrame,
} from "./MeshSessionReplicaProtocol.ts";
import { inspectRolloutFile, sha256Hex } from "./MeshSessionReplicaRollout.ts";
import {
  makeMeshSessionReplicaService,
  type MeshSessionReplicaTransport,
} from "./MeshSessionReplicaService.ts";
import { makeMeshSessionReplicaStore } from "./MeshSessionReplicaStore.ts";

const envLaptop = EnvironmentId.make("env-laptop");
const envS1 = EnvironmentId.make("env-s1");
const envS2 = EnvironmentId.make("env-s2");
const envHome = EnvironmentId.make("env-home-gateway");
const threadAlpha = ThreadId.make("thread-replica-alpha");
const nativeIdAlpha = "11111111-2222-4333-8444-555555555555";
const rolloutFilenameAlpha =
  "rollout-2026-12-14T10-00-00-11111111-2222-4333-8444-555555555555.jsonl";
const testKey = NodeCrypto.createHash("sha256").update("mesh-session-replica-test-key").digest();

function jsonl(records: ReadonlyArray<Record<string, unknown>>): string {
  return `${records.map((record) => JSON.stringify(record)).join("\n")}\n`;
}

function makeTurn1Rollout(): string {
  return jsonl([
    {
      type: "session_meta",
      payload: {
        id: nativeIdAlpha,
        cwd: "/data/s1/api",
        timestamp: "2026-12-14T10:00:00.000Z",
      },
    },
    {
      type: "turn_context",
      payload: { cwd: "/data/s1/api", turn: 1 },
    },
    {
      type: "response_item",
      payload: {
        type: "message",
        role: "user",
        content: [
          { type: "input_text", text: "Inspect screenshot A and check s1 status." },
          { type: "input_image", image_url: "mesh-media://sha256-img-a" },
        ],
      },
    },
    {
      type: "response_item",
      payload: {
        type: "function_call",
        call_id: "call-s1-1",
        name: "shell_exec",
        arguments: JSON.stringify({ cwd: "/data/s1/api", cmd: "uname -a" }),
      },
    },
    {
      type: "response_item",
      payload: {
        type: "function_call_output",
        call_id: "call-s1-1",
        output: "Linux s1-worker 6.8.0-mesh ok",
      },
    },
    {
      type: "event_msg",
      payload: { type: "turn_complete", turn: 1 },
    },
  ]);
}

function makeTurn2Delta(): string {
  return jsonl([
    {
      type: "turn_context",
      payload: { cwd: "/data/s2/api", turn: 2 },
    },
    {
      type: "response_item",
      payload: {
        type: "message",
        role: "user",
        content: [
          { type: "input_text", text: "Now compare with screenshot B on s2." },
          { type: "input_image", image_url: "mesh-media://sha256-img-b" },
        ],
      },
    },
    {
      type: "response_item",
      payload: {
        type: "function_call",
        call_id: "call-s2-2",
        name: "read_file",
        arguments: JSON.stringify({ path: "/data/s2/api/config.json" }),
      },
    },
    {
      type: "response_item",
      payload: {
        type: "function_call_output",
        call_id: "call-s2-2",
        output: '{"service":"s2-api","healthy":true}',
      },
    },
    {
      type: "event_msg",
      payload: { type: "turn_complete", turn: 2 },
    },
  ]);
}

function makeT3History(boundary: ReplicaBoundary, messageCount: number): ReplicaT3HistoryRecord {
  const messages = Array.from({ length: messageCount }, (_, index) => ({
    id: `msg-${index + 1}`,
    role: (index % 2 === 0 ? "user" : "assistant") as "user" | "assistant",
    text: `Turn message ${index + 1}`,
    createdAt: boundary.completedAt - (messageCount - index) * 100,
    ...(index === 0 ? { attachmentMediaIds: ["sha256-img-a"] } : {}),
    ...(index === 2 ? { attachmentMediaIds: ["sha256-img-b"] } : {}),
  }));
  return {
    version: 1,
    sourceEnvironmentId: envLaptop,
    threadId: threadAlpha,
    title: "Cross-node API debugging",
    modelSelection: {
      instanceId: MESH_CODEX.instanceId,
      model: "gpt-5.4",
    },
    boundary,
    messages,
    projectionDigest: sha256Hex(
      new TextEncoder().encode(`proj:${boundary.runOrdinal}:${messageCount}`),
    ),
    commandReceipts: [
      {
        commandId: CommandId.make(`cmd-turn-${boundary.runOrdinal}`),
        resultSequence: boundary.eventSequence,
        status: "applied",
        recordedAt: boundary.completedAt,
      },
    ],
    pendingWork: [
      {
        id: "sched-nightly",
        kind: "scheduled",
        summary: "Nightly health verification",
      },
    ],
    workspaceBindings: [
      {
        environmentId: envS1,
        projectId: ProjectId.make("proj-s1-api"),
        cwd: "/data/s1/api",
        isPrimary: true,
      },
      {
        environmentId: envS2,
        projectId: ProjectId.make("proj-s2-api"),
        cwd: "/data/s2/api",
        isPrimary: false,
      },
    ],
    attachmentDependencies: [
      {
        mediaId: "sha256-img-a",
        ownerEnvironmentId: envS1,
        mimeType: "image/png",
        byteSize: 4096,
      },
      {
        mediaId: "sha256-img-b",
        ownerEnvironmentId: envS2,
        mimeType: "image/png",
        byteSize: 8192,
      },
    ],
  };
}

function makeDirectTransport(
  stores: ReadonlyMap<
    EnvironmentId,
    Effect.Success<ReturnType<typeof makeMeshSessionReplicaStore>>
  >,
): MeshSessionReplicaTransport {
  return {
    sendChunk: (target, frame) => {
      const store = stores.get(target);
      if (store === undefined) {
        return Effect.fail(
          new MeshSessionReplicaError({
            stage: "send",
            reason: "Target compute node is unreachable.",
            targetEnvironmentId: target,
          }),
        );
      }
      return store.receiveChunk(frame);
    },
    sendT3History: (target, record) => {
      const store = stores.get(target);
      if (store === undefined) {
        return Effect.fail(
          new MeshSessionReplicaError({
            stage: "send",
            reason: "Target compute node is unreachable.",
            targetEnvironmentId: target,
          }),
        );
      }
      return store.receiveT3History(record);
    },
  };
}

describe("MeshSessionReplica (C1)", () => {
  it("excludes Home, gateway, and mobile-edge nodes even when preferred with highest priority", () => {
    const candidates: ReadonlyArray<ReplicaCandidateNode> = [
      {
        environmentId: envLaptop,
        role: "compute",
        online: true,
        fullAccess: true,
        hasNativeProvider: true,
        priority: 100,
      },
      {
        environmentId: envHome,
        role: "home",
        online: true,
        fullAccess: true,
        hasNativeProvider: true,
        priority: 999,
        isHome: true,
      },
      {
        environmentId: EnvironmentId.make("env-gw-2"),
        role: "gateway",
        online: true,
        fullAccess: true,
        hasNativeProvider: true,
        priority: 500,
      },
      {
        environmentId: EnvironmentId.make("env-android"),
        role: "mobile-edge",
        online: true,
        fullAccess: true,
        hasNativeProvider: false,
        priority: 400,
      },
      {
        environmentId: envS2,
        role: "compute",
        online: true,
        fullAccess: true,
        hasNativeProvider: true,
        priority: 80,
      },
      {
        environmentId: envS1,
        role: "compute",
        online: true,
        fullAccess: true,
        hasNativeProvider: false,
        priority: 95,
      },
    ];

    const selected = selectReplicaComputeTargets({
      selfEnvironmentId: envLaptop,
      candidates,
      homeEnvironmentIds: [envHome],
      preferredNodes: [envHome, envS2],
      replicaCount: 2,
    });
    expect(selected).toEqual([envS2]);
  });

  it.effect(
    "continues locally when only Home is available and rejects raw writes on Home store",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tmpRoot = yield* fs.makeTempDirectoryScoped({ prefix: "t3-replica-home-" });
        const sourceRollout = path.join(tmpRoot, rolloutFilenameAlpha);
        yield* fs.writeFileString(sourceRollout, makeTurn1Rollout());

        const homeStore = yield* makeMeshSessionReplicaStore({
          rootDir: path.join(tmpRoot, "home-store"),
          localEnvironmentId: envHome,
          localRole: "home",
          isHomeNode: true,
          encryptionKey: testKey,
        });

        let transportCalls = 0;
        const sender = yield* makeMeshSessionReplicaService({
          rootDir: path.join(tmpRoot, "sender"),
          localEnvironmentId: envLaptop,
          homeEnvironmentIds: [envHome],
          transport: {
            sendChunk: (target, frame) => {
              transportCalls += 1;
              return homeStore.receiveChunk(frame).pipe(
                Effect.mapError(
                  (cause) =>
                    new MeshSessionReplicaError({
                      stage: "send",
                      reason: cause.reason,
                      targetEnvironmentId: target,
                    }),
                ),
              );
            },
            sendT3History: (_target, record) => {
              transportCalls += 1;
              return homeStore.receiveT3History(record);
            },
          },
        });

        const boundary1: ReplicaBoundary = {
          runId: RunId.make("run-1"),
          runOrdinal: 1,
          eventSequence: 10,
          completedAt: 1_765_700_001_000,
        };
        const result = yield* sender.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(boundary1, 2),
          candidates: [
            {
              environmentId: envHome,
              role: "home",
              online: true,
              fullAccess: true,
              hasNativeProvider: true,
              priority: 100,
            },
          ],
        });

        expect(result.status).toBe("local_only");
        expect(transportCalls).toBe(0);
        expect(result.lag.state).toBe("local_only");
        expect(result.lag.lagTurns).toBe(2);

        const directHomeAck = yield* homeStore.receiveT3History(makeT3History(boundary1, 2));
        expect(directHomeAck.accepted).toBe(false);
        expect(directHomeAck.status).toBe("rejected_home");
        const homeDirExists = yield* fs.exists(path.join(tmpRoot, "home-store", "replicas"));
        expect(homeDirExists).toBe(false);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "replicates baseline then delta across completed turns and recovers both images and tool outputs without Git",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tmpRoot = yield* fs.makeTempDirectoryScoped({ prefix: "t3-replica-e2e-" });
        const sourceRollout = path.join(tmpRoot, rolloutFilenameAlpha);
        const turn1Content = makeTurn1Rollout();
        yield* fs.writeFileString(sourceRollout, turn1Content);

        const s2Store = yield* makeMeshSessionReplicaStore({
          rootDir: path.join(tmpRoot, "s2-store"),
          localEnvironmentId: envS2,
          localRole: "compute",
          encryptionKey: testKey,
        });
        const sender = yield* makeMeshSessionReplicaService({
          rootDir: path.join(tmpRoot, "sender"),
          localEnvironmentId: envLaptop,
          homeEnvironmentIds: [envHome],
          transport: makeDirectTransport(new Map([[envS2, s2Store]])),
          chunkSizeBytes: 512,
        });

        const candidates: ReadonlyArray<ReplicaCandidateNode> = [
          {
            environmentId: envHome,
            role: "home",
            online: true,
            fullAccess: true,
            hasNativeProvider: true,
            priority: 100,
          },
          {
            environmentId: envS2,
            role: "compute",
            online: true,
            fullAccess: true,
            hasNativeProvider: true,
            priority: 50,
          },
        ];

        const boundary1: ReplicaBoundary = {
          runId: RunId.make("run-1"),
          runOrdinal: 1,
          eventSequence: 12,
          completedAt: 1_765_700_010_000,
        };

        const runningRejected = yield* Effect.result(
          sender.replicateCompletedTurn({
            threadId: threadAlpha,
            nativeThreadId: nativeIdAlpha,
            rolloutFilePath: sourceRollout,
            runStatus: "running",
            t3History: makeT3History(boundary1, 2),
            candidates,
          }),
        );
        expect(Result.isFailure(runningRejected)).toBe(true);

        const turn1Res = yield* sender.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(boundary1, 2),
          candidates,
        });
        expect(turn1Res.status).toBe("replicated");
        if (turn1Res.status !== "replicated") return;
        expect(turn1Res.targetEnvironmentId).toBe(envS2);
        expect(turn1Res.mode).toBe("baseline");
        expect(turn1Res.generation).toBe(1);
        expect(turn1Res.lag.state).toBe("caught_up");
        expect(turn1Res.lag.lagTurns).toBe(0);
        expect(turn1Res.lag.lagBytes).toBe(0);

        const turn2Delta = makeTurn2Delta();
        yield* fs.writeFileString(sourceRollout, turn1Content + turn2Delta);
        const boundary2: ReplicaBoundary = {
          runId: RunId.make("run-2"),
          runOrdinal: 2,
          eventSequence: 25,
          completedAt: 1_765_700_020_000,
        };

        const turn2Res = yield* sender.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(boundary2, 4),
          candidates,
        });
        expect(turn2Res.status).toBe("replicated");
        if (turn2Res.status !== "replicated") return;
        expect(turn2Res.mode).toBe("delta");
        expect(turn2Res.generation).toBe(1);
        expect(turn2Res.bytesTransferred).toBe(Buffer.byteLength(turn2Delta, "utf8"));
        expect(turn2Res.bytesTransferred).toBeLessThan(
          Buffer.byteLength(turn1Content + turn2Delta, "utf8"),
        );

        const targetCodexHome = path.join(tmpRoot, "target-codex-home");
        const recovered = yield* s2Store.recoverReplica({
          sourceEnvironmentId: envLaptop,
          threadId: threadAlpha,
          targetCodexHome,
        });

        expect(recovered.recoverableRunOrdinal).toBe(2);
        expect(recovered.hasUncommittedNewerStage).toBe(false);
        expect(recovered.rolloutPath).toBe(
          path.join(targetCodexHome, "sessions", "2026", "12", "14", rolloutFilenameAlpha),
        );
        expect(recovered.t3History.messages).toHaveLength(4);
        expect(recovered.t3History.workspaceBindings).toHaveLength(2);
        expect(recovered.t3History.commandReceipts[0]?.commandId).toBe("cmd-turn-2");

        const inspectedMaterialized = yield* inspectRolloutFile({
          filePath: recovered.rolloutPath,
          expectedNativeThreadId: nativeIdAlpha,
        });
        expect(inspectedMaterialized.summary.images.map((item) => item.ref)).toEqual([
          "mesh-media://sha256-img-a",
          "mesh-media://sha256-img-b",
        ]);
        expect(inspectedMaterialized.summary.toolCalls).toEqual([
          { callId: "call-s1-1", name: "shell_exec" },
          { callId: "call-s2-2", name: "read_file" },
        ]);
        expect(inspectedMaterialized.summary.toolResults).toEqual([
          { callId: "call-s1-1", output: "Linux s1-worker 6.8.0-mesh ok" },
          { callId: "call-s2-2", output: '{"service":"s2-api","healthy":true}' },
        ]);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "switches to a fresh baseline on truncation and on larger in-place compaction rewrite",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tmpRoot = yield* fs.makeTempDirectoryScoped({ prefix: "t3-replica-rewrite-" });
        const sourceRollout = path.join(tmpRoot, rolloutFilenameAlpha);
        const initialContent = makeTurn1Rollout() + makeTurn2Delta();
        yield* fs.writeFileString(sourceRollout, initialContent);

        const s2Store = yield* makeMeshSessionReplicaStore({
          rootDir: path.join(tmpRoot, "s2-store"),
          localEnvironmentId: envS2,
          localRole: "compute",
          encryptionKey: testKey,
        });
        const sender = yield* makeMeshSessionReplicaService({
          rootDir: path.join(tmpRoot, "sender"),
          localEnvironmentId: envLaptop,
          transport: makeDirectTransport(new Map([[envS2, s2Store]])),
        });
        const candidates: ReadonlyArray<ReplicaCandidateNode> = [
          {
            environmentId: envS2,
            role: "compute",
            online: true,
            fullAccess: true,
            hasNativeProvider: true,
            priority: 50,
          },
        ];

        const b1: ReplicaBoundary = {
          runId: RunId.make("run-1"),
          runOrdinal: 1,
          eventSequence: 10,
          completedAt: 1_765_700_100_000,
        };
        const r1 = yield* sender.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(b1, 2),
          candidates,
        });
        expect(r1.status === "replicated" && r1.generation).toBe(1);

        const truncatedContent = makeTurn1Rollout();
        yield* fs.writeFileString(sourceRollout, truncatedContent);
        const b2: ReplicaBoundary = {
          runId: RunId.make("run-2"),
          runOrdinal: 2,
          eventSequence: 20,
          completedAt: 1_765_700_110_000,
        };
        const r2 = yield* sender.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(b2, 2),
          candidates,
        });
        expect(r2.status).toBe("replicated");
        if (r2.status !== "replicated") return;
        expect(r2.mode).toBe("baseline");
        expect(r2.resetReason).toBe("truncated");
        expect(r2.generation).toBe(2);

        const rewrittenLargerContent = jsonl([
          {
            type: "session_meta",
            payload: {
              id: nativeIdAlpha,
              cwd: "/data/s1/api-compacted",
              timestamp: "2026-12-14T10:05:00.000Z",
            },
          },
          {
            type: "response_item",
            payload: {
              type: "message",
              role: "user",
              content: [
                {
                  type: "input_text",
                  text: "Compacted summary with extra context padding so byte size exceeds previous offset cleanly.",
                },
                { type: "input_image", image_url: "mesh-media://sha256-img-a" },
                { type: "input_image", image_url: "mesh-media://sha256-img-b" },
              ],
            },
          },
          {
            type: "response_item",
            payload: {
              type: "function_call_output",
              call_id: "call-compacted",
              output: "compacted tool summary ".repeat(40),
            },
          },
          {
            type: "event_msg",
            payload: { type: "turn_complete", turn: 3 },
          },
        ]);
        expect(Buffer.byteLength(rewrittenLargerContent, "utf8")).toBeGreaterThan(
          Buffer.byteLength(truncatedContent, "utf8"),
        );
        yield* fs.writeFileString(sourceRollout, rewrittenLargerContent);

        const b3: ReplicaBoundary = {
          runId: RunId.make("run-3"),
          runOrdinal: 3,
          eventSequence: 30,
          completedAt: 1_765_700_120_000,
        };
        const r3 = yield* sender.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(b3, 4),
          candidates,
        });
        expect(r3.status).toBe("replicated");
        if (r3.status !== "replicated") return;
        expect(r3.mode).toBe("baseline");
        expect(r3.resetReason).toBe("prefix_mismatch");
        expect(r3.generation).toBe(3);

        const targetCodexHome = path.join(tmpRoot, "target-codex-home");
        const recovered = yield* s2Store.recoverReplica({
          sourceEnvironmentId: envLaptop,
          threadId: threadAlpha,
          targetCodexHome,
        });
        expect(recovered.nativeSummary.cwd).toBe("/data/s1/api-compacted");
        expect(recovered.nativeSummary.images).toHaveLength(2);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "resumes interrupted chunked transfers from the persisted breakpoint across restarts and enforces dual-history barrier",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tmpRoot = yield* fs.makeTempDirectoryScoped({ prefix: "t3-replica-resume-" });
        const sourceRollout = path.join(tmpRoot, rolloutFilenameAlpha);
        const fullContent = makeTurn1Rollout() + makeTurn2Delta();
        yield* fs.writeFileString(sourceRollout, fullContent);

        const storeRoot = path.join(tmpRoot, "s2-store");
        const senderRoot = path.join(tmpRoot, "sender");
        const storeBeforeCrash = yield* makeMeshSessionReplicaStore({
          rootDir: storeRoot,
          localEnvironmentId: envS2,
          localRole: "compute",
          encryptionKey: testKey,
        });

        const seenOffsetsRun1: Array<number> = [];
        let failAtChunk = 3;
        let sentCount = 0;
        const flakyTransport: MeshSessionReplicaTransport = {
          sendChunk: (_target, frame: RolloutChunkFrame) => {
            sentCount += 1;
            if (sentCount === failAtChunk) {
              return Effect.fail(
                new MeshSessionReplicaError({
                  stage: "send",
                  reason: "Simulated mid-stream transport disconnect.",
                  targetEnvironmentId: envS2,
                }),
              );
            }
            seenOffsetsRun1.push(frame.chunkOffsetBytes);
            return storeBeforeCrash.receiveChunk(frame);
          },
          sendT3History: (_target, record) => storeBeforeCrash.receiveT3History(record),
        };

        const senderBeforeCrash = yield* makeMeshSessionReplicaService({
          rootDir: senderRoot,
          localEnvironmentId: envLaptop,
          transport: flakyTransport,
          chunkSizeBytes: 256,
        });

        const candidates: ReadonlyArray<ReplicaCandidateNode> = [
          {
            environmentId: envS2,
            role: "compute",
            online: true,
            fullAccess: true,
            hasNativeProvider: true,
            priority: 50,
          },
        ];
        const b1: ReplicaBoundary = {
          runId: RunId.make("run-1"),
          runOrdinal: 1,
          eventSequence: 15,
          completedAt: 1_765_700_200_000,
        };

        const failedAttempt = yield* Effect.result(
          senderBeforeCrash.replicateCompletedTurn({
            threadId: threadAlpha,
            nativeThreadId: nativeIdAlpha,
            rolloutFilePath: sourceRollout,
            runStatus: "completed",
            t3History: makeT3History(b1, 4),
            candidates,
          }),
        );
        expect(Result.isFailure(failedAttempt)).toBe(true);
        expect(seenOffsetsRun1).toEqual([0, 256]);
        const parts = (yield* fs.readDirectory(storeRoot, { recursive: true })).filter((name) =>
          name.endsWith(".part"),
        );
        expect(parts).toHaveLength(1);
        const part = yield* fs.readFile(path.join(storeRoot, parts[0]!));
        expect(new TextDecoder().decode(part)).not.toContain("session_meta");

        const lagAfterCrash = yield* senderBeforeCrash.getLagStatus(threadAlpha);
        expect(lagAfterCrash?.state).toBe("degraded");
        expect(lagAfterCrash?.replicatedRunOrdinal).toBe(-1);
        expect(lagAfterCrash?.lagBytes).toBe(Buffer.byteLength(fullContent, "utf8"));

        const storeAfterRestart = yield* makeMeshSessionReplicaStore({
          rootDir: storeRoot,
          localEnvironmentId: envS2,
          localRole: "compute",
          encryptionKey: testKey,
        });
        expect(yield* storeAfterRestart.getSnapshot(envLaptop, threadAlpha)).toBeNull();

        const seenOffsetsRun2: Array<number> = [];
        let dropHistoryOnce = true;
        const resumedTransport: MeshSessionReplicaTransport = {
          sendChunk: (_target, frame) => {
            seenOffsetsRun2.push(frame.chunkOffsetBytes);
            return storeAfterRestart.receiveChunk(frame);
          },
          sendT3History: (_target, record) => {
            if (dropHistoryOnce) {
              dropHistoryOnce = false;
              return Effect.fail(
                new MeshSessionReplicaError({
                  stage: "send",
                  reason: "Simulated disconnect before T3 history commit.",
                  targetEnvironmentId: envS2,
                }),
              );
            }
            return storeAfterRestart.receiveT3History(record);
          },
        };

        const senderAfterRestart = yield* makeMeshSessionReplicaService({
          rootDir: senderRoot,
          localEnvironmentId: envLaptop,
          transport: resumedTransport,
          chunkSizeBytes: 256,
        });

        const partialBarrierAttempt = yield* Effect.result(
          senderAfterRestart.replicateCompletedTurn({
            threadId: threadAlpha,
            nativeThreadId: nativeIdAlpha,
            rolloutFilePath: sourceRollout,
            runStatus: "completed",
            t3History: makeT3History(b1, 4),
            candidates,
          }),
        );
        expect(Result.isFailure(partialBarrierAttempt)).toBe(true);
        expect(seenOffsetsRun2[0]).toBe(512);
        expect(yield* storeAfterRestart.getSnapshot(envLaptop, threadAlpha)).toBeNull();

        const finalResult = yield* senderAfterRestart.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(b1, 4),
          candidates,
        });
        expect(finalResult.status).toBe("replicated");
        if (finalResult.status !== "replicated") return;
        expect(finalResult.lag.state).toBe("caught_up");
        expect(finalResult.lag.replicatedRunOrdinal).toBe(1);
        expect(finalResult.lag.lagTurns).toBe(0);
        expect(finalResult.lag.lagBytes).toBe(0);

        const committed = yield* storeAfterRestart.getSnapshot(envLaptop, threadAlpha);
        expect(committed?.committedBoundary.runOrdinal).toBe(1);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "preserves the previous committed boundary when a newer turn has only one history half staged",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tmpRoot = yield* fs.makeTempDirectoryScoped({ prefix: "t3-replica-barrier-" });
        const sourceRollout = path.join(tmpRoot, rolloutFilenameAlpha);
        const turn1Content = makeTurn1Rollout();
        yield* fs.writeFileString(sourceRollout, turn1Content);

        const s2Store = yield* makeMeshSessionReplicaStore({
          rootDir: path.join(tmpRoot, "s2-store"),
          localEnvironmentId: envS2,
          localRole: "compute",
          encryptionKey: testKey,
        });
        const sender = yield* makeMeshSessionReplicaService({
          rootDir: path.join(tmpRoot, "sender"),
          localEnvironmentId: envLaptop,
          transport: makeDirectTransport(new Map([[envS2, s2Store]])),
        });
        const candidates: ReadonlyArray<ReplicaCandidateNode> = [
          {
            environmentId: envS2,
            role: "compute",
            online: true,
            fullAccess: true,
            hasNativeProvider: true,
            priority: 50,
          },
        ];

        const b1: ReplicaBoundary = {
          runId: RunId.make("run-1"),
          runOrdinal: 1,
          eventSequence: 10,
          completedAt: 1_765_700_300_000,
        };
        yield* sender.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(b1, 2),
          candidates,
        });

        const b2: ReplicaBoundary = {
          runId: RunId.make("run-2"),
          runOrdinal: 2,
          eventSequence: 20,
          completedAt: 1_765_700_310_000,
        };
        const historyOnlyAck = yield* s2Store.receiveT3History(makeT3History(b2, 4));
        expect(historyOnlyAck.accepted).toBe(true);
        expect(historyOnlyAck.status).toBe("staged_history");
        expect(historyOnlyAck.recoverableRunOrdinal).toBe(1);

        const targetCodexHome = path.join(tmpRoot, "target-codex-home");
        const recovered = yield* s2Store.recoverReplica({
          sourceEnvironmentId: envLaptop,
          threadId: threadAlpha,
          targetCodexHome,
        });
        expect(recovered.recoverableRunOrdinal).toBe(1);
        expect(recovered.hasUncommittedNewerStage).toBe(true);
        expect(recovered.t3History.messages).toHaveLength(2);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
  it.effect(
    "falls back to baseline on receiver need_baseline and ignores stale duplicate deliveries",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tmpRoot = yield* fs.makeTempDirectoryScoped({ prefix: "t3-replica-fallback-" });
        const sourceRollout = path.join(tmpRoot, rolloutFilenameAlpha);
        const turn1Content = makeTurn1Rollout();
        yield* fs.writeFileString(sourceRollout, turn1Content);

        let activeStore = yield* makeMeshSessionReplicaStore({
          rootDir: path.join(tmpRoot, "s2-store-v1"),
          localEnvironmentId: envS2,
          localRole: "compute",
          encryptionKey: testKey,
        });
        const transport: MeshSessionReplicaTransport = {
          sendChunk: (_target, frame) => activeStore.receiveChunk(frame),
          sendT3History: (_target, record) => activeStore.receiveT3History(record),
        };
        const sender = yield* makeMeshSessionReplicaService({
          rootDir: path.join(tmpRoot, "sender"),
          localEnvironmentId: envLaptop,
          transport,
        });
        const candidates: ReadonlyArray<ReplicaCandidateNode> = [
          {
            environmentId: envS2,
            role: "compute",
            online: true,
            fullAccess: true,
            hasNativeProvider: true,
            priority: 50,
          },
        ];

        const b1: ReplicaBoundary = {
          runId: RunId.make("run-1"),
          runOrdinal: 1,
          eventSequence: 10,
          completedAt: 1_765_700_400_000,
        };
        yield* sender.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(b1, 2),
          candidates,
        });

        activeStore = yield* makeMeshSessionReplicaStore({
          rootDir: path.join(tmpRoot, "s2-store-wiped"),
          localEnvironmentId: envS2,
          localRole: "compute",
          encryptionKey: testKey,
        });

        yield* fs.writeFileString(sourceRollout, turn1Content + makeTurn2Delta());
        const b2: ReplicaBoundary = {
          runId: RunId.make("run-2"),
          runOrdinal: 2,
          eventSequence: 20,
          completedAt: 1_765_700_410_000,
        };
        const res2 = yield* sender.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(b2, 4),
          candidates,
        });
        expect(res2.status).toBe("replicated");
        if (res2.status !== "replicated") return;
        expect(res2.mode).toBe("baseline");
        expect(res2.resetReason).toBe("receiver_requested");
        expect(res2.generation).toBe(2);

        const staleHistoryAck = yield* activeStore.receiveT3History(makeT3History(b1, 2));
        expect(staleHistoryAck.accepted).toBe(true);
        expect(staleHistoryAck.status).toBe("duplicate");
        expect(staleHistoryAck.recoverableRunOrdinal).toBe(2);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "rejects corrupted chunk digests and fails over cleanly to another compute node when primary replica goes offline",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tmpRoot = yield* fs.makeTempDirectoryScoped({ prefix: "t3-replica-failover-" });
        const sourceRollout = path.join(tmpRoot, rolloutFilenameAlpha);
        const turn1Content = makeTurn1Rollout();
        yield* fs.writeFileString(sourceRollout, turn1Content);

        const s1Store = yield* makeMeshSessionReplicaStore({
          rootDir: path.join(tmpRoot, "s1-store"),
          localEnvironmentId: envS1,
          localRole: "compute",
          encryptionKey: testKey,
        });
        const s2Store = yield* makeMeshSessionReplicaStore({
          rootDir: path.join(tmpRoot, "s2-store"),
          localEnvironmentId: envS2,
          localRole: "compute",
          encryptionKey: testKey,
        });

        const tamperedAck = yield* s2Store.receiveChunk({
          version: 1,
          transferId: "tampered-1",
          sourceEnvironmentId: envLaptop,
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFile: rolloutFilenameAlpha,
          generation: 1,
          mode: "baseline",
          boundary: {
            runId: RunId.make("run-1"),
            runOrdinal: 1,
            eventSequence: 10,
            completedAt: 1_765_700_500_000,
          },
          baseOffsetBytes: 0,
          basePrefixSha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
          chunkOffsetBytes: 0,
          chunkLengthBytes: 4,
          totalBytes: 4,
          finalSha256: "0000000000000000000000000000000000000000000000000000000000000000",
          chunkSha256: "0000000000000000000000000000000000000000000000000000000000000000",
          isLastChunk: true,
          dataBase64: Buffer.from("test").toString("base64"),
        });
        expect(tamperedAck.accepted).toBe(false);
        expect(tamperedAck.status).toBe("rejected_invalid");

        const sender = yield* makeMeshSessionReplicaService({
          rootDir: path.join(tmpRoot, "sender"),
          localEnvironmentId: envLaptop,
          transport: makeDirectTransport(
            new Map([
              [envS1, s1Store],
              [envS2, s2Store],
            ]),
          ),
        });

        const b1: ReplicaBoundary = {
          runId: RunId.make("run-1"),
          runOrdinal: 1,
          eventSequence: 10,
          completedAt: 1_765_700_500_000,
        };
        const r1 = yield* sender.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(b1, 2),
          candidates: [
            {
              environmentId: envS2,
              role: "compute",
              online: true,
              fullAccess: true,
              hasNativeProvider: true,
              priority: 90,
            },
            {
              environmentId: envS1,
              role: "compute",
              online: true,
              fullAccess: true,
              hasNativeProvider: true,
              priority: 50,
            },
          ],
        });
        expect(r1.status === "replicated" && r1.targetEnvironmentId).toBe(envS2);

        yield* fs.writeFileString(sourceRollout, turn1Content + makeTurn2Delta());
        const b2: ReplicaBoundary = {
          runId: RunId.make("run-2"),
          runOrdinal: 2,
          eventSequence: 20,
          completedAt: 1_765_700_510_000,
        };
        const r2 = yield* sender.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: makeT3History(b2, 4),
          candidates: [
            {
              environmentId: envS2,
              role: "compute",
              online: false,
              fullAccess: true,
              hasNativeProvider: true,
              priority: 90,
            },
            {
              environmentId: envS1,
              role: "compute",
              online: true,
              fullAccess: true,
              hasNativeProvider: true,
              priority: 50,
            },
          ],
        });
        expect(r2.status).toBe("replicated");
        if (r2.status !== "replicated") return;
        expect(r2.targetEnvironmentId).toBe(envS1);
        expect(r2.mode).toBe("baseline");
        expect(r2.lag.state).toBe("caught_up");
        expect(r2.lag.replicatedRunOrdinal).toBe(2);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
});
