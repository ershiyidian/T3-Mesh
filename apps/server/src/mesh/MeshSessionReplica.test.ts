// @effect-diagnostics nodeBuiltinImport:off -- Deterministic test encryption key generation.
import {
  CommandId,
  EnvironmentId,
  EventId,
  MESH_CODEX,
  MessageId,
  OrchestrationV2DomainEventJson,
  ProjectId,
  ProviderDriverKind,
  ProviderThreadId,
  RunId,
  ThreadId,
  type OrchestrationV2AppThread,
} from "@t3tools/contracts";
import * as NodePlatformCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as NodeCrypto from "node:crypto";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as HttpRouter from "effect/http/HttpRouter";
import * as SqlClient from "effect/sql/SqlClient";
import { describe, expect, it } from "@effect/vitest";
import { ServerConfig } from "../config.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { McpClientAuthenticator } from "../mcp/McpHttpServer.ts";
import * as McpSessionRegistry from "../mcp/McpSessionRegistry.ts";
import {
  LINK_EXPIRES_AT_HEADER,
  MODE_LIMIT_HEADER,
  type McpInvocationScope,
} from "../mcp/McpInvocationContext.ts";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as ServerSecretStoreModule from "../auth/ServerSecretStore.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { PeerLinks } from "../peer/PeerLinks.ts";
import { runMigrations } from "../persistence/Migrations.ts";
import * as ApplicationEvents from "../persistence/OrchestrationEventStore.ts";
import { ProjectService } from "../project/ProjectService.ts";
import {
  MESH_SESSION_REPLICA_STATUS_PATH,
  MeshSessionReplicaError,
  selectReplicaComputeTargets,
  type ReplicaBoundary,
  type ReplicaCandidateNode,
  type ReplicaT3HistoryRecord,
  type RolloutChunkFrame,
} from "./MeshSessionReplicaProtocol.ts";
import { inspectRolloutFile, sha256Hex } from "./MeshSessionReplicaRollout.ts";
import {
  layerMeshSessionReplicaHttp,
  makePeerLinksReplicaTransport,
} from "./MeshSessionReplicaHttp.ts";
import {
  MeshSessionReplicaCoordinator,
  layerMeshSessionReplicaLive,
} from "./MeshSessionReplicaRuntime.ts";
import {
  makeMeshSessionReplicaService,
  type MeshSessionReplicaTransport,
} from "./MeshSessionReplicaService.ts";
import {
  MESH_SESSION_REPLICA_ENCRYPTION_SECRET_NAME,
  MeshSessionReplicaStore,
  layerMeshSessionReplicaStore,
  layerMeshSessionReplicaStoreLive,
  makeMeshSessionReplicaStore,
} from "./MeshSessionReplicaStore.ts";

const envLaptop = EnvironmentId.make("env-laptop");
const envS1 = EnvironmentId.make("env-s1");
const envS2 = EnvironmentId.make("env-s2");
const envHome = EnvironmentId.make("env-home-gateway");
const threadAlpha = ThreadId.make("thread-replica-alpha");
const nativeIdAlpha = "11111111-2222-4333-8444-555555555555";
const rolloutFilenameAlpha =
  "rollout-2026-12-14T10-00-00-11111111-2222-4333-8444-555555555555.jsonl";
const testKey = NodeCrypto.createHash("sha256").update("mesh-session-replica-test-key").digest();
const testCryptoLayer = NodePlatformCrypto.layer;
const testPeerTransferSupportLayer = Layer.mergeAll(
  Layer.succeed(McpSessionRegistry.McpSessionRegistry, {
    resolve: () => Effect.void,
  } as unknown as McpSessionRegistry.McpSessionRegistry["Service"]),
  Layer.succeed(ServerSettingsService, {
    managedPolicy: undefined,
    getSettings: Effect.succeed({ linkedEnvironmentsEnabled: true }),
  } as unknown as ServerSettingsService["Service"]),
);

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
        const wrongNative = yield* Effect.result(
          s2Store.recoverReplica({
            sourceEnvironmentId: envLaptop,
            threadId: threadAlpha,
            targetCodexHome,
            expectedNativeId: "different-native-session",
          }),
        );
        expect(wrongNative._tag).toBe("Failure");
        expect(yield* fs.exists(path.join(targetCodexHome, "sessions"))).toBe(false);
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
        const newer = turn1Content + turn2Delta + "extra-local-data";
        yield* fs.writeFileString(recovered.rolloutPath, newer);
        const overwrite = yield* Effect.result(
          s2Store.recoverReplica({
            sourceEnvironmentId: envLaptop,
            threadId: threadAlpha,
            targetCodexHome,
          }),
        );
        expect(overwrite._tag).toBe("Failure");
        expect(yield* fs.readFileString(recovered.rolloutPath)).toBe(newer);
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
        const stagedChunks = (yield* fs.readDirectory(storeRoot, { recursive: true })).filter(
          (name) => name.endsWith(".enc") && name.includes("chunk-"),
        );
        expect(stagedChunks.length).toBeGreaterThanOrEqual(1);
        for (const rel of stagedChunks) {
          const stagedChunk = yield* fs.readFile(path.join(storeRoot, rel));
          expect(new TextDecoder().decode(stagedChunk)).not.toContain("session_meta");
        }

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
        expect((yield* s2Store.findLatestSnapshotForThread(threadAlpha))?.sourceEnvironmentId).toBe(
          envLaptop,
        );
        const other = yield* makeMeshSessionReplicaService({
          rootDir: path.join(tmpRoot, "other"),
          localEnvironmentId: envS1,
          transport: makeDirectTransport(new Map([[envS2, s2Store]])),
        });
        yield* other.replicateCompletedTurn({
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFilePath: sourceRollout,
          runStatus: "completed",
          t3History: { ...makeT3History(b1, 2), sourceEnvironmentId: envS1 },
          candidates,
        });
        expect(yield* s2Store.findLatestSnapshotForThread(threadAlpha)).toBeNull();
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

  it.effect(
    "stages each chunk independently without full-file rewrite and assembles cleanly on the final chunk",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "mesh-replica-chunk-staging-" });
        const storeRoot = path.join(dir, "replica-store");
        const store = yield* makeMeshSessionReplicaStore({
          rootDir: storeRoot,
          localEnvironmentId: envS2,
          localRole: "compute",
          encryptionKey: testKey,
        });

        const chunkSize = 128;
        const payload = makeTurn1Rollout();
        const payloadBytes = new TextEncoder().encode(payload);
        expect(payloadBytes.byteLength).toBeGreaterThan(chunkSize * 4);
        const totalChunks = Math.ceil(payloadBytes.byteLength / chunkSize);
        const sha = sha256Hex(payloadBytes);
        const b1: ReplicaBoundary = {
          runId: RunId.make("run-staging-1"),
          runOrdinal: 1,
          eventSequence: 12,
          completedAt: 1_765_700_600_000,
        };

        for (let i = 0; i < totalChunks - 1; i++) {
          const offset = i * chunkSize;
          const slice = payloadBytes.subarray(
            offset,
            Math.min(offset + chunkSize, payloadBytes.byteLength),
          );
          const ack = yield* store.receiveChunk({
            version: 1,
            transferId: "transfer-staging-1",
            sourceEnvironmentId: envLaptop,
            threadId: threadAlpha,
            nativeThreadId: nativeIdAlpha,
            rolloutFile: rolloutFilenameAlpha,
            generation: 1,
            mode: "baseline",
            boundary: b1,
            baseOffsetBytes: 0,
            basePrefixSha256: sha256Hex(new Uint8Array(0)),
            chunkOffsetBytes: offset,
            chunkLengthBytes: slice.byteLength,
            totalBytes: payloadBytes.byteLength,
            finalSha256: sha,
            chunkSha256: sha256Hex(slice),
            isLastChunk: false,
            dataBase64: Buffer.from(slice).toString("base64"),
          });
          expect(ack.status).toBe("need_chunk");
        }

        const stagedFiles = (yield* fs.readDirectory(storeRoot, { recursive: true })).filter(
          (name) => name.endsWith(".enc") && name.includes("chunk-"),
        );
        expect(stagedFiles).toHaveLength(totalChunks - 1);
        for (const rel of stagedFiles) {
          const info = yield* fs.stat(path.join(storeRoot, rel));
          expect(Number(info.size)).toBeLessThan(chunkSize + 128);
        }

        const lastOffset = (totalChunks - 1) * chunkSize;
        const lastSlice = payloadBytes.subarray(lastOffset);
        const finalAck = yield* store.receiveChunk({
          version: 1,
          transferId: "transfer-staging-1",
          sourceEnvironmentId: envLaptop,
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFile: rolloutFilenameAlpha,
          generation: 1,
          mode: "baseline",
          boundary: b1,
          baseOffsetBytes: 0,
          basePrefixSha256: sha256Hex(new Uint8Array(0)),
          chunkOffsetBytes: lastOffset,
          chunkLengthBytes: lastSlice.byteLength,
          totalBytes: payloadBytes.byteLength,
          finalSha256: sha,
          chunkSha256: sha256Hex(lastSlice),
          isLastChunk: true,
          dataBase64: Buffer.from(lastSlice).toString("base64"),
        });
        expect(finalAck.status).toBe("staged_rollout");

        const remainingChunks = (yield* fs.readDirectory(storeRoot, { recursive: true })).filter(
          (name) => name.endsWith(".enc") && name.includes("chunk-"),
        );
        expect(remainingChunks).toHaveLength(0);

        yield* store.receiveT3History(makeT3History(b1, 12));
        const recovered = yield* store.recoverReplica({
          sourceEnvironmentId: envLaptop,
          threadId: threadAlpha,
          targetCodexHome: path.join(dir, "recovered-codex"),
        });
        const recoveredContent = yield* fs.readFileString(recovered.rolloutPath);
        expect(recoveredContent).toBe(payload);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "provisions and reuses ServerSecretStore encryption key via layerMeshSessionReplicaStoreLive and blocks Home role",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "mesh-replica-secret-store-" });
        const stateDir = path.join(dir, "state");

        const baseEnvLayer = Layer.mergeAll(
          NodeServices.layer,
          testCryptoLayer,
          Layer.succeed(ServerConfig, {
            stateDir,
            secretsDir: path.join(stateDir, "secrets"),
          } as unknown as ServerConfig["Service"]),
          Layer.succeed(ServerEnvironmentIdentity, {
            getEnvironmentId: Effect.succeed(envS2),
          } as unknown as ServerEnvironmentIdentity["Service"]),
        );
        const secretLayer = ServerSecretStoreModule.layer.pipe(Layer.provideMerge(baseEnvLayer));
        const liveStoreLayer = layerMeshSessionReplicaStoreLive({ localRole: "compute" }).pipe(
          Layer.provideMerge(secretLayer),
        );

        const rolloutText = makeTurn1Rollout();
        const rolloutBytes = new TextEncoder().encode(rolloutText);
        const b1: ReplicaBoundary = {
          runId: RunId.make("run-secret-1"),
          runOrdinal: 1,
          eventSequence: 8,
          completedAt: 1_765_700_700_000,
        };

        const firstKeyHex = yield* Effect.gen(function* () {
          const secretStore = yield* ServerSecretStoreModule.ServerSecretStore;
          const store = yield* MeshSessionReplicaStore;
          const ack = yield* store.receiveChunk({
            version: 1,
            transferId: "transfer-secret-1",
            sourceEnvironmentId: envLaptop,
            threadId: threadAlpha,
            nativeThreadId: nativeIdAlpha,
            rolloutFile: rolloutFilenameAlpha,
            generation: 1,
            mode: "baseline",
            boundary: b1,
            baseOffsetBytes: 0,
            basePrefixSha256: sha256Hex(new Uint8Array(0)),
            chunkOffsetBytes: 0,
            chunkLengthBytes: rolloutBytes.byteLength,
            totalBytes: rolloutBytes.byteLength,
            finalSha256: sha256Hex(rolloutBytes),
            chunkSha256: sha256Hex(rolloutBytes),
            isLastChunk: true,
            dataBase64: Buffer.from(rolloutBytes).toString("base64"),
          });
          expect(ack.status).toBe("staged_rollout");
          yield* store.receiveT3History(makeT3History(b1, 2));
          const keyBytes = yield* secretStore.get(MESH_SESSION_REPLICA_ENCRYPTION_SECRET_NAME);
          expect(Option.isSome(keyBytes)).toBe(true);
          return Buffer.from(Option.getOrThrow(keyBytes)).toString("hex");
        }).pipe(Effect.provide(liveStoreLayer));

        yield* Effect.gen(function* () {
          const secretStore = yield* ServerSecretStoreModule.ServerSecretStore;
          const store = yield* MeshSessionReplicaStore;
          const keyBytes = yield* secretStore.get(MESH_SESSION_REPLICA_ENCRYPTION_SECRET_NAME);
          expect(Buffer.from(Option.getOrThrow(keyBytes)).toString("hex")).toBe(firstKeyHex);
          const recovered = yield* store.recoverReplica({
            sourceEnvironmentId: envLaptop,
            threadId: threadAlpha,
            targetCodexHome: path.join(dir, "recovered-after-restart"),
          });
          expect(yield* fs.readFileString(recovered.rolloutPath)).toBe(rolloutText);
        }).pipe(Effect.provide(liveStoreLayer));

        const homeStoreLayer = layerMeshSessionReplicaStoreLive({ localRole: "home" }).pipe(
          Layer.provideMerge(secretLayer),
        );
        yield* Effect.gen(function* () {
          const homeStore = yield* MeshSessionReplicaStore;
          expect(homeStore.isHomeRejected).toBe(true);
          const ack = yield* homeStore.receiveChunk({
            version: 1,
            transferId: "transfer-home-deny",
            sourceEnvironmentId: envLaptop,
            threadId: threadAlpha,
            nativeThreadId: nativeIdAlpha,
            rolloutFile: rolloutFilenameAlpha,
            generation: 1,
            mode: "baseline",
            boundary: b1,
            baseOffsetBytes: 0,
            basePrefixSha256: sha256Hex(new Uint8Array(0)),
            chunkOffsetBytes: 0,
            chunkLengthBytes: rolloutBytes.byteLength,
            totalBytes: rolloutBytes.byteLength,
            finalSha256: sha256Hex(rolloutBytes),
            chunkSha256: sha256Hex(rolloutBytes),
            isLastChunk: true,
            dataBase64: Buffer.from(rolloutBytes).toString("base64"),
          });
          expect(ack.status).toBe("rejected_home");
        }).pipe(Effect.provide(homeStoreLayer));
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "serves standalone replica HTTP routes with PeerLinks auth, rejects Home/read-only/unlinked, and completes round-trip",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "mesh-replica-http-" });
        const computeRoot = path.join(dir, "compute-store");
        const homeRoot = path.join(dir, "home-store");
        const sourceRollout = path.join(dir, rolloutFilenameAlpha);
        const rolloutContent = makeTurn1Rollout();
        yield* fs.writeFileString(sourceRollout, rolloutContent);

        const authLayer = Layer.succeed(McpClientAuthenticator, {
          authenticate: (request) => {
            const authHeader = request.headers.authorization ?? "";
            const token = authHeader.startsWith("Bearer ") ? authHeader.slice(7).trim() : "";
            if (["tok-linked-full", "tok-linked-readonly", "tok-unlinked"].includes(token)) {
              return Effect.succeed({
                environmentId: envS2,
                capabilities: new Set(),
                issuedAt: 0,
                requestNamespace: "replica",
                thread: undefined,
                client: {
                  sessionId: "peer-session",
                  label: "Laptop",
                  linked: token !== "tok-unlinked",
                  access: token === "tok-linked-readonly" ? "read-only" : "full-access",
                  linkExpiresAt: DateTime.makeUnsafe("2027-01-01T00:00:00.000Z"),
                },
              } satisfies McpInvocationScope);
            }
            return Effect.undefined;
          },
        });

        let enabled = false;
        const registry = Layer.succeed(ProviderInstanceRegistry, {
          getInstance: () =>
            Effect.succeed({ enabled, workspaceTools: { codexHome: computeRoot } }),
        } as unknown as ProviderInstanceRegistry["Service"]);
        const computeWeb = HttpRouter.toWebHandler(
          Layer.mergeAll(
            layerMeshSessionReplicaHttp.pipe(
              Layer.provide(registry),
              Layer.provide(
                layerMeshSessionReplicaStore({
                  rootDir: computeRoot,
                  localEnvironmentId: envS2,
                  localRole: "compute",
                  encryptionKey: testKey,
                }),
              ),
              Layer.provide(
                Layer.succeed(ServerEnvironmentIdentity, {
                  getEnvironmentId: Effect.succeed(envS2),
                } as unknown as ServerEnvironmentIdentity["Service"]),
              ),
              Layer.provide(testPeerTransferSupportLayer),
              Layer.provide(testCryptoLayer),
              Layer.provide(authLayer),
              Layer.provide(NodeServices.layer),
            ),
          ),
        );

        const homeWeb = HttpRouter.toWebHandler(
          Layer.mergeAll(
            layerMeshSessionReplicaHttp.pipe(
              Layer.provide(
                layerMeshSessionReplicaStore({
                  rootDir: homeRoot,
                  localEnvironmentId: envHome,
                  localRole: "home",
                  encryptionKey: testKey,
                }),
              ),
              Layer.provide(
                Layer.succeed(ServerEnvironmentIdentity, {
                  getEnvironmentId: Effect.succeed(envHome),
                } as unknown as ServerEnvironmentIdentity["Service"]),
              ),
              Layer.provide(testPeerTransferSupportLayer),
              Layer.provide(testCryptoLayer),
              Layer.provide(authLayer),
              Layer.provide(NodeServices.layer),
            ),
          ),
        );

        try {
          const unauthRes = yield* Effect.promise(() =>
            computeWeb.handler(new Request(`http://s2.local${MESH_SESSION_REPLICA_STATUS_PATH}`)),
          );
          expect(unauthRes.status).toBe(401);

          const unlinkedRes = yield* Effect.promise(() =>
            computeWeb.handler(
              new Request(`http://s2.local${MESH_SESSION_REPLICA_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-unlinked",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                },
              }),
            ),
          );
          expect(unlinkedRes.status).toBe(403);

          const readonlyRes = yield* Effect.promise(() =>
            computeWeb.handler(
              new Request(`http://s2.local${MESH_SESSION_REPLICA_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-readonly",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                },
              }),
            ),
          );
          expect(readonlyRes.status).toBe(403);

          const homeStatusRes = yield* Effect.promise(() =>
            homeWeb.handler(
              new Request(`http://home.local${MESH_SESSION_REPLICA_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-full",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                },
              }),
            ),
          );
          expect(homeStatusRes.status).toBe(403);
          const homeStatusBody = (yield* Effect.promise(() => homeStatusRes.json())) as {
            isHomeRejected?: boolean;
          };
          expect(homeStatusBody.isHomeRejected).toBe(true);

          const recordedOutcomes: Array<{ envId: string; outcome: string }> = [];
          const recordedExpiries: Array<{ envId: string; expiresAt: string }> = [];

          const peerLinksMock = {
            get: (envId: EnvironmentId) =>
              envId === envS2
                ? Effect.succeedSome({
                    environmentId: envS2,
                    name: "Server 2",
                    url: "http://s2.local",
                    clientId: "peer-s2",
                    access: "full-access" as const,
                    linkedAt: "2026-12-14T00:00:00.000Z",
                    expiresAt: null,
                  })
                : Effect.succeedNone,
            resolve: (envId: EnvironmentId) =>
              envId === envS2
                ? Effect.succeed({ url: "http://s2.local", token: "tok-linked-full" })
                : Effect.die("unknown peer"),
            recordOutcome: (envId: EnvironmentId, outcome: { ok?: boolean; error?: string }) =>
              Effect.sync(() => {
                recordedOutcomes.push({
                  envId,
                  outcome: outcome.error ? outcome.error : "ok",
                });
              }),
            recordExpiry: (envId: EnvironmentId, expiresAt: string) =>
              Effect.sync(() => {
                recordedExpiries.push({ envId, expiresAt });
              }),
          } as unknown as PeerLinks["Service"];

          let misrouted = true;
          let posted = 0;
          const customFetch: typeof globalThis.fetch = async (input, init) => {
            const req = input instanceof Request ? input : new Request(String(input), init);
            if (req.method === "POST") posted++;
            const res = await (misrouted ? homeWeb : computeWeb).handler(req);
            const headers = new Headers(res.headers);
            headers.set(LINK_EXPIRES_AT_HEADER, "2027-01-01T00:00:00.000Z");
            return new Response(await res.arrayBuffer(), {
              status: res.status,
              headers,
            });
          };

          const transport = yield* makePeerLinksReplicaTransport({
            stateDir: dir,
          }).pipe(
            Effect.provide(
              Layer.mergeAll(
                Layer.succeed(PeerLinks, peerLinksMock),
                FetchHttpClient.layer.pipe(
                  Layer.provide(Layer.succeed(FetchHttpClient.Fetch, customFetch)),
                ),
              ),
            ),
          );

          const sender = yield* makeMeshSessionReplicaService({
            localEnvironmentId: envLaptop,
            rootDir: path.join(dir, "sender"),
            chunkSizeBytes: 384,
            transport,
          });

          const b1: ReplicaBoundary = {
            runId: RunId.make("run-http-1"),
            runOrdinal: 1,
            eventSequence: 10,
            completedAt: 1_765_700_800_000,
          };
          const rejected = yield* Effect.result(
            transport.sendT3History(envS2, makeT3History(b1, 5)),
          );
          expect(rejected._tag).toBe("Failure");
          expect(posted).toBe(0);
          misrouted = false;
          expect(
            (yield* Effect.result(transport.sendT3History(envS2, makeT3History(b1, 5))))._tag,
          ).toBe("Failure");
          expect(posted).toBe(0);
          enabled = true;
          const replicated = yield* sender.replicateCompletedTurn({
            threadId: threadAlpha,
            nativeThreadId: nativeIdAlpha,
            rolloutFilePath: sourceRollout,
            runStatus: "completed",
            t3History: makeT3History(b1, 5),
            candidates: [
              {
                environmentId: envS2,
                role: "compute",
                online: true,
                fullAccess: true,
                hasNativeProvider: true,
                priority: 80,
              },
            ],
          });
          expect(replicated.status).toBe("replicated");
          expect(
            recordedOutcomes.some((entry) => entry.envId === envS2 && entry.outcome === "ok"),
          ).toBe(true);
          expect(recordedExpiries.some((entry) => entry.envId === envS2)).toBe(true);

          const statusRes = yield* transport.queryStatus(envS2, {
            sourceEnvironmentId: envLaptop,
            threadId: threadAlpha,
          });
          expect(statusRes.isHomeRejected).toBe(false);
          expect(statusRes.snapshot).not.toBeNull();
          expect(statusRes.snapshot?.threadId).toBe(threadAlpha);
          expect(statusRes.snapshot?.committedBoundary.runOrdinal).toBe(1);
        } finally {
          yield* Effect.promise(() => computeWeb.dispose());
          yield* Effect.promise(() => homeWeb.dispose());
        }
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "blocks PeerLinks transport before any network I/O for Home targets, revoked nodes, and read-only peers",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "mesh-replica-guard-" });
        let fetchCalls = 0;
        const countingFetch: typeof globalThis.fetch = async () => {
          fetchCalls += 1;
          return new Response("unexpected", { status: 500 });
        };

        const envReadOnly = EnvironmentId.make("env-readonly-compute");
        const peerLinksMock = {
          get: (envId: EnvironmentId) => {
            if (envId === envHome) {
              return Effect.succeedSome({
                environmentId: envHome,
                name: "Home",
                url: "http://home.local",
                clientId: "peer-home",
                access: "full-access" as const,
                linkedAt: "2026-12-14T00:00:00.000Z",
                expiresAt: null,
              });
            }
            if (envId === envS1) {
              return Effect.succeedSome({
                environmentId: envS1,
                name: "Revoked S1",
                url: "http://s1.local",
                clientId: "peer-s1",
                access: "full-access" as const,
                linkedAt: "2026-12-14T00:00:00.000Z",
                expiresAt: "1969-12-31T00:00:00.000Z",
              });
            }
            if (envId === envReadOnly) {
              return Effect.succeedSome({
                environmentId: envReadOnly,
                name: "RO Compute",
                url: "http://ro.local",
                clientId: "peer-ro",
                access: "read-only" as const,
                linkedAt: "2026-12-14T00:00:00.000Z",
                expiresAt: null,
              });
            }
            return Effect.succeedNone;
          },
          resolve: () => Effect.succeed({ url: "http://unused.local", token: "tok" }),
          recordOutcome: () => Effect.void,
          recordExpiry: () => Effect.void,
        } as unknown as PeerLinks["Service"];

        const transport = yield* makePeerLinksReplicaTransport({
          stateDir: dir,
          homeEnvironmentIds: [envHome],
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              Layer.succeed(PeerLinks, peerLinksMock),
              FetchHttpClient.layer.pipe(
                Layer.provide(Layer.succeed(FetchHttpClient.Fetch, countingFetch)),
              ),
            ),
          ),
        );

        const b1: ReplicaBoundary = {
          runId: RunId.make("run-guard-1"),
          runOrdinal: 1,
          eventSequence: 1,
          completedAt: 1_765_700_900_000,
        };
        const bytes = new TextEncoder().encode('{"type":"session_meta"}\n');
        const frame: RolloutChunkFrame = {
          version: 1,
          transferId: "transfer-guard-1",
          sourceEnvironmentId: envLaptop,
          threadId: threadAlpha,
          nativeThreadId: nativeIdAlpha,
          rolloutFile: rolloutFilenameAlpha,
          generation: 1,
          mode: "baseline",
          boundary: b1,
          baseOffsetBytes: 0,
          basePrefixSha256: sha256Hex(new Uint8Array(0)),
          chunkOffsetBytes: 0,
          chunkLengthBytes: bytes.byteLength,
          totalBytes: bytes.byteLength,
          finalSha256: sha256Hex(bytes),
          chunkSha256: sha256Hex(bytes),
          isLastChunk: true,
          dataBase64: Buffer.from(bytes).toString("base64"),
        };

        const homeErr = yield* Effect.result(transport.sendChunk(envHome, frame));
        expect(Result.isFailure(homeErr)).toBe(true);

        const revokedErr = yield* Effect.result(transport.sendChunk(envS1, frame));
        expect(Result.isFailure(revokedErr)).toBe(true);

        const roErr = yield* Effect.result(transport.sendChunk(envReadOnly, frame));
        expect(Result.isFailure(roErr)).toBe(true);

        expect(fetchCalls).toBe(0);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "captures real completed-turn T3 history, SQLite command receipts, and rollout via MeshSessionReplicaCoordinator and recovers for C2",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "mesh-replica-coord-" });
        const sourceStateDir = path.join(dir, "source-state");
        const receiverStateDir = path.join(dir, "receiver-state");
        const sourceCodexHome = path.join(dir, "source-codex");
        const recoveryCodexHome = path.join(dir, "recovery-codex");
        const sessionsDir = path.join(sourceCodexHome, "sessions", "2026", "12", "14");
        yield* fs.makeDirectory(sessionsDir, { recursive: true });
        const sourceRolloutPath = path.join(sessionsDir, rolloutFilenameAlpha);
        const rolloutContent = makeTurn1Rollout();
        yield* fs.writeFileString(sourceRolloutPath, rolloutContent);

        const receiverAuthLayer = Layer.succeed(McpClientAuthenticator, {
          authenticate: (request) => {
            const authHeader = request.headers.authorization ?? "";
            const token = authHeader.startsWith("Bearer ") ? authHeader.slice(7).trim() : "";
            return token === "tok-coord-full"
              ? Effect.succeed({
                  environmentId: envS2,
                  capabilities: new Set(),
                  issuedAt: 0,
                  requestNamespace: "replica",
                  thread: undefined,
                  client: {
                    sessionId: "peer-laptop",
                    label: "Laptop",
                    linked: true,
                    access: "full-access",
                  },
                } satisfies McpInvocationScope)
              : Effect.undefined;
          },
        });

        const receiverBaseLayer = Layer.mergeAll(
          NodeServices.layer,
          testCryptoLayer,
          testPeerTransferSupportLayer,
          Layer.succeed(ServerConfig, {
            stateDir: receiverStateDir,
            secretsDir: path.join(receiverStateDir, "secrets"),
          } as unknown as ServerConfig["Service"]),
          Layer.succeed(ServerEnvironmentIdentity, {
            getEnvironmentId: Effect.succeed(envS2),
          } as unknown as ServerEnvironmentIdentity["Service"]),
          receiverAuthLayer,
        );
        const receiverSecretLayer = ServerSecretStoreModule.layer.pipe(
          Layer.provideMerge(receiverBaseLayer),
        );
        const receiverStoreLayer = layerMeshSessionReplicaStoreLive({
          localRole: "compute",
        }).pipe(Layer.provideMerge(receiverSecretLayer));

        const receiverWeb = HttpRouter.toWebHandler(
          layerMeshSessionReplicaHttp.pipe(
            Layer.provide(
              Layer.succeed(ProviderInstanceRegistry, {
                getInstance: () =>
                  Effect.succeed({ enabled: true, workspaceTools: { codexHome: dir } }),
              } as unknown as ProviderInstanceRegistry["Service"]),
            ),
            Layer.provide(receiverStoreLayer),
          ),
        );

        try {
          const sqliteLayer = NodeSqliteClient.layer({
            filename: path.join(dir, "orchestration.sqlite"),
          });
          yield* Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            yield* seedRealApplicationEvents({
              sql,
              threadId: threadAlpha,
              projectId: ProjectId.make("proj-coord"),
            });
            yield* sql`DELETE FROM orchestration_command_receipts`;
            yield* sql`
              INSERT INTO orchestration_command_receipts (
                command_id, aggregate_kind, aggregate_id, command_type,
                accepted_at, result_sequence, status, error
              ) VALUES
                ('cmd-coord-1', 'thread', ${threadAlpha}, 'thread.turn.start', '2026-12-14T10:00:00.000Z', 3, 'accepted', NULL),
                ('cmd-coord-2', 'thread', ${threadAlpha}, 'thread.approval.respond', '2026-12-14T10:01:00.000Z', 7, 'rejected', 'expired')
            `;
          }).pipe(Effect.provide(sqliteLayer));

          const threadManagementMock = {
            getThreadRecords: (threadId: ThreadId) =>
              threadId === threadAlpha
                ? Effect.succeed({
                    thread: {
                      id: threadAlpha,
                      projectId: ProjectId.make("proj-coord"),
                      title: "Coordinator Thread",
                      deletedAt: null,
                      branch: "mesh/c1-replica",
                      worktreePath: "/workspace/alpha-wt",
                      workspaceBindings: [
                        {
                          environmentId: envLaptop,
                          workspaceRoot: "/workspace/alpha",
                          branch: "mesh/c1-replica",
                          worktreePath: "/workspace/alpha-wt",
                        },
                      ],
                    },
                    runtimeRequests: [
                      {
                        id: "req-1",
                        kind: "approval" as const,
                        status: "pending" as const,
                      },
                    ],
                    subagents: [],
                    checkpointScopes: [
                      {
                        runId: RunId.make("run-coord-1"),
                        cwd: "/workspace/alpha-wt",
                      },
                    ],
                    runs: [
                      {
                        id: RunId.make("run-coord-0"),
                        ordinal: 0,
                        status: "running" as const,
                        providerInstanceId: MESH_CODEX.instanceId,
                        modelSelection: { instanceId: MESH_CODEX.instanceId, model: "gpt-5.4" },
                        providerThreadId: "pt-coord-1",
                        completedAt: null,
                      },
                      {
                        id: RunId.make("run-coord-1"),
                        ordinal: 1,
                        status: "completed" as const,
                        providerInstanceId: MESH_CODEX.instanceId,
                        modelSelection: { instanceId: MESH_CODEX.instanceId, model: "gpt-5.4" },
                        providerThreadId: "pt-coord-1",
                        completedAt: DateTime.makeUnsafe("2026-12-14T10:01:00.000Z"),
                      },
                    ],
                    providerThreads: [
                      {
                        id: "pt-coord-1",
                        providerInstanceId: MESH_CODEX.instanceId,
                        nativeThreadRef: { nativeId: nativeIdAlpha },
                      },
                    ],
                    messages: [
                      {
                        id: MessageId.make("msg-1"),
                        role: "user" as const,
                        text: "Replicate this completed turn",
                        turnId: null,
                        streaming: false,
                        createdAt: DateTime.makeUnsafe("2026-12-14T10:00:00.000Z"),
                        updatedAt: DateTime.makeUnsafe("2026-12-14T10:00:00.000Z"),
                        attachments: [
                          {
                            type: "image" as const,
                            id: "att-1",
                            name: "diagram.png",
                            mimeType: "image/png",
                            sizeBytes: 2048,
                          },
                        ],
                      },
                      {
                        id: MessageId.make("msg-2"),
                        role: "assistant" as const,
                        text: "Turn completed and ready for replication.",
                        turnId: null,
                        streaming: false,
                        createdAt: DateTime.makeUnsafe("2026-12-14T10:00:05.000Z"),
                        updatedAt: DateTime.makeUnsafe("2026-12-14T10:00:05.000Z"),
                      },
                    ],
                  })
                : Effect.succeed(null),
            getThreadSnapshot: (threadId: ThreadId) =>
              threadId === threadAlpha
                ? Effect.succeed({
                    id: threadAlpha,
                    snapshotSequence: 100,
                    projectId: ProjectId.make("proj-coord"),
                    session: {
                      providerName: "codex",
                      providerSessionId: nativeIdAlpha,
                      status: "ready",
                    },
                    pendingWork: {
                      activeApprovals: [{ requestId: "req-1", status: "pending" }],
                      activeUserInputs: [],
                      queuedItems: [],
                      activePlan: null,
                      proposedPlans: [],
                    },
                  })
                : Effect.succeed(null),
          } as unknown as ThreadManagementService["Service"];

          const providerRegistryMock = {
            getInstance: (instanceId: string) =>
              instanceId === MESH_CODEX.instanceId
                ? Effect.succeed({
                    enabled: true,
                    workspaceTools: {
                      codexHome: sourceCodexHome,
                      nativeThreadPath: (nativeId: string) =>
                        Effect.succeed(nativeId === nativeIdAlpha ? sourceRolloutPath : null),
                    },
                  })
                : Effect.succeed(null),
          } as unknown as ProviderInstanceRegistry["Service"];

          const peerLinksMock = {
            enabled: Effect.succeed(true),
            listStored: Effect.succeed([
              {
                environmentId: envHome,
                name: "Home",
                url: "http://home.local",
                clientId: "peer-home",
                access: "full-access" as const,
                linkedAt: "2026-12-14T00:00:00.000Z",
                expiresAt: DateTime.makeUnsafe("2027-01-01T00:00:00.000Z"),
                lastError: null,
                lastErrorAt: null,
              },
              {
                environmentId: envS2,
                name: "Server 2",
                url: "http://s2.local",
                clientId: "peer-s2",
                access: "full-access" as const,
                linkedAt: "2026-12-14T00:00:00.000Z",
                expiresAt: DateTime.makeUnsafe("2027-01-01T00:00:00.000Z"),
                lastOkAt: "2026-12-14T09:59:00.000Z",
                lastError: null,
                lastErrorAt: null,
              },
            ]),
            get: (envId: EnvironmentId) =>
              envId === envS2
                ? Effect.succeedSome({
                    environmentId: envS2,
                    name: "Server 2",
                    url: "http://s2.local",
                    clientId: "peer-s2",
                    access: "full-access" as const,
                    linkedAt: "2026-12-14T00:00:00.000Z",
                    expiresAt: null,
                  })
                : Effect.succeedNone,
            resolve: (envId: EnvironmentId) =>
              envId === envS2
                ? Effect.succeed({ url: "http://s2.local", token: "tok-coord-full" })
                : Effect.die("unknown peer"),
            recordOutcome: () => Effect.void,
            recordExpiry: () => Effect.void,
          } as unknown as PeerLinks["Service"];

          const customFetch: typeof globalThis.fetch = async (input, init) => {
            const req = input instanceof Request ? input : new Request(String(input), init);
            return receiverWeb.handler(req);
          };

          const sourceBaseLayer = Layer.mergeAll(
            NodeServices.layer,
            testCryptoLayer,
            sqliteLayer,
            Layer.succeed(ServerConfig, {
              stateDir: sourceStateDir,
              secretsDir: path.join(sourceStateDir, "secrets"),
            } as unknown as ServerConfig["Service"]),
            Layer.succeed(ServerEnvironmentIdentity, {
              getEnvironmentId: Effect.succeed(envLaptop),
            } as unknown as ServerEnvironmentIdentity["Service"]),
            Layer.succeed(ThreadManagementService, threadManagementMock),
            Layer.succeed(ProviderInstanceRegistry, providerRegistryMock),
            Layer.succeed(PeerLinks, peerLinksMock),
            FetchHttpClient.layer.pipe(
              Layer.provide(Layer.succeed(FetchHttpClient.Fetch, customFetch)),
            ),
          );
          const sourceSecretLayer = ServerSecretStoreModule.layer.pipe(
            Layer.provideMerge(sourceBaseLayer),
          );
          const sourceCoordLayer = layerMeshSessionReplicaLive({
            localRole: "compute",
            chunkSizeBytes: 512,
            homeEnvironmentIds: [envHome],
          }).pipe(Layer.provideMerge(sourceSecretLayer));

          yield* Effect.gen(function* () {
            const coordinator = yield* MeshSessionReplicaCoordinator;
            const runningResult = yield* coordinator.onCompletedTurn({
              threadId: threadAlpha,
              runId: RunId.make("run-coord-0"),
            });
            expect(runningResult.status).toBe("skipped");

            const hookResult = yield* coordinator.onCompletedTurn({
              threadId: threadAlpha,
              runId: RunId.make("run-coord-1"),
            });
            expect(hookResult.status).toBe("replicated");
            if (hookResult.status !== "replicated") return;
            expect(hookResult.targetEnvironmentId).toBe(envS2);
            const db = yield* SqlClient.SqlClient;
            yield* db`ALTER TABLE orchestration_command_receipts RENAME TO unavailable_receipts`;
            const failure = yield* coordinator
              .collectCompletedTurnSnapshot({ threadId: threadAlpha })
              .pipe(Effect.result);
            expect(failure._tag).toBe("Failure");
          }).pipe(Effect.provide(sourceCoordLayer));

          const receiverCoordLayer = layerMeshSessionReplicaLive({
            localRole: "compute",
            homeEnvironmentIds: [envHome],
          }).pipe(
            Layer.provideMerge(
              Layer.mergeAll(
                receiverSecretLayer,
                Layer.succeed(PeerLinks, peerLinksMock),
                Layer.succeed(ThreadManagementService, threadManagementMock),
                Layer.succeed(ProviderInstanceRegistry, providerRegistryMock),
                FetchHttpClient.layer.pipe(
                  Layer.provide(Layer.succeed(FetchHttpClient.Fetch, customFetch)),
                ),
              ),
            ),
          );

          yield* Effect.gen(function* () {
            const receiverCoord = yield* MeshSessionReplicaCoordinator;
            const recovered = yield* receiverCoord.recoverReplicaForContinuation({
              sourceEnvironmentId: envLaptop,
              threadId: threadAlpha,
              targetCodexHome: recoveryCodexHome,
            });
            expect(yield* fs.readFileString(recovered.rolloutPath)).toBe(rolloutContent);
            expect(recovered.t3History.messages).toHaveLength(2);
            expect(recovered.t3History.applicationEvents).toBeDefined();
            expect((recovered.t3History.applicationEvents ?? []).length).toBeGreaterThanOrEqual(3);
            expect(recovered.t3History.attachmentDependencies).toHaveLength(1);
            expect(recovered.t3History.attachmentDependencies[0]?.mediaId).toBe("att-1");
            expect(recovered.t3History.commandReceipts).toHaveLength(2);
            expect(recovered.t3History.commandReceipts[0]?.commandId).toBe(
              CommandId.make("cmd-coord-1"),
            );
            expect(recovered.t3History.commandReceipts[1]?.status).toBe("rejected");
            expect(recovered.t3History.pendingWork).toHaveLength(1);
            expect(recovered.t3History.pendingWork[0]?.id).toBe("req-1");
            expect(recovered.t3History.pendingWork[0]?.kind).toBe("approval");
            expect(recovered.t3History.workspaceBindings).toHaveLength(1);
            expect(recovered.t3History.workspaceBindings[0]?.isPrimary).toBe(true);
          }).pipe(Effect.provide(receiverCoordLayer));
        } finally {
          yield* Effect.promise(() => receiverWeb.dispose());
        }
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  const decodeApplicationEvent = Schema.decodeSync(
    Schema.fromJsonString(OrchestrationV2DomainEventJson),
  );

  const seedRealApplicationEvents = Effect.fn("test.seedRealApplicationEvents")(function* (input: {
    readonly sql: SqlClient.SqlClient;
    readonly threadId: ThreadId;
    readonly projectId: ProjectId;
  }) {
    yield* runMigrations().pipe(Effect.provideService(SqlClient.SqlClient, input.sql));
    const now = DateTime.makeUnsafe("2026-12-14T10:00:00.000Z");
    const driver = ProviderDriverKind.make("codex");
    const threadPayload: OrchestrationV2AppThread = {
      id: input.threadId,
      projectId: input.projectId,
      title: "Coordinator Thread",
      providerInstanceId: MESH_CODEX.instanceId,
      modelSelection: { instanceId: MESH_CODEX.instanceId, model: "gpt-5.4" },
      createdBy: "user",
      creationSource: "web",
      runtimeMode: "approval-required",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: ProviderThreadId.make("pt-coord-1"),
      lineage: { rootThreadId: input.threadId, parentThreadId: null, relationshipToParent: null },
      forkedFrom: null,
      createdAt: now,
      updatedAt: now,
      archivedAt: null,
      deletedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: now,
    };
    const appended = yield* Effect.gen(function* () {
      const store = yield* ApplicationEvents.OrchestrationEventStore;
      return yield* store.appendAgentEvents({
        commandId: CommandId.make("cmd-app-1"),
        events: [
          {
            id: EventId.make("evt-e3-1"),
            threadId: input.threadId,
            occurredAt: now,
            type: "thread.created",
            payload: threadPayload,
          },
          {
            id: EventId.make("evt-e3-2"),
            threadId: input.threadId,
            occurredAt: now,
            type: "message.updated",
            payload: {
              id: MessageId.make("msg-1"),
              threadId: input.threadId,
              runId: null,
              nodeId: null,
              role: "user",
              text: "Replicate this completed turn",
              attachments: [],
              streaming: false,
              createdAt: now,
              updatedAt: now,
              createdBy: "user",
              creationSource: "web",
            },
          },
          {
            id: EventId.make("evt-e3-3"),
            threadId: input.threadId,
            occurredAt: now,
            type: "provider-thread.updated",
            payload: {
              id: ProviderThreadId.make("pt-coord-1"),
              driver,
              providerInstanceId: MESH_CODEX.instanceId,
              providerSessionId: null,
              appThreadId: input.threadId,
              ownerNodeId: null,
              nativeThreadRef: { driver, nativeId: nativeIdAlpha, strength: "strong" },
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: 1,
              lastRunOrdinal: 1,
              handoffIds: [],
              forkedFrom: null,
              pendingBackgroundTasks: [],
              contextUsage: null,
              nativeMetadata: null,
              goal: null,
              createdAt: now,
              updatedAt: now,
            },
          },
        ],
      });
    }).pipe(
      Effect.provide(ApplicationEvents.layer),
      Effect.provideService(SqlClient.SqlClient, input.sql),
    );
    const boundarySequence = appended.at(-1)!.sequence;
    yield* input.sql`
      INSERT INTO orchestration_command_receipts (
        command_id, aggregate_kind, aggregate_id, command_type,
        accepted_at, result_sequence, status, error
      ) VALUES (
        'cmd-app-1', 'thread', ${input.threadId}, 'thread.turn.start',
        '2026-12-14T10:00:00.000Z', ${boundarySequence}, 'accepted', NULL
      )
    `;
    const laterEvents = yield* Effect.gen(function* () {
      const store = yield* ApplicationEvents.OrchestrationEventStore;
      return yield* store.appendAgentEvents({
        commandId: CommandId.make("cmd-app-future"),
        events: [
          {
            id: EventId.make("evt-e3-future"),
            threadId: input.threadId,
            occurredAt: now,
            type: "message.updated",
            payload: {
              id: MessageId.make("msg-future"),
              threadId: input.threadId,
              runId: null,
              nodeId: null,
              role: "user",
              text: "Next turn event beyond boundary",
              attachments: [],
              streaming: false,
              createdAt: now,
              updatedAt: now,
              createdBy: "user",
              creationSource: "web",
            },
          },
        ],
      });
    }).pipe(
      Effect.provide(ApplicationEvents.layer),
      Effect.provideService(SqlClient.SqlClient, input.sql),
    );
    return { boundarySequence, futureSequence: laterEvents[0]!.sequence };
  });

  it.live(
    "preserves real bounded applicationEvents during regular replication and avoids next-turn rollout tearing while keeping locks free during network I/O",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "mesh-replica-e3-integrity-" });
        const sourceStateDir = path.join(dir, "source-state");
        const receiverStateDir = path.join(dir, "receiver-state");
        const sourceCodexHome = path.join(dir, "source-codex");
        const recoveryCodexHome = path.join(dir, "recovery-codex");
        const sessionsDir = path.join(sourceCodexHome, "sessions", "2026", "12", "14");
        yield* fs.makeDirectory(sessionsDir, { recursive: true });
        const sourceRolloutPath = path.join(sessionsDir, rolloutFilenameAlpha);
        const turn1Rollout = makeTurn1Rollout();
        yield* fs.writeFileString(sourceRolloutPath, turn1Rollout);

        const sqliteLayer = NodeSqliteClient.layer({
          filename: path.join(dir, "orchestration.sqlite"),
        });
        const projectId = ProjectId.make("proj-e3-integrity");
        const { boundarySequence } = yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          return yield* seedRealApplicationEvents({ sql, threadId: threadAlpha, projectId });
        }).pipe(Effect.provide(sqliteLayer));

        const receiverStore = yield* makeMeshSessionReplicaStore({
          rootDir: receiverStateDir,
          localEnvironmentId: envS2,
          localRole: "compute",
          encryptionKey: testKey,
        });
        const chunkStarted = yield* Deferred.make<void>();
        const releaseChunk = yield* Deferred.make<void>();
        let blockedFirstChunk = false;

        const pausingTransport: MeshSessionReplicaTransport = {
          sendChunk: (_target, frame) =>
            Effect.gen(function* () {
              if (!blockedFirstChunk) {
                blockedFirstChunk = true;
                yield* Deferred.succeed(chunkStarted, undefined);
                yield* Deferred.await(releaseChunk);
              }
              return yield* receiverStore.receiveChunk(frame);
            }),
          sendT3History: (_target, record) => receiverStore.receiveT3History(record),
        };

        const threadManagementMock = {
          getThreadRecords: (threadId: ThreadId) =>
            threadId === threadAlpha
              ? Effect.succeed({
                  thread: {
                    id: threadAlpha,
                    projectId,
                    title: "Coordinator Thread",
                    deletedAt: null,
                    branch: "mesh/e3",
                    worktreePath: "/workspace/e3-wt",
                  },
                  runtimeRequests: [],
                  subagents: [],
                  checkpointScopes: [{ runId: RunId.make("run-e3-1"), cwd: "/workspace/e3-wt" }],
                  runs: [
                    {
                      id: RunId.make("run-e3-1"),
                      ordinal: 1,
                      status: "completed" as const,
                      providerInstanceId: MESH_CODEX.instanceId,
                      modelSelection: { instanceId: MESH_CODEX.instanceId, model: "gpt-5.4" },
                      providerThreadId: "pt-coord-1",
                      completedAt: DateTime.makeUnsafe("2026-12-14T10:01:00.000Z"),
                    },
                  ],
                  providerThreads: [
                    {
                      id: "pt-coord-1",
                      providerInstanceId: MESH_CODEX.instanceId,
                      nativeThreadRef: { nativeId: nativeIdAlpha },
                    },
                  ],
                  messages: [
                    {
                      id: MessageId.make("msg-1"),
                      role: "user" as const,
                      text: "Replicate this completed turn",
                      turnId: null,
                      streaming: false,
                      createdAt: DateTime.makeUnsafe("2026-12-14T10:00:00.000Z"),
                      updatedAt: DateTime.makeUnsafe("2026-12-14T10:00:00.000Z"),
                    },
                  ],
                })
              : Effect.succeed(null),
          getThreadSnapshot: (threadId: ThreadId) =>
            threadId === threadAlpha
              ? Effect.succeed({ id: threadAlpha, snapshotSequence: boundarySequence, projectId })
              : Effect.succeed(null),
        } as unknown as ThreadManagementService["Service"];

        const providerRegistryMock = {
          getInstance: (instanceId: string) =>
            instanceId === MESH_CODEX.instanceId
              ? Effect.succeed({
                  enabled: true,
                  workspaceTools: {
                    codexHome: sourceCodexHome,
                    nativeThreadPath: (nativeId: string) =>
                      Effect.succeed(nativeId === nativeIdAlpha ? sourceRolloutPath : null),
                  },
                })
              : Effect.succeed(null),
        } as unknown as ProviderInstanceRegistry["Service"];

        const peerLinksMock = {
          enabled: Effect.succeed(true),
          listStored: Effect.succeed([]),
        } as unknown as PeerLinks["Service"];

        const sourceBaseLayer = Layer.mergeAll(
          NodeServices.layer,
          testCryptoLayer,
          sqliteLayer,
          Layer.succeed(ServerConfig, {
            stateDir: sourceStateDir,
            secretsDir: path.join(sourceStateDir, "secrets"),
          } as unknown as ServerConfig["Service"]),
          Layer.succeed(ServerEnvironmentIdentity, {
            getEnvironmentId: Effect.succeed(envLaptop),
          } as unknown as ServerEnvironmentIdentity["Service"]),
          Layer.succeed(ThreadManagementService, threadManagementMock),
          Layer.succeed(ProviderInstanceRegistry, providerRegistryMock),
          Layer.succeed(PeerLinks, peerLinksMock),
          FetchHttpClient.layer,
        );
        const sourceSecretLayer = ServerSecretStoreModule.layer.pipe(
          Layer.provideMerge(sourceBaseLayer),
        );
        const sourceCoordLayer = layerMeshSessionReplicaLive({
          localRole: "compute",
          chunkSizeBytes: 512,
          transportOverride: pausingTransport,
        }).pipe(Layer.provideMerge(sourceSecretLayer));

        const candidates: ReadonlyArray<ReplicaCandidateNode> = [
          {
            environmentId: envS2,
            role: "compute",
            online: true,
            fullAccess: true,
            hasNativeProvider: true,
            priority: 100,
          },
        ];

        yield* Effect.gen(function* () {
          const coordinator = yield* MeshSessionReplicaCoordinator;
          const fiber = yield* Effect.forkChild(
            coordinator.onCompletedTurn({
              threadId: threadAlpha,
              runId: RunId.make("run-e3-1"),
              candidatesOverride: candidates,
            }),
          );
          yield* Effect.gen(function* () {
            yield* Deferred.await(chunkStarted);

            const tornTurn2Rollout = turn1Rollout + makeTurn2Delta();
            yield* fs.writeFileString(sourceRolloutPath, tornTurn2Rollout);

            const concurrentLag = yield* coordinator
              .getLagStatus(threadAlpha)
              .pipe(Effect.timeoutOption("500 millis"));
            expect(Option.isSome(concurrentLag)).toBe(true);

            const concurrentCapture = yield* coordinator
              .collectCompletedTurnSnapshot({
                threadId: threadAlpha,
                runId: RunId.make("run-e3-1"),
              })
              .pipe(Effect.timeoutOption("500 millis"));
            expect(Option.isSome(concurrentCapture)).toBe(true);

            yield* Deferred.succeed(releaseChunk, undefined);
            const replicated = yield* Fiber.join(fiber);
            expect(replicated.status).toBe("replicated");
          }).pipe(Effect.ensuring(Deferred.succeed(releaseChunk, undefined)));
        }).pipe(Effect.provide(sourceCoordLayer));

        const recovered = yield* receiverStore.recoverReplica({
          sourceEnvironmentId: envLaptop,
          threadId: threadAlpha,
          targetCodexHome: recoveryCodexHome,
        });
        expect(yield* fs.readFileString(recovered.rolloutPath)).toBe(turn1Rollout);
        expect(recovered.t3History.applicationEvents).toBeDefined();
        const decodedEvents = (recovered.t3History.applicationEvents ?? []).map((line) =>
          decodeApplicationEvent(line),
        );
        expect(decodedEvents.map((event) => event.id)).toEqual([
          EventId.make("evt-e3-1"),
          EventId.make("evt-e3-2"),
          EventId.make("evt-e3-3"),
        ]);
        expect(decodedEvents[0]?.type).toBe("thread.created");
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "never copies CODEX_HOME into workspaceBindings and resolves real project workspace roots instead",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "mesh-replica-e3-cwd-" });
        const sourceStateDir = path.join(dir, "source-state");
        const sourceCodexHome = path.join(dir, "source-codex");
        const sessionsDir = path.join(sourceCodexHome, "sessions", "2026", "12", "14");
        yield* fs.makeDirectory(sessionsDir, { recursive: true });
        const sourceRolloutPath = path.join(sessionsDir, rolloutFilenameAlpha);
        const rolloutWithCodexCwd =
          [
            JSON.stringify({
              timestamp: "2026-12-14T10:00:00.000Z",
              type: "session_meta",
              payload: { id: nativeIdAlpha, cwd: sourceCodexHome },
            }),
            JSON.stringify({
              timestamp: "2026-12-14T10:00:01.000Z",
              type: "event_msg",
              payload: { type: "turn_complete", turn_id: "turn-1" },
            }),
          ].join("\n") + "\n";
        yield* fs.writeFileString(sourceRolloutPath, rolloutWithCodexCwd);

        const sqliteLayer = NodeSqliteClient.layer({
          filename: path.join(dir, "orchestration.sqlite"),
        });
        const primaryProjectId = ProjectId.make("proj-e3-primary");
        const extraProjectId = ProjectId.make("proj-e3-extra");
        const { boundarySequence } = yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          return yield* seedRealApplicationEvents({
            sql,
            threadId: threadAlpha,
            projectId: primaryProjectId,
          });
        }).pipe(Effect.provide(sqliteLayer));

        let projectRoots = new Map<ProjectId, string>();
        let threadWorktreePath: string | null = null;
        let checkpointScopeCwd: string | null = null;

        const threadManagementMock = {
          getThreadRecords: (threadId: ThreadId) =>
            threadId === threadAlpha
              ? Effect.succeed({
                  thread: {
                    id: threadAlpha,
                    projectId: primaryProjectId,
                    title: "No Worktree Thread",
                    deletedAt: null,
                    branch: null,
                    worktreePath: threadWorktreePath,
                    additionalWorkspaces: [{ environmentId: envLaptop, projectId: extraProjectId }],
                  },
                  runtimeRequests: [],
                  subagents: [],
                  checkpointScopes:
                    checkpointScopeCwd === null
                      ? []
                      : [{ runId: RunId.make("run-cwd-1"), cwd: checkpointScopeCwd }],
                  runs: [
                    {
                      id: RunId.make("run-cwd-1"),
                      ordinal: 1,
                      status: "completed" as const,
                      providerInstanceId: MESH_CODEX.instanceId,
                      modelSelection: { instanceId: MESH_CODEX.instanceId, model: "gpt-5.4" },
                      providerThreadId: "pt-coord-1",
                      completedAt: DateTime.makeUnsafe("2026-12-14T10:01:00.000Z"),
                    },
                  ],
                  providerThreads: [
                    {
                      id: "pt-coord-1",
                      providerInstanceId: MESH_CODEX.instanceId,
                      nativeThreadRef: { nativeId: nativeIdAlpha },
                    },
                  ],
                  messages: [],
                })
              : Effect.succeed(null),
          getThreadSnapshot: (threadId: ThreadId) =>
            threadId === threadAlpha
              ? Effect.succeed({
                  id: threadAlpha,
                  snapshotSequence: boundarySequence,
                  projectId: primaryProjectId,
                })
              : Effect.succeed(null),
        } as unknown as ThreadManagementService["Service"];

        const projectServiceMock = {
          getById: (id: ProjectId) => {
            const root = projectRoots.get(id);
            return Effect.succeed(
              root === undefined ? Option.none() : Option.some({ id, workspaceRoot: root }),
            );
          },
        } as unknown as ProjectService["Service"];

        const providerRegistryMock = {
          getInstance: (instanceId: string) =>
            instanceId === MESH_CODEX.instanceId
              ? Effect.succeed({
                  enabled: true,
                  workspaceTools: {
                    codexHome: sourceCodexHome,
                    nativeThreadPath: (nativeId: string) =>
                      Effect.succeed(nativeId === nativeIdAlpha ? sourceRolloutPath : null),
                  },
                })
              : Effect.succeed(null),
        } as unknown as ProviderInstanceRegistry["Service"];

        const peerLinksMock = {
          enabled: Effect.succeed(false),
          listStored: Effect.succeed([]),
        } as unknown as PeerLinks["Service"];

        const sourceBaseLayer = Layer.mergeAll(
          NodeServices.layer,
          testCryptoLayer,
          sqliteLayer,
          Layer.succeed(ServerConfig, {
            stateDir: sourceStateDir,
            secretsDir: path.join(sourceStateDir, "secrets"),
          } as unknown as ServerConfig["Service"]),
          Layer.succeed(ServerEnvironmentIdentity, {
            getEnvironmentId: Effect.succeed(envLaptop),
          } as unknown as ServerEnvironmentIdentity["Service"]),
          Layer.succeed(ThreadManagementService, threadManagementMock),
          Layer.succeed(ProjectService, projectServiceMock),
          Layer.succeed(ProviderInstanceRegistry, providerRegistryMock),
          Layer.succeed(PeerLinks, peerLinksMock),
          FetchHttpClient.layer,
        );
        const sourceSecretLayer = ServerSecretStoreModule.layer.pipe(
          Layer.provideMerge(sourceBaseLayer),
        );
        const sourceCoordLayer = layerMeshSessionReplicaLive({
          localRole: "compute",
        }).pipe(Layer.provideMerge(sourceSecretLayer));

        yield* Effect.gen(function* () {
          const coordinator = yield* MeshSessionReplicaCoordinator;

          const withoutProjectRoot = yield* coordinator.collectCompletedTurnSnapshot({
            threadId: threadAlpha,
            runId: RunId.make("run-cwd-1"),
          });
          expect(withoutProjectRoot.ok).toBe(true);
          if (!withoutProjectRoot.ok) return;
          expect(withoutProjectRoot.snapshot.t3History.workspaceBindings).toEqual([]);

          threadWorktreePath = path.join(sourceCodexHome, "sessions");
          checkpointScopeCwd = sourceCodexHome;
          projectRoots = new Map([
            [primaryProjectId, "/workspace/real-primary"],
            [extraProjectId, "/workspace/real-extra"],
          ]);
          const withProjectRoots = yield* coordinator.collectCompletedTurnSnapshot({
            threadId: threadAlpha,
            runId: RunId.make("run-cwd-1"),
          });
          expect(withProjectRoots.ok).toBe(true);
          if (!withProjectRoots.ok) return;
          expect(withProjectRoots.snapshot.t3History.workspaceBindings).toEqual([
            {
              environmentId: envLaptop,
              projectId: primaryProjectId,
              cwd: "/workspace/real-primary",
              isPrimary: true,
            },
            {
              environmentId: envLaptop,
              projectId: extraProjectId,
              cwd: "/workspace/real-extra",
              isPrimary: false,
            },
          ]);
        }).pipe(Effect.provide(sourceCoordLayer));
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
});
