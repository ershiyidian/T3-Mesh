import * as Stream from "effect/Stream";
import * as Projections from "../orchestration-v2/ProjectionStore.ts";
import * as ApplicationEvents from "../persistence/OrchestrationEventStore.ts";
import * as DateTime from "effect/DateTime";
import {
  ProviderThreadId,
  ProviderDriverKind,
  MessageId,
  EventId,
  type OrchestrationV2AppThread,
} from "@t3tools/contracts";
import {
  CommandId,
  EnvironmentId,
  MESH_CODEX,
  ProjectId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as SqlClient from "effect/sql/SqlClient";
import { describe, expect, it } from "@effect/vitest";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import {
  RolloutFileName,
  type ReplicaBoundary,
  type ReplicaCandidateNode,
  type ReplicaT3HistoryRecord,
} from "./MeshSessionReplicaProtocol.ts";
import { sha256Hex } from "./MeshSessionReplicaRollout.ts";
import {
  makeMeshSessionReplicaService,
  type MeshSessionReplicaTransport,
  type ReplicateCompletedTurnInput,
} from "./MeshSessionReplicaService.ts";
import { makeMeshSessionReplicaStore } from "./MeshSessionReplicaStore.ts";
import { clearThreadOwnershipFenceCacheForTests } from "./MeshThreadOwnershipFence.ts";
import {
  makeMeshWriterHandoffService,
  MeshWriterHandoffError,
  type HandoffFaultStage,
  type MeshWriterHandoffTransport,
} from "./MeshWriterHandoffService.ts";
import {
  assertLocalThreadWritableInTransaction,
  assertOutboxClaimWritableInTransaction,
  getSubscriptionCursorResetInTransaction,
  lookupCommandReceiptInTransaction,
  OUTBOX_CLAIM_LOCAL_WRITER_SQL_PREDICATE,
  type WriterWriteKind,
} from "./MeshWriterHandoffStore.ts";

const envA = EnvironmentId.make("env-node-a");
const envB = EnvironmentId.make("env-node-b");
const projectA = ProjectId.make("proj-api-a");
const projectB = ProjectId.make("proj-api-b");
const threadShared = ThreadId.make("thread-logical-handoff-1");
const nativeIdShared = "22222222-3333-4444-8555-666666666666";
const rolloutFilename = "rollout-2026-12-14T12-00-00-22222222-3333-4444-8555-666666666666.jsonl";
const encryptionKey = new Uint8Array(32).fill(7);

let nextTestEventSeq = 0;

function jsonl(records: ReadonlyArray<Record<string, unknown>>): string {
  return `${records.map((record) => JSON.stringify(record)).join("\n")}\n`;
}

function makeRolloutContent(): string {
  return jsonl([
    {
      type: "session_meta",
      payload: {
        id: nativeIdShared,
        cwd: "/data/s1/api",
        timestamp: "2026-12-14T12:00:00.000Z",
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
          { type: "input_text", text: "Compare s1 and s2 screenshots." },
          { type: "input_image", image_url: "mesh-media://img-a" },
          { type: "input_image", image_url: "mesh-media://img-b" },
        ],
      },
    },
    {
      type: "response_item",
      payload: {
        type: "function_call",
        call_id: "call-1",
        name: "shell_exec",
        arguments: JSON.stringify({ cwd: "/data/s1/api", cmd: "ls" }),
      },
    },
    {
      type: "response_item",
      payload: {
        type: "function_call_output",
        call_id: "call-1",
        output: "server.ts\nconfig.json",
      },
    },
    {
      type: "event_msg",
      payload: { type: "turn_complete", turn: 1 },
    },
  ]);
}

function makeCandidates(): ReadonlyArray<ReplicaCandidateNode> {
  return [
    {
      environmentId: envA,
      role: "compute",
      online: true,
      fullAccess: true,
      hasNativeProvider: true,
      priority: 90,
    },
    {
      environmentId: envB,
      role: "compute",
      online: true,
      fullAccess: true,
      hasNativeProvider: true,
      priority: 85,
    },
  ];
}

function makeT3History(input: {
  readonly sourceEnvironmentId: EnvironmentId;
  readonly eventSequence: number;
  readonly runOrdinal: number;
  readonly runId: RunId;
  readonly commandReceipts: ReplicaT3HistoryRecord["commandReceipts"];
}): ReplicaT3HistoryRecord {
  const boundary: ReplicaBoundary = {
    runId: input.runId,
    runOrdinal: input.runOrdinal,
    eventSequence: input.eventSequence,
    completedAt: 1_765_713_600_000 + input.runOrdinal * 1000,
  };
  return {
    version: 1,
    sourceEnvironmentId: input.sourceEnvironmentId,
    threadId: threadShared,
    title: "Cross-node API review",
    modelSelection: {
      instanceId: MESH_CODEX.instanceId,
      model: "gpt-5.4",
    },
    boundary,
    messages: [
      {
        id: "msg-user-1",
        role: "user",
        text: "Compare s1 and s2 screenshots.",
        createdAt: 1_765_713_600_000,
        attachmentMediaIds: ["img-a", "img-b"],
      },
      {
        id: "msg-assistant-1",
        role: "assistant",
        text: "Both s1 and s2 files were verified.",
        createdAt: 1_765_713_600_500,
      },
    ],
    projectionDigest: sha256Hex(new TextEncoder().encode(`${input.runId}:${input.eventSequence}`)),
    commandReceipts: input.commandReceipts,
    pendingWork: [],
    workspaceBindings: [
      {
        environmentId: envA,
        projectId: projectA,
        cwd: "/data/s1/api",
        isPrimary: true,
      },
      {
        environmentId: envB,
        projectId: projectB,
        cwd: "/data/s2/api",
        isPrimary: false,
      },
    ],
    attachmentDependencies: [
      {
        mediaId: "img-a",
        ownerEnvironmentId: envA,
        mimeType: "image/png",
        byteSize: 128,
      },
      {
        mediaId: "img-b",
        ownerEnvironmentId: envB,
        mimeType: "image/png",
        byteSize: 256,
      },
    ],
  };
}

const appendThreadEvent = Effect.fn("test.appendThreadEvent")(function* (
  sql: SqlClient.SqlClient,
  threadId: ThreadId,
  commandId?: CommandId,
  ordinal?: number,
) {
  const now = DateTime.makeUnsafe("2026-12-14T12:00:00.000Z");
  const payload: OrchestrationV2AppThread = {
    id: threadId,
    projectId: ordinal === undefined ? projectB : projectA,
    title: "Test",
    providerInstanceId: MESH_CODEX.instanceId,
    modelSelection: { instanceId: MESH_CODEX.instanceId, model: "gpt-5.4" },
    createdBy: "user",
    creationSource: "web",
    runtimeMode: "approval-required",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: ProviderThreadId.make("provider-shared"),
    lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
    deletedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: now,
  };
  return yield* Effect.gen(function* () {
    const store = yield* ApplicationEvents.OrchestrationEventStore;
    const base = { id: EventId.make(`evt-${++nextTestEventSeq}`), threadId, occurredAt: now };
    const driver = ProviderDriverKind.make("codex");
    const [event] = yield* store.appendAgentEvents({
      ...(commandId ? { commandId } : {}),
      events: [
        ordinal === 2
          ? {
              ...base,
              type: "provider-thread.updated",
              payload: {
                id: ProviderThreadId.make("provider-shared"),
                driver,
                providerInstanceId: MESH_CODEX.instanceId,
                providerSessionId: null,
                appThreadId: threadId,
                ownerNodeId: null,
                nativeThreadRef: { driver, nativeId: nativeIdShared, strength: "strong" },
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
            }
          : ordinal === 3 || ordinal === 4
            ? {
                ...base,
                type: "message.updated",
                payload: {
                  id: MessageId.make(ordinal === 3 ? "msg-user-1" : "msg-assistant-1"),
                  threadId,
                  runId: null,
                  nodeId: null,
                  role: ordinal === 3 ? "user" : "assistant",
                  text:
                    ordinal === 3
                      ? "Compare s1 and s2 screenshots."
                      : "Both s1 and s2 files were verified.",
                  attachments: [],
                  streaming: false,
                  createdAt: now,
                  updatedAt: now,
                  createdBy: ordinal === 3 ? "user" : "agent",
                  creationSource: "web",
                },
              }
            : { ...base, type: ordinal === 1 ? "thread.created" : "thread.visited", payload },
      ],
    });
    return event!.sequence;
  }).pipe(Effect.provide(ApplicationEvents.layer), Effect.provideService(SqlClient.SqlClient, sql));
});
const seedEventsUpTo = Effect.fn("test.seedEventsUpTo")(function* (input: {
  readonly sql: SqlClient.SqlClient;
  readonly count: number;
  readonly threadId: ThreadId;
  readonly commandIdAtEnd?: CommandId;
}) {
  const iso = "2026-12-14T12:00:00.000Z";
  let lastSeq = 0;
  for (let i = 1; i <= input.count; i += 1) {
    const isLast = i === input.count;
    const cmdId = isLast && input.commandIdAtEnd !== undefined ? input.commandIdAtEnd : null;
    lastSeq = yield* appendThreadEvent(input.sql, input.threadId, cmdId ?? undefined, i);
  }
  if (input.commandIdAtEnd !== undefined) {
    yield* input.sql`
      INSERT INTO orchestration_command_receipts (
        command_id,
        aggregate_kind,
        aggregate_id,
        command_type,
        accepted_at,
        result_sequence,
        status,
        error
      )
      VALUES (
        ${input.commandIdAtEnd},
        'thread',
        ${input.threadId},
        'message.dispatch',
        ${iso},
        ${lastSeq},
        'accepted',
        NULL
      )
    `;
  }
  return lastSeq;
});

const dispatchSimulatedCommand = Effect.fn("test.dispatchSimulatedCommand")(function* (input: {
  readonly sql: SqlClient.SqlClient;
  readonly localEnvironmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly commandId: CommandId;
  readonly commandType?: string;
  readonly writeKind?: WriterWriteKind;
  readonly onRunStarted: () => void;
}) {
  return yield* input.sql.withTransaction(
    Effect.gen(function* () {
      yield* assertLocalThreadWritableInTransaction(input.sql, {
        threadId: input.threadId,
        localEnvironmentId: input.localEnvironmentId,
        writeKind: input.writeKind ?? "command",
        commandType: input.commandType ?? "message.dispatch",
      });
      const existing = yield* lookupCommandReceiptInTransaction(input.sql, {
        threadId: input.threadId,
        commandId: input.commandId,
      });
      if (existing !== null) {
        return {
          duplicate: true,
          status: existing.status,
          resultSequence: existing.resultSequence,
          sourceResultSequence: existing.sourceResultSequence,
        };
      }
      const iso = "2026-12-14T12:05:00.000Z";
      const seq = yield* appendThreadEvent(input.sql, input.threadId, input.commandId);
      yield* input.sql`
        INSERT INTO orchestration_command_receipts (
          command_id,
          aggregate_kind,
          aggregate_id,
          command_type,
          accepted_at,
          result_sequence,
          status,
          error
        )
        VALUES (
          ${input.commandId},
          'thread',
          ${input.threadId},
          ${input.commandType ?? "message.dispatch"},
          ${iso},
          ${seq},
          'accepted',
          NULL
        )
      `;
      input.onRunStarted();
      return {
        duplicate: false,
        status: "accepted" as const,
        resultSequence: seq,
        sourceResultSequence: seq,
      };
    }),
  );
});

const countThreadEvents = (sql: SqlClient.SqlClient, threadId: ThreadId) =>
  sql<{ readonly count: number }>`
    SELECT COUNT(*) AS count
    FROM orchestration_events
    WHERE application_event_version=2 AND aggregate_kind='thread' AND stream_id = ${threadId}
  `.pipe(Effect.map((rows) => rows[0]?.count ?? 0));
describe("MeshWriterHandoffService (C2)", () => {
  it.effect(
    "survives Deferred crash after source yield with A seq=10 and B seq=2, restarts both SQLite nodes, preserves cmd-1 receipt, executes cmd-2 once on B, and resets subscription cursor",
    () =>
      Effect.gen(function* () {
        clearThreadOwnershipFenceCacheForTests();
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-c2-handoff-" });
        const dbPathA = path.join(root, "node-a.sqlite");
        const dbPathB = path.join(root, "node-b.sqlite");
        const codexHomeA = path.join(root, "codex-a");
        const codexHomeB = path.join(root, "codex-b");
        const replicaDirA = path.join(root, "replica-a");
        const replicaDirB = path.join(root, "replica-b");
        const rolloutPathA = path.join(codexHomeA, "sessions", "2026", "12", "14", rolloutFilename);
        yield* fs.makeDirectory(path.dirname(rolloutPathA), { recursive: true });
        yield* fs.writeFileString(rolloutPathA, makeRolloutContent());

        const cmd1 = CommandId.make("cmd-1");
        const cmd2 = CommandId.make("cmd-2");
        const run1 = RunId.make("run-1");

        const openNode = (input: {
          readonly dbPath: string;
          readonly envId: EnvironmentId;
          readonly replicaDir: string;
          readonly codexHome: string;
          readonly otherStore?: Effect.Success<ReturnType<typeof makeMeshSessionReplicaStore>>;
          readonly transport?: MeshWriterHandoffTransport;
          readonly onStageReached?: (
            stage: HandoffFaultStage,
            ctx: { readonly handoffId: string; readonly threadId: ThreadId },
          ) => Effect.Effect<void, MeshWriterHandoffError>;
        }) =>
          Effect.gen(function* () {
            const sqlLayer = SqlitePersistence.layerFromPath(input.dbPath).pipe(
              Layer.provide(NodeServices.layer),
            );
            const scope = yield* Effect.scope;
            const ctx = yield* Layer.buildWithScope(sqlLayer, scope);
            const sql = Context.get(ctx, SqlClient.SqlClient);

            const replicaStore = yield* makeMeshSessionReplicaStore({
              rootDir: input.replicaDir,
              localEnvironmentId: input.envId,
              localRole: "compute",
              encryptionKey,
            });
            const replicaTransport: MeshSessionReplicaTransport = {
              sendChunk: (_target, frame) =>
                input.otherStore !== undefined
                  ? input.otherStore.receiveChunk(frame)
                  : Effect.die("otherStore missing"),
              sendT3History: (_target, record) =>
                input.otherStore !== undefined
                  ? input.otherStore.receiveT3History(record)
                  : Effect.die("otherStore missing"),
            };
            const replicaSender = yield* makeMeshSessionReplicaService({
              rootDir: input.replicaDir,
              localEnvironmentId: input.envId,
              transport: replicaTransport,
              chunkSizeBytes: 256,
            });
            const service = yield* makeMeshWriterHandoffService({
              localEnvironmentId: input.envId,
              targetCodexHome: input.codexHome,
              replicaSender,
              replicaReceiver: replicaStore,
              ...(input.transport === undefined ? {} : { transport: input.transport }),
              verifyWorkspaceBindings: (bindings) => Effect.succeed(bindings.length === 2),
              verifyNativeResume: (recovered) =>
                Effect.succeed(
                  recovered.nativeSummary.images.length === 2 &&
                    recovered.nativeSummary.toolResults.some((item) => item.callId === "call-1"),
                ),
              ...(input.onStageReached === undefined
                ? {}
                : { onStageReached: input.onStageReached }),
            }).pipe(Effect.provideService(SqlClient.SqlClient, sql));

            return { sql, replicaStore, service };
          });

        yield* Effect.scoped(
          Effect.gen(function* () {
            const nodeB0 = yield* openNode({
              dbPath: dbPathB,
              envId: envB,
              replicaDir: replicaDirB,
              codexHome: codexHomeB,
            });
            const bSeedSeq = yield* seedEventsUpTo({
              sql: nodeB0.sql,
              count: 2,
              threadId: ThreadId.make("thread-unrelated-b"),
            });
            expect(bSeedSeq).toBe(2);

            const yieldReached = yield* Deferred.make<void, MeshWriterHandoffError>();
            const crashSignal = yield* Deferred.make<void>();
            let activateCallsBeforeCrash = 0;

            const transport1: MeshWriterHandoffTransport = {
              stageTarget: (_target, request) => nodeB0.service.stageHandoffTarget(request),
              activateTarget: (_target, yieldRecord) =>
                Effect.sync(() => {
                  activateCallsBeforeCrash += 1;
                }).pipe(Effect.andThen(nodeB0.service.activateHandoffTarget(yieldRecord))),
              abortTarget: (_target, input) => nodeB0.service.abortHandoffTarget(input),
            };

            const nodeA0 = yield* openNode({
              dbPath: dbPathA,
              envId: envA,
              replicaDir: replicaDirA,
              codexHome: codexHomeA,
              otherStore: nodeB0.replicaStore,
              transport: transport1,
              onStageReached: (stage) =>
                stage === "after_source_yield"
                  ? Deferred.succeed(yieldReached, undefined).pipe(
                      Effect.andThen(Deferred.await(crashSignal)),
                    )
                  : Effect.void,
            });

            const aSeedSeq = yield* seedEventsUpTo({
              sql: nodeA0.sql,
              count: 10,
              threadId: threadShared,
              commandIdAtEnd: cmd1,
            });
            expect(aSeedSeq).toBe(10);

            const handoffFiber = yield* Effect.forkChild(
              nodeA0.service
                .executePlannedHandoff({
                  handoffId: "handoff-c2-main-1",
                  threadId: threadShared,
                  projectId: projectB,
                  targetEnvironmentId: envB,
                  nativeThreadId: nativeIdShared,
                  rolloutFilePath: rolloutPathA,
                  candidates: makeCandidates(),
                  buildT3History: (latestSeq) =>
                    Effect.succeed(
                      makeT3History({
                        sourceEnvironmentId: envA,
                        eventSequence: latestSeq,
                        runOrdinal: 1,
                        runId: run1,
                        commandReceipts: [
                          {
                            commandId: cmd1,
                            resultSequence: latestSeq,
                            status: "applied",
                            recordedAt: 1_765_713_600_000,
                          },
                        ],
                      }),
                    ),
                })
                .pipe(
                  Effect.onExit((exit) =>
                    Exit.isFailure(exit)
                      ? Deferred.failCause(yieldReached, exit.cause)
                      : Effect.void,
                  ),
                ),
            );

            yield* Deferred.await(yieldReached);
            yield* Fiber.interrupt(handoffFiber);
            expect(activateCallsBeforeCrash).toBe(0);
          }),
        );

        clearThreadOwnershipFenceCacheForTests();

        yield* Effect.scoped(
          Effect.gen(function* () {
            const nodeB1 = yield* openNode({
              dbPath: dbPathB,
              envId: envB,
              replicaDir: replicaDirB,
              codexHome: codexHomeB,
            });
            const notifications: Array<{ readonly generation: number; readonly seq: number }> = [];
            const transport2: MeshWriterHandoffTransport = {
              stageTarget: (_target, request) => nodeB1.service.stageHandoffTarget(request),
              activateTarget: (_target, yieldRecord) =>
                nodeB1.service.activateHandoffTarget(yieldRecord),
              abortTarget: (_target, input) => nodeB1.service.abortHandoffTarget(input),
              notifyHandoffComplete: (ack) =>
                Effect.sync(() => {
                  notifications.push({
                    generation: ack.writerGeneration,
                    seq: ack.targetSnapshotSequence,
                  });
                }),
            };
            const nodeA1 = yield* openNode({
              dbPath: dbPathA,
              envId: envA,
              replicaDir: replicaDirA,
              codexHome: codexHomeA,
              otherStore: nodeB1.replicaStore,
              transport: transport2,
            });

            const bResumeBeforeYieldDelivery = yield* nodeB1.service.resumePendingHandoffs();
            expect(bResumeBeforeYieldDelivery.stagedInactiveThreadIds).toEqual([threadShared]);

            let runsOnA = 0;
            let runsOnB = 0;

            const abortAfterYield = yield* Effect.result(
              nodeA1.service.abortPlannedHandoff({
                threadId: threadShared,
                handoffId: "handoff-c2-main-1",
              }),
            );
            expect(Result.isFailure(abortAfterYield)).toBe(true);
            if (Result.isFailure(abortAfterYield)) {
              expect(abortAfterYield.failure.code).toBe("cannot_abort_after_yield");
            }

            const aCmd1BeforeResume = yield* Effect.result(
              dispatchSimulatedCommand({
                sql: nodeA1.sql,
                localEnvironmentId: envA,
                threadId: threadShared,
                commandId: cmd1,
                onRunStarted: () => {
                  runsOnA += 1;
                },
              }),
            );
            expect(Result.isFailure(aCmd1BeforeResume)).toBe(true);

            const bCmd2BeforeActivate = yield* Effect.result(
              dispatchSimulatedCommand({
                sql: nodeB1.sql,
                localEnvironmentId: envB,
                threadId: threadShared,
                commandId: cmd2,
                onRunStarted: () => {
                  runsOnB += 1;
                },
              }),
            );
            expect(Result.isFailure(bCmd2BeforeActivate)).toBe(true);

            expect(
              yield* nodeB1.sql`SELECT command_id FROM orchestration_command_receipts WHERE command_id = ${cmd1}`,
            ).toHaveLength(0);
            expect(yield* nodeB1.service.lookupCommandReceipt(threadShared, cmd1)).toBeNull();
            expect(
              yield* nodeB1.sql`SELECT thread_id FROM orchestration_v2_projection_threads WHERE thread_id = ${threadShared}`,
            ).toHaveLength(0);
            const resumed = yield* nodeA1.service.resumePendingHandoffs();
            expect(resumed.resumedYields).toHaveLength(1);
            expect(resumed.resumedYields[0]!.alreadyActivated).toBe(false);
            expect(resumed.resumedYields[0]!.targetSnapshotSequence).toBe(12);
            expect(notifications).toHaveLength(1);

            const aRecord = yield* nodeA1.service.getHandoffRecord(threadShared);
            expect(aRecord?.sourceFinalSequence).toBe(10);
            expect(aRecord?.state).toBe("completed");
            expect(aRecord?.yieldProof).not.toBeNull();

            const duplicateActivate = yield* nodeB1.service.activateHandoffTarget(
              aRecord!.yieldProof!,
            );
            expect(duplicateActivate.alreadyActivated).toBe(true);
            expect(duplicateActivate.targetSnapshotSequence).toBe(
              resumed.resumedYields[0]!.targetSnapshotSequence,
            );

            const aCmd2AfterResume = yield* Effect.result(
              dispatchSimulatedCommand({
                sql: nodeA1.sql,
                localEnvironmentId: envA,
                threadId: threadShared,
                commandId: cmd2,
                onRunStarted: () => {
                  runsOnA += 1;
                },
              }),
            );
            expect(Result.isFailure(aCmd2AfterResume)).toBe(true);
            expect(yield* countThreadEvents(nodeA1.sql, threadShared)).toBe(10);
            expect(runsOnA).toBe(0);

            const bCmd1Replay = yield* dispatchSimulatedCommand({
              sql: nodeB1.sql,
              localEnvironmentId: envB,
              threadId: threadShared,
              commandId: cmd1,
              onRunStarted: () => {
                runsOnB += 1;
              },
            });
            expect(bCmd1Replay.duplicate).toBe(true);
            expect(bCmd1Replay.status).toBe("accepted");
            expect(bCmd1Replay.sourceResultSequence).toBe(10);
            expect(bCmd1Replay.resultSequence).toBe(
              resumed.resumedYields[0]!.targetSnapshotSequence,
            );
            expect(runsOnB).toBe(0);

            const bCmd2First = yield* dispatchSimulatedCommand({
              sql: nodeB1.sql,
              localEnvironmentId: envB,
              threadId: threadShared,
              commandId: cmd2,
              onRunStarted: () => {
                runsOnB += 1;
              },
            });
            expect(bCmd2First.duplicate).toBe(false);
            expect(bCmd2First.status).toBe("accepted");
            expect(bCmd2First.resultSequence).toBe(
              resumed.resumedYields[0]!.targetSnapshotSequence + 1,
            );
            expect(runsOnB).toBe(1);

            const bCmd2Retry = yield* dispatchSimulatedCommand({
              sql: nodeB1.sql,
              localEnvironmentId: envB,
              threadId: threadShared,
              commandId: cmd2,
              onRunStarted: () => {
                runsOnB += 1;
              },
            });
            expect(bCmd2Retry.duplicate).toBe(true);
            expect(runsOnB).toBe(1);

            const cursorReset = yield* getSubscriptionCursorResetInTransaction(nodeB1.sql, {
              threadId: threadShared,
              clientWriterGeneration: 0,
              clientAfterSequence: 10,
            });
            expect(cursorReset.resetRequired).toBe(true);
            expect(cursorReset.writerGeneration).toBe(1);
            expect(cursorReset.snapshotSequence).toBe(
              resumed.resumedYields[0]!.targetSnapshotSequence,
            );
            expect(cursorReset.streamAfterSequence).toBe(
              resumed.resumedYields[0]!.targetSnapshotSequence,
            );

            const restored = yield* Effect.gen(function* () {
              const store = yield* Projections.ProjectionStoreV2;
              return yield* store.getThreadProjection(threadShared);
            }).pipe(
              Effect.provide(Projections.layer),
              Effect.provideService(SqlClient.SqlClient, nodeB1.sql),
            );
            expect(restored.thread.projectId).toBe(projectB);
            expect(restored.messages).toHaveLength(2);
            expect(restored.providerThreads[0]?.nativeThreadRef?.nativeId).toBe(nativeIdShared);
            const persisted = yield* Effect.gen(function* () {
              const events = yield* ApplicationEvents.OrchestrationEventStore;
              return yield* events
                .readAgentEvents({ threadId: threadShared })
                .pipe(Stream.runCollect);
            }).pipe(
              Effect.provide(ApplicationEvents.layer),
              Effect.provideService(SqlClient.SqlClient, nodeB1.sql),
            );
            expect(persisted).toHaveLength(11);
            const rebuilt = yield* Effect.gen(function* () {
              const projections = yield* Projections.ProjectionStoreV2;
              for (const row of persisted) yield* projections.apply(row.event);
              return yield* projections.getThreadProjection(threadShared);
            }).pipe(
              Effect.provide(Projections.layer.pipe(Layer.provide(SqlitePersistence.layerMemory))),
            );
            expect(rebuilt.thread.projectId).toBe(projectB);
            expect(rebuilt.messages).toEqual(restored.messages);
            expect(rebuilt.providerThreads).toEqual(restored.providerThreads);
          }),
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );
  it.effect(
    "recovers cleanly from interruption at every pre-yield stage and lost activation ack, and allows abort before yield",
    () =>
      Effect.gen(function* () {
        clearThreadOwnershipFenceCacheForTests();
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const stages: ReadonlyArray<HandoffFaultStage> = [
          "after_prepare",
          "after_drain",
          "after_tail_replicate",
          "after_target_stage",
          "after_target_activate",
        ];

        for (const faultStage of stages) {
          clearThreadOwnershipFenceCacheForTests();
          const root = yield* fs.makeTempDirectoryScoped({ prefix: `t3-c2-${faultStage}-` });
          const dbPathA = path.join(root, "node-a.sqlite");
          const dbPathB = path.join(root, "node-b.sqlite");
          const codexHomeA = path.join(root, "codex-a");
          const codexHomeB = path.join(root, "codex-b");
          const replicaDirA = path.join(root, "replica-a");
          const replicaDirB = path.join(root, "replica-b");
          const rolloutPathA = path.join(
            codexHomeA,
            "sessions",
            "2026",
            "12",
            "14",
            rolloutFilename,
          );
          yield* fs.makeDirectory(path.dirname(rolloutPathA), { recursive: true });
          yield* fs.writeFileString(rolloutPathA, makeRolloutContent());
          const cmd1 = CommandId.make(`cmd-${faultStage}-1`);
          const run1 = RunId.make(`run-${faultStage}-1`);
          const handoffId = `handoff-${faultStage}`;

          const buildPair = (injectFault: boolean) =>
            Effect.gen(function* () {
              const scope = yield* Effect.scope;
              const ctxA = yield* Layer.buildWithScope(
                SqlitePersistence.layerFromPath(dbPathA).pipe(Layer.provide(NodeServices.layer)),
                scope,
              );
              const ctxB = yield* Layer.buildWithScope(
                SqlitePersistence.layerFromPath(dbPathB).pipe(Layer.provide(NodeServices.layer)),
                scope,
              );
              const sqlA = Context.get(ctxA, SqlClient.SqlClient);
              const sqlB = Context.get(ctxB, SqlClient.SqlClient);

              const storeB = yield* makeMeshSessionReplicaStore({
                rootDir: replicaDirB,
                localEnvironmentId: envB,
                localRole: "compute",
                encryptionKey,
              });
              const senderA = yield* makeMeshSessionReplicaService({
                rootDir: replicaDirA,
                localEnvironmentId: envA,
                transport: {
                  sendChunk: (_t, f) => storeB.receiveChunk(f),
                  sendT3History: (_t, r) => storeB.receiveT3History(r),
                },
                chunkSizeBytes: 256,
              });

              const svcB = yield* makeMeshWriterHandoffService({
                localEnvironmentId: envB,
                targetCodexHome: codexHomeB,
                replicaReceiver: storeB,
                ...(injectFault && faultStage === "after_target_activate"
                  ? {
                      onStageReached: (s) =>
                        s === "after_target_activate"
                          ? Effect.fail(
                              new MeshWriterHandoffError({
                                stage: "activate",
                                code: "fault_injected",
                                reason: "Simulated ack drop after target activation.",
                              }),
                            )
                          : Effect.void,
                    }
                  : {}),
              }).pipe(Effect.provideService(SqlClient.SqlClient, sqlB));

              const svcA = yield* makeMeshWriterHandoffService({
                localEnvironmentId: envA,
                targetCodexHome: codexHomeA,
                replicaSender: senderA,
                transport: {
                  stageTarget: (_t, req) => svcB.stageHandoffTarget(req),
                  activateTarget: (_t, yr) => svcB.activateHandoffTarget(yr),
                  abortTarget: (_t, inp) => svcB.abortHandoffTarget(inp),
                },
                ...(injectFault && faultStage !== "after_target_activate"
                  ? {
                      onStageReached: (s) =>
                        s === faultStage
                          ? Effect.fail(
                              new MeshWriterHandoffError({
                                stage: "prepare",
                                code: "fault_injected",
                                reason: `Injected crash at ${faultStage}`,
                              }),
                            )
                          : Effect.void,
                    }
                  : {}),
              }).pipe(Effect.provideService(SqlClient.SqlClient, sqlA));

              return { sqlA, sqlB, svcA, svcB };
            });

          const handoffInput = {
            handoffId,
            threadId: threadShared,
            projectId: projectB,
            targetEnvironmentId: envB,
            nativeThreadId: nativeIdShared,
            rolloutFilePath: rolloutPathA,
            candidates: makeCandidates(),
            buildT3History: (latestSeq: number) =>
              Effect.succeed(
                makeT3History({
                  sourceEnvironmentId: envA,
                  eventSequence: latestSeq,
                  runOrdinal: 1,
                  runId: run1,
                  commandReceipts: [
                    {
                      commandId: cmd1,
                      resultSequence: latestSeq,
                      status: "applied",
                      recordedAt: 1_765_713_600_000,
                    },
                  ],
                }),
              ),
          };

          yield* Effect.scoped(
            Effect.gen(function* () {
              const pair = yield* buildPair(true);
              yield* seedEventsUpTo({
                sql: pair.sqlA,
                count: 4,
                threadId: threadShared,
                commandIdAtEnd: cmd1,
              });
              const failed = yield* Effect.result(pair.svcA.executePlannedHandoff(handoffInput));
              expect(Result.isFailure(failed)).toBe(true);
              if (faultStage !== "after_prepare") {
                const late = yield* Effect.result(appendThreadEvent(pair.sqlA, threadShared));
                expect(Result.isFailure(late)).toBe(true);
                expect(yield* countThreadEvents(pair.sqlA, threadShared)).toBe(4);
              }
            }),
          );

          yield* Effect.scoped(
            Effect.gen(function* () {
              const pair = yield* buildPair(false);
              const completed = yield* pair.svcA.executePlannedHandoff(handoffInput);
              expect(completed.handoffId).toBe(handoffId);
              expect(completed.targetEnvironmentId).toBe(envB);
              expect(completed.alreadyActivated).toBe(faultStage === "after_target_activate");

              const bReceipt = yield* lookupCommandReceiptInTransaction(pair.sqlB, {
                threadId: threadShared,
                commandId: cmd1,
              });
              expect(bReceipt?.status).toBe("accepted");
            }),
          );
        }

        const abortRoot = yield* fs.makeTempDirectoryScoped({ prefix: "t3-c2-abort-" });
        const abortDbA = path.join(abortRoot, "a.sqlite");
        const abortDbB = path.join(abortRoot, "b.sqlite");
        const abortCodexA = path.join(abortRoot, "codex-a");
        const abortCodexB = path.join(abortRoot, "codex-b");
        const abortRollout = path.join(
          abortCodexA,
          "sessions",
          "2026",
          "12",
          "14",
          rolloutFilename,
        );
        yield* fs.makeDirectory(path.dirname(abortRollout), { recursive: true });
        yield* fs.writeFileString(abortRollout, makeRolloutContent());

        yield* Effect.scoped(
          Effect.gen(function* () {
            const scope = yield* Effect.scope;
            const ctxA = yield* Layer.buildWithScope(
              SqlitePersistence.layerFromPath(abortDbA).pipe(Layer.provide(NodeServices.layer)),
              scope,
            );
            const ctxB = yield* Layer.buildWithScope(
              SqlitePersistence.layerFromPath(abortDbB).pipe(Layer.provide(NodeServices.layer)),
              scope,
            );
            const sqlA = Context.get(ctxA, SqlClient.SqlClient);
            const sqlB = Context.get(ctxB, SqlClient.SqlClient);
            const storeB = yield* makeMeshSessionReplicaStore({
              rootDir: path.join(abortRoot, "rep-b"),
              localEnvironmentId: envB,
              localRole: "compute",
              encryptionKey,
            });
            const senderA = yield* makeMeshSessionReplicaService({
              rootDir: path.join(abortRoot, "rep-a"),
              localEnvironmentId: envA,
              transport: {
                sendChunk: (_t, f) => storeB.receiveChunk(f),
                sendT3History: (_t, r) => storeB.receiveT3History(r),
              },
            });
            const svcB = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envB,
              targetCodexHome: abortCodexB,
              replicaReceiver: storeB,
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlB));
            const svcA = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envA,
              targetCodexHome: abortCodexA,
              replicaSender: senderA,
              transport: {
                stageTarget: (_t, req) => svcB.stageHandoffTarget(req),
                activateTarget: (_t, yr) => svcB.activateHandoffTarget(yr),
                abortTarget: (_t, inp) => svcB.abortHandoffTarget(inp),
              },
              onStageReached: (s) =>
                s === "after_target_stage"
                  ? Effect.fail(
                      new MeshWriterHandoffError({
                        stage: "stage_target",
                        code: "fault_injected",
                        reason: "Stop right before yield.",
                      }),
                    )
                  : Effect.void,
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlA));

            yield* seedEventsUpTo({ sql: sqlA, count: 3, threadId: threadShared });
            const stopped = yield* Effect.result(
              svcA.executePlannedHandoff({
                handoffId: "handoff-abort-before-yield",
                threadId: threadShared,
                projectId: projectB,
                targetEnvironmentId: envB,
                nativeThreadId: nativeIdShared,
                rolloutFilePath: abortRollout,
                candidates: makeCandidates(),
                buildT3History: (seq) =>
                  Effect.succeed(
                    makeT3History({
                      sourceEnvironmentId: envA,
                      eventSequence: seq,
                      runOrdinal: 1,
                      runId: RunId.make("run-abort-1"),
                      commandReceipts: [],
                    }),
                  ),
              }),
            );
            expect(Result.isFailure(stopped)).toBe(true);

            const aborted = yield* svcA.abortPlannedHandoff({
              threadId: threadShared,
              handoffId: "handoff-abort-before-yield",
            });
            expect(aborted.aborted).toBe(true);
            expect((yield* svcB.getHandoffRecord(threadShared))?.state).toBe("aborted");

            let resumedWrites = 0;
            const writeAfterAbort = yield* dispatchSimulatedCommand({
              sql: sqlA,
              localEnvironmentId: envA,
              threadId: threadShared,
              commandId: CommandId.make("cmd-after-abort"),
              onRunStarted: () => {
                resumedWrites += 1;
              },
            });
            expect(writeAfterAbort.duplicate).toBe(false);
            expect(resumedWrites).toBe(1);
          }),
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "refuses yield when process-bound outbox effects or active runs exist, enforces outbox SQL predicate, and refuses blind target activation without valid yield proof",
    () =>
      Effect.gen(function* () {
        clearThreadOwnershipFenceCacheForTests();
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-c2-guards-" });
        const dbPathA = path.join(root, "a.sqlite");
        const dbPathB = path.join(root, "b.sqlite");
        const codexHomeA = path.join(root, "codex-a");
        const codexHomeB = path.join(root, "codex-b");
        const rolloutPathA = path.join(codexHomeA, "sessions", "2026", "12", "14", rolloutFilename);
        yield* fs.makeDirectory(path.dirname(rolloutPathA), { recursive: true });
        yield* fs.writeFileString(rolloutPathA, makeRolloutContent());

        yield* Effect.scoped(
          Effect.gen(function* () {
            const scope = yield* Effect.scope;
            const ctxA = yield* Layer.buildWithScope(
              SqlitePersistence.layerFromPath(dbPathA).pipe(Layer.provide(NodeServices.layer)),
              scope,
            );
            const ctxB = yield* Layer.buildWithScope(
              SqlitePersistence.layerFromPath(dbPathB).pipe(Layer.provide(NodeServices.layer)),
              scope,
            );
            const sqlA = Context.get(ctxA, SqlClient.SqlClient);
            const sqlB = Context.get(ctxB, SqlClient.SqlClient);
            const storeB = yield* makeMeshSessionReplicaStore({
              rootDir: path.join(root, "rep-b"),
              localEnvironmentId: envB,
              localRole: "compute",
              encryptionKey,
            });
            const senderA = yield* makeMeshSessionReplicaService({
              rootDir: path.join(root, "rep-a"),
              localEnvironmentId: envA,
              transport: {
                sendChunk: (_t, f) => storeB.receiveChunk(f),
                sendT3History: (_t, r) => storeB.receiveT3History(r),
              },
            });
            const svcB = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envB,
              targetCodexHome: codexHomeB,
              replicaReceiver: storeB,
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlB));
            const svcA = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envA,
              targetCodexHome: codexHomeA,
              replicaSender: senderA,
              transport: {
                stageTarget: (_t, req) => svcB.stageHandoffTarget(req),
                activateTarget: (_t, yr) => svcB.activateHandoffTarget(yr),
                abortTarget: (_t, inp) => svcB.abortHandoffTarget(inp),
              },
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlA));

            yield* seedEventsUpTo({ sql: sqlA, count: 2, threadId: threadShared });
            yield* sqlA`
              INSERT INTO orchestration_v2_effect_outbox (
                effect_id,
                command_id,
                thread_id,
                effect_type,
                payload_json,
                status,
                attempt_count,
                available_at,
                created_at,
                updated_at
              )
              VALUES (
                'eff-process-bound-1',
                'cmd-in-flight',
                ${threadShared},
                'provider-turn.start',
                '{"type":"provider-turn.start","runId":"run-1"}',
                'running',
                1,
                '2026-12-14T12:00:00.000Z',
                '2026-12-14T12:00:00.000Z',
                '2026-12-14T12:00:00.000Z'
              )
            `;

            const blockedByOutbox = yield* Effect.result(
              svcA.executePlannedHandoff({
                handoffId: "handoff-blocked-outbox",
                threadId: threadShared,
                projectId: projectB,
                targetEnvironmentId: envB,
                nativeThreadId: nativeIdShared,
                rolloutFilePath: rolloutPathA,
                candidates: makeCandidates(),
                buildT3History: (seq) =>
                  Effect.succeed(
                    makeT3History({
                      sourceEnvironmentId: envA,
                      eventSequence: seq,
                      runOrdinal: 1,
                      runId: RunId.make("run-1"),
                      commandReceipts: [],
                    }),
                  ),
              }),
            );
            expect(Result.isFailure(blockedByOutbox)).toBe(true);
            if (Result.isFailure(blockedByOutbox)) {
              expect(blockedByOutbox.failure.code).toBe("unknown_side_effect");
            }
            expect((yield* svcA.getHandoffRecord(threadShared))?.state).toBe("draining");

            const blindActivate = yield* Effect.result(
              svcB.activateHandoffTarget({
                handoffId: "forged-handoff",
                threadId: threadShared,
                sourceEnvironmentId: envA,
                targetEnvironmentId: envB,
                writerGeneration: 1,
                boundary: {
                  runId: RunId.make("run-1"),
                  runOrdinal: 1,
                  eventSequence: 2,
                  completedAt: 1_765_713_600_000,
                },
                sourceFinalSequence: 2,
                yieldedAt: 1_765_713_601_000,
              }),
            );
            expect(Result.isFailure(blindActivate)).toBe(true);
            if (Result.isFailure(blindActivate)) {
              expect(blindActivate.failure.code).toBe("missing_or_invalid_yield_proof");
            }

            yield* sqlA`
              UPDATE orchestration_v2_effect_outbox
              SET status = 'succeeded'
              WHERE effect_id = 'eff-process-bound-1'
            `;
            yield* svcA.executePlannedHandoff({
              handoffId: "handoff-blocked-outbox",
              threadId: threadShared,
              projectId: projectB,
              targetEnvironmentId: envB,
              nativeThreadId: nativeIdShared,
              rolloutFilePath: rolloutPathA,
              candidates: makeCandidates(),
              buildT3History: (seq) =>
                Effect.succeed(
                  makeT3History({
                    sourceEnvironmentId: envA,
                    eventSequence: seq,
                    runOrdinal: 1,
                    runId: RunId.make("run-1"),
                    commandReceipts: [],
                  }),
                ),
            });

            const outboxGuardAfterYield = yield* Effect.result(
              assertOutboxClaimWritableInTransaction(sqlA, {
                threadId: threadShared,
                localEnvironmentId: envA,
              }),
            );
            expect(Result.isFailure(outboxGuardAfterYield)).toBe(true);

            yield* sqlA`
              INSERT INTO orchestration_v2_effect_outbox (
                effect_id,
                command_id,
                thread_id,
                effect_type,
                payload_json,
                status,
                attempt_count,
                available_at,
                created_at,
                updated_at
              )
              VALUES (
                'eff-after-yield',
                'cmd-after-yield',
                ${threadShared},
                'checkpoint.capture',
                '{"type":"checkpoint.capture","runId":"run-1","scopeId":"scope-1"}',
                'pending',
                0,
                '2026-12-14T12:00:00.000Z',
                '2026-12-14T12:00:00.000Z',
                '2026-12-14T12:00:00.000Z'
              )
            `;
            const claimable = yield* sqlA.unsafe<{ readonly effect_id: string }>(
              `SELECT candidate.effect_id
               FROM orchestration_v2_effect_outbox AS candidate
               WHERE candidate.status = 'pending'
                 AND ${OUTBOX_CLAIM_LOCAL_WRITER_SQL_PREDICATE}`,
            );
            expect(claimable).toEqual([]);
          }),
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "supports continuous A->B->A handoff on the same logical thread and reconciles lost runtime completion without re-execution",
    () =>
      Effect.gen(function* () {
        clearThreadOwnershipFenceCacheForTests();
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-c2-roundtrip-" });
        const dbPathA = path.join(root, "a.sqlite");
        const dbPathB = path.join(root, "b.sqlite");
        const codexHomeA = path.join(root, "codex-a");
        const codexHomeB = path.join(root, "codex-b");
        const rolloutPathA = path.join(codexHomeA, "sessions", "2026", "12", "14", rolloutFilename);
        yield* fs.makeDirectory(path.dirname(rolloutPathA), { recursive: true });
        yield* fs.writeFileString(rolloutPathA, makeRolloutContent());

        yield* Effect.scoped(
          Effect.gen(function* () {
            const scope = yield* Effect.scope;
            const ctxA = yield* Layer.buildWithScope(
              SqlitePersistence.layerFromPath(dbPathA).pipe(Layer.provide(NodeServices.layer)),
              scope,
            );
            const ctxB = yield* Layer.buildWithScope(
              SqlitePersistence.layerFromPath(dbPathB).pipe(Layer.provide(NodeServices.layer)),
              scope,
            );
            const sqlA = Context.get(ctxA, SqlClient.SqlClient);
            const sqlB = Context.get(ctxB, SqlClient.SqlClient);
            const storeA = yield* makeMeshSessionReplicaStore({
              rootDir: path.join(root, "rep-a"),
              localEnvironmentId: envA,
              localRole: "compute",
              encryptionKey,
            });
            const storeB = yield* makeMeshSessionReplicaStore({
              rootDir: path.join(root, "rep-b"),
              localEnvironmentId: envB,
              localRole: "compute",
              encryptionKey,
            });
            const senderA = yield* makeMeshSessionReplicaService({
              rootDir: path.join(root, "rep-a"),
              localEnvironmentId: envA,
              transport: {
                sendChunk: (_t, f) => storeB.receiveChunk(f),
                sendT3History: (_t, r) => storeB.receiveT3History(r),
              },
            });
            const senderB = yield* makeMeshSessionReplicaService({
              rootDir: path.join(root, "rep-b"),
              localEnvironmentId: envB,
              transport: {
                sendChunk: (_t, f) => storeA.receiveChunk(f),
                sendT3History: (_t, r) => storeA.receiveT3History(r),
              },
            });

            let svcARef: Effect.Success<ReturnType<typeof makeMeshWriterHandoffService>>;
            let svcBRef: Effect.Success<ReturnType<typeof makeMeshWriterHandoffService>>;

            svcBRef = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envB,
              targetCodexHome: codexHomeB,
              replicaSender: senderB,
              replicaReceiver: storeB,
              transport: {
                stageTarget: (_t, req) =>
                  Effect.gen(function* () {
                    const changed = req.t3History.applicationEvents!.map((line, i) =>
                      i === 0 ? line.replace('"Test"', '"Changed"') : line,
                    );
                    expect(changed[0]).not.toEqual(req.t3History.applicationEvents![0]);
                    const mismatch = yield* Effect.result(
                      svcARef.stageHandoffTarget({
                        ...req,
                        t3History: { ...req.t3History, applicationEvents: changed },
                      }),
                    );
                    expect(Result.isFailure(mismatch)).toBe(true);
                    const staged = yield* svcARef.stageHandoffTarget(req);
                    const staleRetry = yield* Effect.result(
                      svcARef.stageHandoffTarget({
                        ...req,
                        writerGeneration: req.writerGeneration + 1,
                      }),
                    );
                    expect(Result.isFailure(staleRetry)).toBe(true);
                    return staged;
                  }),
                activateTarget: (_t, yr) => svcARef.activateHandoffTarget(yr),
                abortTarget: (_t, inp) => svcARef.abortHandoffTarget(inp),
              },
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlB));

            svcARef = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envA,
              targetCodexHome: codexHomeA,
              replicaSender: senderA,
              replicaReceiver: storeA,
              transport: {
                stageTarget: (_t, req) => svcBRef.stageHandoffTarget(req),
                activateTarget: (_t, yr) => svcBRef.activateHandoffTarget(yr),
                abortTarget: (_t, inp) => svcBRef.abortHandoffTarget(inp),
              },
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlA));

            const cmd1 = CommandId.make("cmd-rt-1");
            const cmd2 = CommandId.make("cmd-rt-2");
            const cmdLost = CommandId.make("cmd-lost-notif");
            const cmdUnknown = CommandId.make("cmd-unknown-notif");

            yield* seedEventsUpTo({
              sql: sqlA,
              count: 5,
              threadId: threadShared,
              commandIdAtEnd: cmd1,
            });

            const reconciled = yield* svcARef.reconcileRuntimeCompletionOnReconnect({
              threadId: threadShared,
              commandId: cmdLost,
              commandType: "message.dispatch",
              probeRuntimeOutcome: Effect.succeed({
                status: "completed" as const,
                outputDigest: "disk-written-ok",
              }),
            });
            expect(reconciled.action).toBe("recovered_result");
            expect(reconciled.reexecuted).toBe(false);

            const reconciledAgain = yield* svcARef.reconcileRuntimeCompletionOnReconnect({
              threadId: threadShared,
              commandId: cmdLost,
              commandType: "message.dispatch",
              probeRuntimeOutcome: Effect.die("must not re-probe already recorded command"),
            });
            expect(reconciledAgain.action).toBe("already_recorded");
            expect(reconciledAgain.reexecuted).toBe(false);

            const blockedUnknown = yield* svcARef.reconcileRuntimeCompletionOnReconnect({
              threadId: threadShared,
              commandId: cmdUnknown,
              commandType: "message.dispatch",
              probeRuntimeOutcome: Effect.succeed({
                status: "unknown" as const,
                reason: "Runtime unreachable after stream drop.",
              }),
            });
            expect(blockedUnknown.action).toBe("blocked_unconfirmed");
            expect(blockedUnknown.reexecuted).toBe(false);

            const ab = yield* svcARef.executePlannedHandoff({
              handoffId: "handoff-ab-1",
              threadId: threadShared,
              projectId: projectB,
              targetEnvironmentId: envB,
              nativeThreadId: nativeIdShared,
              rolloutFilePath: rolloutPathA,
              candidates: makeCandidates(),
              buildT3History: (seq) =>
                Effect.succeed(
                  makeT3History({
                    sourceEnvironmentId: envA,
                    eventSequence: seq,
                    runOrdinal: 1,
                    runId: RunId.make("run-rt-1"),
                    commandReceipts: [
                      {
                        commandId: cmd1,
                        resultSequence: 5,
                        status: "applied",
                        recordedAt: 1_765_713_600_000,
                      },
                    ],
                  }),
                ),
            });
            expect(ab.writerGeneration).toBe(1);

            let bRuns = 0;
            yield* dispatchSimulatedCommand({
              sql: sqlB,
              localEnvironmentId: envB,
              threadId: threadShared,
              commandId: cmd2,
              onRunStarted: () => {
                bRuns += 1;
              },
            });
            expect(bRuns).toBe(1);

            const bHandoff = yield* svcBRef.getHandoffRecord(threadShared);
            expect(bHandoff?.nativeRolloutPath).not.toBeNull();

            const ba = yield* svcBRef.executePlannedHandoff({
              handoffId: "handoff-ba-2",
              threadId: threadShared,
              projectId: projectA,
              targetEnvironmentId: envA,
              nativeThreadId: nativeIdShared,
              rolloutFilePath: bHandoff!.nativeRolloutPath!,
              candidates: makeCandidates(),
              buildT3History: (seq) =>
                Effect.succeed(
                  makeT3History({
                    sourceEnvironmentId: envB,
                    eventSequence: seq,
                    runOrdinal: 2,
                    runId: RunId.make("run-rt-2"),
                    commandReceipts: [
                      {
                        commandId: cmd1,
                        resultSequence: ab.targetSnapshotSequence,
                        status: "applied",
                        recordedAt: 1_765_713_600_000,
                      },
                      {
                        commandId: cmd2,
                        resultSequence: seq,
                        status: "applied",
                        recordedAt: 1_765_713_605_000,
                      },
                    ],
                  }),
                ),
            });
            expect(ba.writerGeneration).toBe(2);

            const bBlockedAfterReturn = yield* Effect.result(
              assertLocalThreadWritableInTransaction(sqlB, {
                threadId: threadShared,
                localEnvironmentId: envB,
                writeKind: "command",
              }),
            );
            expect(Result.isFailure(bBlockedAfterReturn)).toBe(true);

            const aReceiptCmd2 = yield* lookupCommandReceiptInTransaction(sqlA, {
              threadId: threadShared,
              commandId: cmd2,
            });
            expect(aReceiptCmd2?.status).toBe("accepted");
            expect(aReceiptCmd2?.writerGeneration).toBe(2);
          }),
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "rejects mismatched stage and activate ack identity or generation before and after yield, and enforces retry safety",
    () =>
      Effect.gen(function* () {
        clearThreadOwnershipFenceCacheForTests();
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-c2-ack-guards-" });
        const dbPathA = path.join(root, "a.sqlite");
        const dbPathB = path.join(root, "b.sqlite");
        const codexHomeA = path.join(root, "codex-a");
        const codexHomeB = path.join(root, "codex-b");
        const rolloutPathA = path.join(codexHomeA, "sessions", "2026", "12", "14", rolloutFilename);
        yield* fs.makeDirectory(path.dirname(rolloutPathA), { recursive: true });
        yield* fs.writeFileString(rolloutPathA, makeRolloutContent());

        yield* Effect.scoped(
          Effect.gen(function* () {
            const scope = yield* Effect.scope;
            const ctxA = yield* Layer.buildWithScope(
              SqlitePersistence.layerFromPath(dbPathA).pipe(Layer.provide(NodeServices.layer)),
              scope,
            );
            const ctxB = yield* Layer.buildWithScope(
              SqlitePersistence.layerFromPath(dbPathB).pipe(Layer.provide(NodeServices.layer)),
              scope,
            );
            const sqlA = Context.get(ctxA, SqlClient.SqlClient);
            const sqlB = Context.get(ctxB, SqlClient.SqlClient);
            const storeB = yield* makeMeshSessionReplicaStore({
              rootDir: path.join(root, "rep-b"),
              localEnvironmentId: envB,
              localRole: "compute",
              encryptionKey,
            });
            const senderA = yield* makeMeshSessionReplicaService({
              rootDir: path.join(root, "rep-a"),
              localEnvironmentId: envA,
              transport: {
                sendChunk: (_t, f) => storeB.receiveChunk(f),
                sendT3History: (_t, r) => storeB.receiveT3History(r),
              },
            });
            const svcB = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envB,
              targetCodexHome: codexHomeB,
              replicaReceiver: storeB,
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlB));

            let stageAckMode: "bad_handoff" | "bad_thread" | "bad_generation" | "valid" =
              "bad_handoff";
            let activateAckMode:
              | "bad_handoff"
              | "bad_thread"
              | "bad_source"
              | "bad_target"
              | "bad_generation"
              | "valid" = "bad_handoff";
            let activateCalls = 0;
            let notifyCalls = 0;

            const svcA = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envA,
              targetCodexHome: codexHomeA,
              replicaSender: senderA,
              transport: {
                stageTarget: (_t, req) =>
                  svcB.stageHandoffTarget(req).pipe(
                    Effect.map((ack) => {
                      if (stageAckMode === "bad_handoff") {
                        return { ...ack, handoffId: "wrong-handoff-id" as typeof ack.handoffId };
                      }
                      if (stageAckMode === "bad_thread") {
                        return { ...ack, threadId: ThreadId.make("thread-wrong") };
                      }
                      if (stageAckMode === "bad_generation") {
                        return { ...ack, writerGeneration: ack.writerGeneration + 1 };
                      }
                      return ack;
                    }),
                  ),
                activateTarget: (_t, yr) =>
                  Effect.sync(() => {
                    activateCalls += 1;
                  }).pipe(
                    Effect.andThen(svcB.activateHandoffTarget(yr)),
                    Effect.map((ack) => {
                      if (activateAckMode === "bad_handoff") {
                        return { ...ack, handoffId: "wrong-handoff-id" as typeof ack.handoffId };
                      }
                      if (activateAckMode === "bad_thread") {
                        return { ...ack, threadId: ThreadId.make("thread-wrong") };
                      }
                      if (activateAckMode === "bad_source") {
                        return { ...ack, sourceEnvironmentId: EnvironmentId.make("env-wrong-src") };
                      }
                      if (activateAckMode === "bad_target") {
                        return { ...ack, targetEnvironmentId: EnvironmentId.make("env-wrong-tgt") };
                      }
                      if (activateAckMode === "bad_generation") {
                        return { ...ack, writerGeneration: ack.writerGeneration + 1 };
                      }
                      return ack;
                    }),
                  ),
                abortTarget: (_t, inp) => svcB.abortHandoffTarget(inp),
                notifyHandoffComplete: () =>
                  Effect.sync(() => {
                    notifyCalls += 1;
                  }),
              },
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlA));

            yield* seedEventsUpTo({ sql: sqlA, count: 4, threadId: threadShared });

            const handoffInput = {
              handoffId: "handoff-ack-guards-1",
              threadId: threadShared,
              projectId: projectB,
              targetEnvironmentId: envB,
              nativeThreadId: nativeIdShared,
              rolloutFilePath: rolloutPathA,
              candidates: makeCandidates(),
              buildT3History: (seq: number) =>
                Effect.succeed(
                  makeT3History({
                    sourceEnvironmentId: envA,
                    eventSequence: seq,
                    runOrdinal: 1,
                    runId: RunId.make("run-ack-1"),
                    commandReceipts: [],
                  }),
                ),
            };

            for (const mode of ["bad_handoff", "bad_thread", "bad_generation"] as const) {
              stageAckMode = mode;
              const res = yield* Effect.result(svcA.executePlannedHandoff(handoffInput));
              expect(Result.isFailure(res)).toBe(true);
              if (Result.isFailure(res)) {
                expect(res.failure.stage).toBe("stage_target");
                expect(res.failure.code).toBe("invalid_state");
              }
              expect((yield* svcA.getHandoffRecord(threadShared))?.state).toBe("target_staging");
              expect(activateCalls).toBe(0);
              expect(notifyCalls).toBe(0);
            }

            stageAckMode = "valid";

            for (const mode of [
              "bad_handoff",
              "bad_thread",
              "bad_source",
              "bad_target",
              "bad_generation",
            ] as const) {
              activateAckMode = mode;
              const res = yield* Effect.result(svcA.executePlannedHandoff(handoffInput));
              expect(Result.isFailure(res)).toBe(true);
              if (Result.isFailure(res)) {
                expect(res.failure.stage).toBe("activate");
                expect(res.failure.code).toBe("invalid_state");
              }
              expect((yield* svcA.getHandoffRecord(threadShared))?.state).toBe("yielded");
              expect(notifyCalls).toBe(0);
            }

            const wrongRetryId = yield* Effect.result(
              svcA.executePlannedHandoff({
                ...handoffInput,
                handoffId: "handoff-other-id",
              }),
            );
            expect(Result.isFailure(wrongRetryId)).toBe(true);
            if (Result.isFailure(wrongRetryId)) {
              expect(wrongRetryId.failure.code).toBe("invalid_state");
            }

            const wrongRetryTarget = yield* Effect.result(
              svcA.executePlannedHandoff({
                ...handoffInput,
                targetEnvironmentId: EnvironmentId.make("env-node-c"),
              }),
            );
            expect(Result.isFailure(wrongRetryTarget)).toBe(true);
            if (Result.isFailure(wrongRetryTarget)) {
              expect(wrongRetryTarget.failure.code).toBe("invalid_state");
            }

            const abortAfterYield = yield* Effect.result(
              svcA.abortPlannedHandoff({
                threadId: threadShared,
                handoffId: handoffInput.handoffId,
              }),
            );
            expect(Result.isFailure(abortAfterYield)).toBe(true);
            if (Result.isFailure(abortAfterYield)) {
              expect(abortAfterYield.failure.code).toBe("cannot_abort_after_yield");
            }

            const resumeWithBadAck = yield* Effect.result(svcA.resumePendingHandoffs());
            expect(Result.isFailure(resumeWithBadAck)).toBe(true);
            expect((yield* svcA.getHandoffRecord(threadShared))?.state).toBe("yielded");
            expect(notifyCalls).toBe(0);

            activateAckMode = "valid";
            const completed = yield* svcA.executePlannedHandoff(handoffInput);
            expect(completed.handoffId).toBe(handoffInput.handoffId);
            expect(completed.alreadyActivated).toBe(true);
            expect((yield* svcA.getHandoffRecord(threadShared))?.state).toBe("completed");
            expect(notifyCalls).toBe(1);
          }),
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "resolves targetCodexHome dynamically at runtime with priority over static config and forwards rolloutSnapshot on pre and tail replication",
    () =>
      Effect.gen(function* () {
        clearThreadOwnershipFenceCacheForTests();
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-c2-dynamic-home-snap-" });
        const dbPathA = path.join(root, "a.sqlite");
        const dbPathB = path.join(root, "b.sqlite");
        const staticCodexHomeB = path.join(root, "codex-b-static");
        const dynamicCodexHomeB = path.join(root, "codex-b-dynamic");
        const missingRolloutPathA = path.join(root, "nonexistent", rolloutFilename);
        const snapshotBytes = new TextEncoder().encode(makeRolloutContent());
        const rolloutSnapshot: NonNullable<ReplicateCompletedTurnInput["rolloutSnapshot"]> = {
          rolloutFile: RolloutFileName.make(rolloutFilename),
          bytes: snapshotBytes,
        };

        yield* Effect.scoped(
          Effect.gen(function* () {
            const scope = yield* Effect.scope;
            const ctxA = yield* Layer.buildWithScope(
              SqlitePersistence.layerFromPath(dbPathA).pipe(Layer.provide(NodeServices.layer)),
              scope,
            );
            const ctxB = yield* Layer.buildWithScope(
              SqlitePersistence.layerFromPath(dbPathB).pipe(Layer.provide(NodeServices.layer)),
              scope,
            );
            const sqlA = Context.get(ctxA, SqlClient.SqlClient);
            const sqlB = Context.get(ctxB, SqlClient.SqlClient);
            const storeB = yield* makeMeshSessionReplicaStore({
              rootDir: path.join(root, "rep-b"),
              localEnvironmentId: envB,
              localRole: "compute",
              encryptionKey,
            });
            const senderA = yield* makeMeshSessionReplicaService({
              rootDir: path.join(root, "rep-a"),
              localEnvironmentId: envA,
              transport: {
                sendChunk: (_t, f) => storeB.receiveChunk(f),
                sendT3History: (_t, r) => storeB.receiveT3History(r),
              },
            });

            const forwardedSnapshots: Array<ReplicateCompletedTurnInput["rolloutSnapshot"]> = [];
            let resolvedHome: string | undefined = undefined;

            const svcB = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envB,
              resolveTargetCodexHome: Effect.sync(() => resolvedHome),
              replicaReceiver: storeB,
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlB));

            const svcA = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envA,
              replicaSender: {
                replicateCompletedTurn: (inp) =>
                  Effect.sync(() => {
                    forwardedSnapshots.push(inp.rolloutSnapshot);
                  }).pipe(Effect.andThen(senderA.replicateCompletedTurn(inp))),
              },
              transport: {
                stageTarget: (_t, req) => svcB.stageHandoffTarget(req),
                activateTarget: (_t, yr) => svcB.activateHandoffTarget(yr),
                abortTarget: (_t, inp) => svcB.abortHandoffTarget(inp),
              },
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlA));

            yield* seedEventsUpTo({ sql: sqlA, count: 4, threadId: threadShared });

            const handoffInput = {
              handoffId: "handoff-dynamic-home-1",
              threadId: threadShared,
              projectId: projectB,
              targetEnvironmentId: envB,
              nativeThreadId: nativeIdShared,
              rolloutFilePath: missingRolloutPathA,
              rolloutSnapshot,
              candidates: makeCandidates(),
              buildT3History: (seq: number) =>
                Effect.succeed(
                  makeT3History({
                    sourceEnvironmentId: envA,
                    eventSequence: seq,
                    runOrdinal: 1,
                    runId: RunId.make("run-dyn-1"),
                    commandReceipts: [],
                  }),
                ),
            };

            const missingHomeRes = yield* Effect.result(svcA.executePlannedHandoff(handoffInput));
            expect(Result.isFailure(missingHomeRes)).toBe(true);
            if (Result.isFailure(missingHomeRes)) {
              expect(missingHomeRes.failure.stage).toBe("stage_target");
              expect(missingHomeRes.failure.code).toBe("replica_failed");
            }
            expect(forwardedSnapshots).toHaveLength(2);
            expect(forwardedSnapshots[0]).toBe(rolloutSnapshot);
            expect(forwardedSnapshots[1]).toBe(rolloutSnapshot);

            resolvedHome = dynamicCodexHomeB;
            const svcBWithStaticFallback = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envB,
              targetCodexHome: staticCodexHomeB,
              resolveTargetCodexHome: Effect.sync(() => resolvedHome),
              replicaReceiver: storeB,
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlB));
            const svcAWithFallbackTarget = yield* makeMeshWriterHandoffService({
              localEnvironmentId: envA,
              replicaSender: senderA,
              transport: {
                stageTarget: (_t, req) => svcBWithStaticFallback.stageHandoffTarget(req),
                activateTarget: (_t, yr) => svcBWithStaticFallback.activateHandoffTarget(yr),
                abortTarget: (_t, inp) => svcBWithStaticFallback.abortHandoffTarget(inp),
              },
            }).pipe(Effect.provideService(SqlClient.SqlClient, sqlA));

            const completed = yield* svcAWithFallbackTarget.executePlannedHandoff(handoffInput);
            expect(completed.handoffId).toBe(handoffInput.handoffId);
            const bRecord = yield* svcBWithStaticFallback.getHandoffRecord(threadShared);
            expect(bRecord?.nativeRolloutPath?.startsWith(dynamicCodexHomeB)).toBe(true);
            expect(yield* fs.exists(bRecord!.nativeRolloutPath!)).toBe(true);
            expect(yield* fs.exists(staticCodexHomeB)).toBe(false);
          }),
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );
});
