// @effect-diagnostics nodeBuiltinImport:off
import * as NodeZlib from "node:zlib";
import {
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as EventStore from "../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as Projects from "../project/ProjectService.ts";
import * as MeshEventReplication from "./MeshEventReplication.ts";

const environmentId = EnvironmentId.make("mesh-replication-test-local");
const baseLayer = EventStore.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory));
const layer = MeshEventReplication.layer.pipe(
  Layer.provideMerge(
    Layer.mergeAll(
      baseLayer,
      Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
        getEnvironmentId: Effect.succeed(environmentId),
      }),
      Layer.succeed(ThreadManagement.ThreadManagementService, {} as never),
      Layer.succeed(Projects.ProjectService, {} as never),
    ),
  ),
);

it.layer(layer)("MeshEventReplication", (it) => {
  it.effect("ingests remote events idempotently and persists a readable offline shell", () =>
    Effect.gen(function* () {
      const replication = yield* MeshEventReplication.MeshEventReplication;
      const sql = yield* SqlClient.SqlClient;
      const originEnvironmentId = EnvironmentId.make("mesh-replication-test-peer");
      const threadId = ThreadId.make("thread:replication-test");
      const shell = {
        schemaVersion: 1,
        snapshotSequence: 4,
        projects: [],
        threads: [{ id: threadId }],
        archivedThreads: [],
      } as never;

      yield* replication.hydratePeerSnapshot({ originEnvironmentId, snapshot: shell });
      const envelope = {
        originEnvironmentId,
        sequence: 5,
        event: {
          aggregateKind: "thread",
          aggregateId: threadId,
          eventId: "event:remote-5",
          type: "thread.updated",
          occurredAt: "2026-01-01T00:00:00.000Z",
        },
        threadShell: { id: threadId } as never,
        threadLocation: "active" as const,
      };
      yield* replication.ingestEnvelope(envelope);
      yield* replication.ingestEnvelope(envelope);

      const [cached, eventRows, cursorRows] = yield* Effect.all([
        replication.readCachedShellSnapshot(originEnvironmentId),
        sql<{
          readonly count: number;
        }>`SELECT COUNT(*) AS count FROM mesh_remote_events WHERE origin_environment_id = ${originEnvironmentId}`,
        sql<{
          readonly last_sequence: number;
        }>`SELECT last_sequence FROM mesh_remote_cursors WHERE origin_environment_id = ${originEnvironmentId}`,
      ]);
      assert.strictEqual(cached.threads[0]?.id, threadId);
      assert.deepStrictEqual(eventRows, [{ count: 1 }]);
      assert.deepStrictEqual(cursorRows, [{ last_sequence: 5 }]);
    }),
  );

  it.effect(
    "folds post-snapshot domain events onto cached projections for zero-loss offline reading",
    () =>
      Effect.gen(function* () {
        const replication = yield* MeshEventReplication.MeshEventReplication;
        const originEnvironmentId = EnvironmentId.make("mesh-replication-folding-peer");
        const threadId = ThreadId.make("thread:folding-test");
        const projectId = ProjectId.make("project:folding-test");
        const providerInstanceId = ProviderInstanceId.make("codex-default");
        const messageId = MessageId.make("msg:folding-user-1");
        const assistantMsgId = MessageId.make("msg:folding-assistant-1");

        // 1. Ingest thread.created without an attached projection snapshot
        yield* replication.ingestEnvelope({
          originEnvironmentId,
          sequence: 10,
          event: {
            sequence: 10,
            aggregateKind: "thread",
            aggregateId: threadId,
            eventId: EventId.make("evt:10"),
            occurredAt: "2026-12-02T01:00:00.000Z",
            event: {
              id: EventId.make("evt:10"),
              threadId,
              type: "thread.created",
              providerInstanceId,
              occurredAt: "2026-12-02T01:00:00.000Z",
              payload: {
                id: threadId,
                projectId,
                title: "Offline Folding Test",
                providerInstanceId,
                modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: "main",
                worktreePath: null,
                activeProviderThreadId: null,
                pullRequests: [],
                lineage: {
                  parentThreadId: null,
                  relationshipToParent: null,
                  rootThreadId: threadId,
                },
                forkedFrom: null,
                createdBy: "user",
                creationSource: "web",
                createdAt: "2026-12-02T01:00:00.000Z",
                updatedAt: "2026-12-02T01:00:00.000Z",
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                snoozedUntil: null,
                snoozedAt: null,
                lastVisitedAt: null,
                deletedAt: null,
              },
            },
          },
        });

        // 2. Ingest streaming message.updated + turn-item.updated deltas before run settles
        yield* replication.ingestEnvelope({
          originEnvironmentId,
          sequence: 11,
          event: {
            sequence: 11,
            aggregateKind: "thread",
            aggregateId: threadId,
            eventId: EventId.make("evt:11"),
            occurredAt: "2026-12-02T01:00:02.000Z",
            event: {
              id: EventId.make("evt:11"),
              threadId,
              type: "message.updated",
              providerInstanceId,
              occurredAt: "2026-12-02T01:00:02.000Z",
              payload: {
                id: messageId,
                threadId,
                runId: null,
                nodeId: null,
                role: "user",
                text: "Hello before power loss!",
                attachments: [],
                streaming: false,
                createdBy: "user",
                creationSource: "web",
                createdAt: "2026-12-02T01:00:01.000Z",
                updatedAt: "2026-12-02T01:00:02.000Z",
              },
            },
          },
        });

        yield* replication.ingestEnvelope({
          originEnvironmentId,
          sequence: 12,
          event: {
            sequence: 12,
            aggregateKind: "thread",
            aggregateId: threadId,
            eventId: EventId.make("evt:12"),
            occurredAt: "2026-12-02T01:00:03.000Z",
            event: {
              id: EventId.make("evt:12"),
              threadId,
              type: "turn-item.updated",
              providerInstanceId,
              occurredAt: "2026-12-02T01:00:03.000Z",
              payload: {
                id: TurnItemId.make("item:assistant-1"),
                threadId,
                runId: null,
                nodeId: null,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                status: "running",
                title: null,
                startedAt: "2026-12-02T01:00:02.500Z",
                completedAt: null,
                updatedAt: "2026-12-02T01:00:03.000Z",
                type: "assistant_message",
                messageId: assistantMsgId,
                text: "Partial streaming response survived!",
                streaming: true,
              },
            },
          },
        });

        const folded = yield* replication.readCachedThreadProjection(originEnvironmentId, threadId);
        assert.isNotNull(folded);
        assert.strictEqual(folded!.thread.title, "Offline Folding Test");
        assert.strictEqual(folded!.messages.length, 1);
        assert.strictEqual(folded!.messages[0]?.text, "Hello before power loss!");
        assert.strictEqual(folded!.turnItems.length, 1);
        assert.strictEqual(folded!.visibleTurnItems.length, 1);
        if (folded!.visibleTurnItems[0]?.item.type === "assistant_message") {
          assert.strictEqual(
            folded!.visibleTurnItems[0].item.text,
            "Partial streaming response survived!",
          );
        } else {
          assert.fail("Expected assistant_message visible turn item");
        }

        const cachedShell = yield* replication.readCachedShellSnapshot(originEnvironmentId);
        assert.strictEqual(cachedShell.threads.length, 1);
        assert.strictEqual(cachedShell.threads[0]?.title, "Offline Folding Test");
      }),
  );

  it.effect(
    "accepts multiple baseline envelopes sharing the same high-water sequence and decompresses gzipped projections",
    () =>
      Effect.gen(function* () {
        const replication = yield* MeshEventReplication.MeshEventReplication;
        const originEnvironmentId = EnvironmentId.make("mesh-replication-baseline-peer");
        const p1 = ProjectId.make("project:base-1");
        const p2 = ProjectId.make("project:base-2");
        const t1 = ThreadId.make("thread:base-1");
        const providerInstanceId = ProviderInstanceId.make("codex-default");

        yield* replication.ingestEnvelope({
          originEnvironmentId,
          sequence: 500,
          isBaseline: true,
          event: {
            aggregateKind: "project",
            aggregateId: p1,
            eventId: "baseline:p1:500",
            type: "project.created",
          },
          projectShell: { id: p1 } as never,
        });
        yield* replication.ingestEnvelope({
          originEnvironmentId,
          sequence: 500,
          isBaseline: true,
          event: {
            aggregateKind: "project",
            aggregateId: p2,
            eventId: "baseline:p2:500",
            type: "project.created",
          },
          projectShell: { id: p2 } as never,
        });

        const rawProj = JSON.stringify({
          thread: {
            id: t1,
            projectId: p1,
            title: "Gzipped Baseline Thread",
            providerInstanceId,
            modelSelection: { instanceId: providerInstanceId, model: "gpt-5.4" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: "main",
            worktreePath: null,
            activeProviderThreadId: null,
            pullRequests: [],
            lineage: {
              parentThreadId: null,
              relationshipToParent: null,
              rootThreadId: t1,
            },
            forkedFrom: null,
            createdBy: "user",
            creationSource: "web",
            createdAt: "2026-12-02T01:00:00.000Z",
            updatedAt: "2026-12-02T01:00:00.000Z",
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            snoozedUntil: null,
            snoozedAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
          messages: [],
          providerThreads: [],
          runs: [],
          turnItems: [],
          visibleTurnItems: [],
          requests: [],
          checkpoints: [],
          checkpointScopes: [],
          backgroundTasks: [],
        });
        const gzipped = NodeZlib.gzipSync(Buffer.from(rawProj, "utf8")).toString("base64");
        yield* replication.ingestEnvelope({
          originEnvironmentId,
          sequence: 500,
          isBaseline: true,
          event: {
            aggregateKind: "thread",
            aggregateId: t1,
            eventId: "baseline:t1:500",
            type: "thread.baseline",
          },
          threadShell: { id: t1, archivedAt: null } as never,
          threadLocation: "active",
          threadProjectionGzip: gzipped,
          snapshotSequence: 500,
        });

        const cachedShell = yield* replication.readCachedShellSnapshot(originEnvironmentId);
        assert.strictEqual(cachedShell.projects.length, 2);
        assert.strictEqual(cachedShell.threads.length, 1);
        const cachedProj = yield* replication.readCachedThreadProjection(originEnvironmentId, t1);
        assert.isNotNull(cachedProj);
        assert.strictEqual(cachedProj!.thread.title, "Gzipped Baseline Thread");
      }),
  );
});
