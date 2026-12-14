import {
  EnvironmentId,
  MessageId,
  OrchestrationV2ShellSnapshot,
  OrchestrationV2ThreadProjection,
  ThreadId,
} from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import {
  buildDeliveryId,
  ingestHomeQaDelta,
  listHomeQaThreads,
  readHomeQaThread,
  readHomeQaThreadByLegacyRef,
  resolveClusterThreadRef,
} from "./MeshHomeQaArchive.ts";
import {
  homeQaRecordToThreadProjection,
  listHomeQaOriginEnvironments,
  listOriginHomeQaThreads,
  mergeOfflineShellWithHomeQa,
  readOriginHomeQaThread,
  type HomeQaArchiveReader,
} from "./MeshOfflineQa.ts";

const decodeThreadProjection = Schema.decodeEffect(OrchestrationV2ThreadProjection);
const decodeShellSnapshot = Schema.decodeEffect(OrchestrationV2ShellSnapshot);

function makeSqlReader(sql: SqlClient.SqlClient): HomeQaArchiveReader {
  return {
    listHomeQaThreads: (input) => listHomeQaThreads(sql, input),
    readHomeQaThread: (input) => readHomeQaThread(sql, input),
    readHomeQaThreadByLegacyRef: (input) => readHomeQaThreadByLegacyRef(sql, input),
  };
}

it.layer(SqlitePersistence.layerMemory)("MeshOfflineQa", (it) => {
  it.effect("isolates Home QA archive reads by cluster and origin environment", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const reader = makeSqlReader(sql);
      const clusterA = "cluster-prod-a";
      const clusterB = "cluster-other-b";
      const envA = EnvironmentId.make("env-origin-a");
      const envB = EnvironmentId.make("env-origin-b");
      const sharedThreadId = ThreadId.make("thread:shared-1");

      const refA = resolveClusterThreadRef({
        clusterId: clusterA,
        originEnvironmentId: envA,
        originThreadId: sharedThreadId,
      });
      const refB = resolveClusterThreadRef({
        clusterId: clusterA,
        logicalThreadId: ThreadId.make("logical:env-b-only"),
        originEnvironmentId: envB,
        originThreadId: sharedThreadId,
      });
      const refOtherCluster = resolveClusterThreadRef({
        clusterId: clusterB,
        originEnvironmentId: envA,
        originThreadId: ThreadId.make("thread:other-cluster"),
      });

      yield* ingestHomeQaDelta(sql, {
        schemaVersion: 1,
        deliveryId: buildDeliveryId(refA, "message.upsert", 2, "m-a1"),
        kind: "message.upsert",
        threadRef: refA,
        sequence: 2,
        revision: 2,
        occurredAt: "2026-12-14T10:00:00.000Z",
        title: "Alpha Thread",
        message: {
          messageId: MessageId.make("m-a1"),
          role: "user",
          text: "Question on A",
          createdAt: "2026-12-14T10:00:00.000Z",
          updatedAt: "2026-12-14T10:00:00.000Z",
          terminalStatus: null,
          editedAt: null,
          deletedAt: null,
          revision: 2,
        },
      });
      yield* ingestHomeQaDelta(sql, {
        schemaVersion: 1,
        deliveryId: buildDeliveryId(refB, "message.upsert", 3, "m-b1"),
        kind: "message.upsert",
        threadRef: refB,
        sequence: 3,
        revision: 3,
        occurredAt: "2026-12-14T10:01:00.000Z",
        title: "Beta Thread",
        message: {
          messageId: MessageId.make("m-b1"),
          role: "user",
          text: "Question on B",
          createdAt: "2026-12-14T10:01:00.000Z",
          updatedAt: "2026-12-14T10:01:00.000Z",
          terminalStatus: null,
          editedAt: null,
          deletedAt: null,
          revision: 3,
        },
      });
      yield* ingestHomeQaDelta(sql, {
        schemaVersion: 1,
        deliveryId: buildDeliveryId(refOtherCluster, "thread.upsert", 4),
        kind: "thread.upsert",
        threadRef: refOtherCluster,
        sequence: 4,
        revision: 4,
        occurredAt: "2026-12-14T10:02:00.000Z",
        title: "Foreign Cluster Thread",
      });

      const listA = yield* listOriginHomeQaThreads(reader, {
        clusterId: clusterA,
        originEnvironmentId: envA,
      });
      assert.strictEqual(listA.length, 1);
      assert.strictEqual(listA[0]?.title, "Alpha Thread");

      const readA = yield* readOriginHomeQaThread(reader, {
        clusterId: clusterA,
        originEnvironmentId: envA,
        threadId: sharedThreadId,
      });
      assert.isNotNull(readA);
      assert.strictEqual(readA!.messages[0]?.text, "Question on A");

      const crossOriginByLogical = yield* readOriginHomeQaThread(reader, {
        clusterId: clusterA,
        originEnvironmentId: envA,
        threadId: refB.logicalThreadId,
      });
      assert.isNull(crossOriginByLogical);

      const readBByLogical = yield* readOriginHomeQaThread(reader, {
        clusterId: clusterA,
        originEnvironmentId: envB,
        threadId: refB.logicalThreadId,
      });
      assert.isNotNull(readBByLogical);
      assert.strictEqual(readBByLogical!.messages[0]?.text, "Question on B");

      const origins = yield* listHomeQaOriginEnvironments(reader, {
        clusterId: clusterA,
        excludeEnvironmentIds: [envB],
      });
      assert.deepStrictEqual(origins, [envA]);
    }),
  );

  it.effect(
    "builds schema-valid read-only degraded projection and shell without forging native resume",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const reader = makeSqlReader(sql);
        const clusterId = "cluster-degraded";
        const envId = EnvironmentId.make("env-s1");
        const threadId = ThreadId.make("thread:degraded-1");
        const ref = resolveClusterThreadRef({
          clusterId,
          originEnvironmentId: envId,
          originThreadId: threadId,
        });

        yield* ingestHomeQaDelta(sql, {
          schemaVersion: 1,
          deliveryId: buildDeliveryId(ref, "message.upsert", 10, "msg-u1"),
          kind: "message.upsert",
          threadRef: ref,
          sequence: 10,
          revision: 10,
          occurredAt: "2026-12-14T11:00:00.000Z",
          title: "Degraded QA Thread",
          message: {
            messageId: MessageId.make("msg-u1"),
            role: "user",
            text: "How do I deploy?",
            createdAt: "2026-12-14T11:00:00.000Z",
            updatedAt: "2026-12-14T11:00:00.000Z",
            terminalStatus: null,
            editedAt: null,
            deletedAt: null,
            revision: 10,
          },
        });
        yield* ingestHomeQaDelta(sql, {
          schemaVersion: 1,
          deliveryId: buildDeliveryId(ref, "message.upsert", 11, "msg-a1"),
          kind: "message.upsert",
          threadRef: ref,
          sequence: 11,
          revision: 11,
          occurredAt: "2026-12-14T11:00:05.000Z",
          terminalStatus: "completed",
          message: {
            messageId: MessageId.make("msg-a1"),
            role: "assistant",
            text: "Run the single-package installer.",
            createdAt: "2026-12-14T11:00:05.000Z",
            updatedAt: "2026-12-14T11:00:05.000Z",
            terminalStatus: "completed",
            editedAt: null,
            deletedAt: null,
            revision: 11,
          },
        });

        const record = yield* readOriginHomeQaThread(reader, {
          clusterId,
          originEnvironmentId: envId,
          threadId,
        });
        assert.isNotNull(record);

        const projection = homeQaRecordToThreadProjection(record!);
        const decodedProjection = yield* decodeThreadProjection(projection);
        assert.strictEqual(decodedProjection.thread.id, threadId);
        assert.isNull(decodedProjection.thread.activeProviderThreadId);
        assert.isNull(decodedProjection.thread.forkedFrom);
        assert.isUndefined(decodedProjection.thread.recoveredFrom);
        assert.deepStrictEqual(decodedProjection.providerSessions, []);
        assert.deepStrictEqual(decodedProjection.providerThreads, []);
        assert.deepStrictEqual(decodedProjection.providerTurns, []);
        assert.deepStrictEqual(decodedProjection.runs, []);
        assert.deepStrictEqual(decodedProjection.attempts, []);
        assert.deepStrictEqual(decodedProjection.nodes, []);
        assert.deepStrictEqual(decodedProjection.checkpoints, []);
        assert.strictEqual(decodedProjection.messages.length, 2);
        assert.strictEqual(decodedProjection.visibleTurnItems.length, 2);
        assert.strictEqual(decodedProjection.messages[0]?.streaming, false);
        assert.strictEqual(decodedProjection.messages[1]?.streaming, false);

        const merged = mergeOfflineShellWithHomeQa({
          originEnvironmentId: envId,
          cachedShell: null,
          qaThreads: [record!],
          originLabel: "s1",
        });
        assert.isNotNull(merged);
        const decodedShell = yield* decodeShellSnapshot(merged!.snapshot);
        assert.strictEqual(merged!.usedHomeQa, true);
        assert.strictEqual(decodedShell.snapshotSequence, 11);
        assert.strictEqual(decodedShell.projects.length, 1);
        assert.strictEqual(decodedShell.threads.length, 1);
        assert.isNull(decodedShell.threads[0]?.activeProviderThreadId);
        assert.isNull(decodedShell.threads[0]?.activeRunId);
        assert.strictEqual(decodedShell.threads[0]?.status, "completed");
      }),
  );
});
