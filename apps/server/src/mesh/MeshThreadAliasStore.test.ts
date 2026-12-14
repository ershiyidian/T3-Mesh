import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

import { runMigrations } from "../persistence/Migrations.ts";
import { deriveLegacyLogicalThreadId } from "./MeshHomeQaArchive.ts";
import { mergeMeshShellSnapshots } from "./MeshShellAggregator.ts";
import {
  listMeshThreadAliases,
  syncThreadAliasFromWriterHandoffInTransaction,
} from "./MeshThreadAliasStore.ts";
import {
  upsertWriterHandoffInTransaction,
  type WriterHandoffRecord,
  type WriterHandoffState,
} from "./MeshWriterHandoffStore.ts";

const envA = EnvironmentId.make("env-a");
const envB = EnvironmentId.make("env-b");
const envC = EnvironmentId.make("env-c");
const threadId = ThreadId.make("thread-handoff-alias-1");

const makeHandoff = (input: {
  readonly handoffId: string;
  readonly role: "source" | "target";
  readonly state: WriterHandoffState;
  readonly sourceEnvironmentId: EnvironmentId;
  readonly targetEnvironmentId: EnvironmentId;
  readonly writerGeneration: number;
  readonly updatedAt: number;
}): WriterHandoffRecord => ({
  threadId,
  handoffId: input.handoffId,
  role: input.role,
  state: input.state,
  sourceEnvironmentId: input.sourceEnvironmentId,
  targetEnvironmentId: input.targetEnvironmentId,
  writerGeneration: input.writerGeneration,
  sourceFinalSequence: null,
  targetSnapshotSequence: null,
  boundary: null,
  yieldProof: null,
  nativeRolloutPath: null,
  t3History: null,
  lastError: null,
  createdAt: input.updatedAt,
  updatedAt: input.updatedAt,
  yieldedAt:
    input.state === "yielded" || input.state === "completed" || input.state === "activated"
      ? input.updatedAt
      : null,
  activatedAt: input.state === "completed" || input.state === "activated" ? input.updatedAt : null,
});

describe("MeshThreadAliasStore", () => {
  it.effect(
    "tracks real handoff state transitions and preserves origin across multi-hop handoffs",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* runMigrations();

        for (const state of [
          "preparing",
          "draining",
          "tail_replicating",
          "target_staging",
          "staged_inactive",
          "aborted",
        ] as const) {
          yield* upsertWriterHandoffInTransaction(
            sql,
            makeHandoff({
              handoffId: `h1-${state}`,
              role: state === "staged_inactive" ? "target" : "source",
              state,
              sourceEnvironmentId: envA,
              targetEnvironmentId: envB,
              writerGeneration: 1,
              updatedAt: 100,
            }),
          );
          const [alias] = yield* listMeshThreadAliases(sql);
          expect(alias).toMatchObject({
            threadId,
            logicalThreadId: deriveLegacyLogicalThreadId(envA, threadId),
            originEnvironmentId: envA,
            writerRef: { environmentId: envA, threadId },
            writerGeneration: 1,
            handoffState: state,
            legacyRefs: [{ environmentId: envA, threadId }],
            conflicted: false,
          });
        }

        yield* upsertWriterHandoffInTransaction(
          sql,
          makeHandoff({
            handoffId: "h1-yield",
            role: "source",
            state: "yielded",
            sourceEnvironmentId: envA,
            targetEnvironmentId: envB,
            writerGeneration: 1,
            updatedAt: 200,
          }),
        );
        const [afterHop1] = yield* listMeshThreadAliases(sql);
        expect(afterHop1).toMatchObject({
          logicalThreadId: deriveLegacyLogicalThreadId(envA, threadId),
          originEnvironmentId: envA,
          writerRef: { environmentId: envB, threadId },
          writerGeneration: 1,
          handoffState: "yielded",
          legacyRefs: [
            { environmentId: envA, threadId },
            { environmentId: envB, threadId },
          ],
          conflicted: false,
        });

        yield* upsertWriterHandoffInTransaction(
          sql,
          makeHandoff({
            handoffId: "h2-prep",
            role: "source",
            state: "preparing",
            sourceEnvironmentId: envB,
            targetEnvironmentId: envC,
            writerGeneration: 2,
            updatedAt: 300,
          }),
        );
        const [hop2Preparing] = yield* listMeshThreadAliases(sql);
        expect(hop2Preparing).toMatchObject({
          logicalThreadId: deriveLegacyLogicalThreadId(envA, threadId),
          originEnvironmentId: envA,
          writerRef: { environmentId: envB, threadId },
          writerGeneration: 2,
          handoffState: "preparing",
          legacyRefs: [
            { environmentId: envA, threadId },
            { environmentId: envB, threadId },
          ],
          conflicted: false,
        });

        yield* upsertWriterHandoffInTransaction(
          sql,
          makeHandoff({
            handoffId: "h2-done",
            role: "target",
            state: "activated",
            sourceEnvironmentId: envB,
            targetEnvironmentId: envC,
            writerGeneration: 2,
            updatedAt: 400,
          }),
        );
        const [afterHop2] = yield* listMeshThreadAliases(sql);
        expect(afterHop2).toMatchObject({
          logicalThreadId: deriveLegacyLogicalThreadId(envA, threadId),
          originEnvironmentId: envA,
          writerRef: { environmentId: envC, threadId },
          writerGeneration: 2,
          handoffState: "activated",
          legacyRefs: [
            { environmentId: envA, threadId },
            { environmentId: envB, threadId },
            { environmentId: envC, threadId },
          ],
          conflicted: false,
        });
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect(
    "marks same-generation conflicting writers or leases as conflicted and blocks misrouting",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* runMigrations();

        yield* syncThreadAliasFromWriterHandoffInTransaction(
          sql,
          makeHandoff({
            handoffId: "h1",
            role: "source",
            state: "completed",
            sourceEnvironmentId: envA,
            targetEnvironmentId: envB,
            writerGeneration: 1,
            updatedAt: 100,
          }),
        );
        yield* sql`
          INSERT INTO mesh_thread_ownership_leases (thread_id, owner_environment_id, owner_epoch, updated_at)
          VALUES (${threadId}, ${envC}, 1, 150)
        `;

        const aliases = yield* listMeshThreadAliases(sql);
        expect(aliases).toHaveLength(1);
        expect(aliases[0]).toMatchObject({
          logicalThreadId: deriveLegacyLogicalThreadId(envA, threadId),
          writerRef: null,
          conflicted: true,
          legacyRefs: [
            { environmentId: envA, threadId },
            { environmentId: envB, threadId },
            { environmentId: envC, threadId },
          ],
        });

        const view = mergeMeshShellSnapshots([], 200, [], [], "cluster-1", aliases);
        expect(view.threadAliases).toEqual([
          {
            clusterId: "cluster-1",
            logicalThreadId: deriveLegacyLogicalThreadId(envA, threadId),
            legacyRefs: [
              { environmentId: envA, threadId },
              { environmentId: envB, threadId },
              { environmentId: envC, threadId },
            ],
          },
        ]);
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect(
    "advances writer on higher-epoch lease while preserving origin and ignores stale leases",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* runMigrations();

        yield* upsertWriterHandoffInTransaction(
          sql,
          makeHandoff({
            handoffId: "h1-done",
            role: "source",
            state: "completed",
            sourceEnvironmentId: envA,
            targetEnvironmentId: envB,
            writerGeneration: 2,
            updatedAt: 100,
          }),
        );
        yield* sql`
          INSERT INTO mesh_thread_ownership_leases (thread_id, owner_environment_id, owner_epoch, updated_at)
          VALUES (${threadId}, ${envC}, 1, 150)
        `;

        const [withStaleLease] = yield* listMeshThreadAliases(sql);
        expect(withStaleLease).toMatchObject({
          logicalThreadId: deriveLegacyLogicalThreadId(envA, threadId),
          originEnvironmentId: envA,
          writerRef: { environmentId: envB, threadId },
          writerGeneration: 2,
          conflicted: false,
        });

        yield* sql`
          UPDATE mesh_thread_ownership_leases
          SET owner_environment_id = ${envC}, owner_epoch = 3, updated_at = 200
          WHERE thread_id = ${threadId}
        `;

        const [withNewerLease] = yield* listMeshThreadAliases(sql);
        expect(withNewerLease).toMatchObject({
          logicalThreadId: deriveLegacyLogicalThreadId(envA, threadId),
          originEnvironmentId: envA,
          writerRef: { environmentId: envC, threadId },
          writerGeneration: 3,
          legacyRefs: [
            { environmentId: envA, threadId },
            { environmentId: envB, threadId },
            { environmentId: envC, threadId },
          ],
          conflicted: false,
        });
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );
});
