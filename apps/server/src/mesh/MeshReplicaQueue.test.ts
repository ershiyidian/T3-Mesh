import { EnvironmentId, ThreadId, RunId } from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { makeReplicaQueue } from "./MeshReplicaQueue.ts";

it.layer(SqlitePersistence.layerMemory)("MeshReplicaQueue", (it) => {
  it.effect("retries failed uploads on restart and never acknowledges a newer completion", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const self = EnvironmentId.make("sender");
      const a = ThreadId.make("a");
      const b = ThreadId.make("b");
      const first = RunId.make("first");
      const next = RunId.make("next");
      const queue = makeReplicaQueue(sql, self);
      yield* queue.enqueue(a, first);
      yield* queue.enqueue(b, first);
      yield* queue.drain(({ threadId }) =>
        threadId === a
          ? Effect.fail("offline")
          : queue.enqueue(b, next).pipe(Effect.orDie, Effect.as(true)),
      );
      yield* TestClock.adjust("1 minute");
      const restarted = makeReplicaQueue(sql, self);
      const seen: string[] = [];
      yield* restarted.drain(({ threadId, runId }) =>
        Effect.sync(() => {
          seen.push(threadId + runId);
          return true;
        }),
      );
      assert.deepEqual(seen.sort(), ["afirst", "bnext"]);
      yield* restarted.drain(() => Effect.die("already acknowledged"));
      yield* queue.enqueue(a, next);
      yield* sql`INSERT INTO mesh_thread_ownership_leases VALUES (${a},'other',1,0)`;
      yield* restarted.drain(() =>
        Effect.sync(() => {
          seen.push("unexpected");
          return true;
        }),
      );
      assert.deepEqual(seen.sort(), ["afirst", "bnext"]);
      yield* sql`DELETE FROM mesh_thread_ownership_leases WHERE thread_id=${a}`;
      yield* TestClock.adjust("1 minute");
      yield* restarted.drain(() => Effect.succeed(true));
      assert.strictEqual(
        (yield* sql`SELECT key FROM mesh_replication_state WHERE key GLOB 'replica-pending:*'`)
          .length,
        0,
      );
    }),
  );
});
