import { type EnvironmentId, RunId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Clock from "effect/Clock";
import type * as SqlClient from "effect/sql/SqlClient";
import { localWriterEligible } from "./MeshWriterEligibility.ts";
import { getFencedOutThreadOwner } from "./MeshThreadOwnershipFence.ts";

const prefix = "replica-pending:";

export function makeReplicaQueue(sql: SqlClient.SqlClient, self: EnvironmentId) {
  const enqueue = Effect.fn("MeshReplicaQueue.enqueue")(function* (
    threadId: ThreadId,
    runId: RunId,
  ) {
    yield* sql`INSERT INTO mesh_replication_state(key,value_text,updated_at)
    VALUES(${prefix + threadId},${runId},0)
    ON CONFLICT(key) DO UPDATE SET value_text=excluded.value_text,updated_at=0`;
  });
  const drain = Effect.fn("MeshReplicaQueue.drain")(function* <E>(
    send: (input: { threadId: ThreadId; runId: RunId }) => Effect.Effect<boolean, E>,
  ) {
    const now = yield* Clock.currentTimeMillis;
    const pending = yield* sql<{
      key: string;
      value_text: string;
    }>`SELECT key,value_text FROM mesh_replication_state
    WHERE key GLOB 'replica-pending:*' AND updated_at<=${now} ORDER BY updated_at,key`;
    yield* Effect.forEach(
      pending,
      ({ key, value_text }) =>
        Effect.gen(function* () {
          const threadId = ThreadId.make(key.slice(prefix.length));
          const runId = RunId.make(value_text);
          const [current] =
            yield* sql`SELECT 1 FROM mesh_replication_state WHERE key=${key} AND value_text=${runId}
      AND ${localWriterEligible(sql, threadId, self)}`;
          const done =
            current && !getFencedOutThreadOwner(threadId, self)
              ? yield* send({ threadId, runId }).pipe(
                  Effect.catchCause(() =>
                    Effect.logWarning("Replica upload deferred", { threadId }).pipe(
                      Effect.as(false),
                    ),
                  ),
                )
              : false;
          if (done) {
            yield* sql`DELETE FROM mesh_replication_state WHERE key=${key} AND value_text=${runId}`;
          } else {
            const retryAt = (yield* Clock.currentTimeMillis) + 60000;
            yield* sql`UPDATE mesh_replication_state SET updated_at=${retryAt} WHERE key=${key} AND value_text=${runId}`;
          }
        }),
      { concurrency: 3, discard: true },
    );
  });
  return { enqueue, drain };
}
