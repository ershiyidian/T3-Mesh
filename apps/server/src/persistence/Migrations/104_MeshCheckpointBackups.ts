import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE mesh_checkpoint_targets (
      thread_id TEXT PRIMARY KEY,
      environment_id TEXT NOT NULL,
      sent_run_id TEXT
    ) WITHOUT ROWID
  `;
  yield* sql`
    CREATE TABLE mesh_checkpoint_backups (
      id TEXT PRIMARY KEY,
      peer_session_id TEXT NOT NULL,
      source_environment_id TEXT NOT NULL,
      source_thread_id TEXT NOT NULL,
      run_id TEXT NOT NULL,
      run_ordinal INTEGER NOT NULL,
      title TEXT NOT NULL,
      received_at INTEGER NOT NULL,
      UNIQUE (peer_session_id, source_environment_id, source_thread_id)
    ) WITHOUT ROWID
  `;
});
