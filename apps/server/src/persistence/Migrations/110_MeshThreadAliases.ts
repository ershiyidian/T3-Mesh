import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export const MESH_THREAD_ALIAS_SCHEMA_STATEMENTS = [
  `CREATE TABLE IF NOT EXISTS mesh_thread_aliases (
    thread_id TEXT PRIMARY KEY,
    logical_thread_id TEXT NOT NULL,
    origin_environment_id TEXT NOT NULL,
    origin_thread_id TEXT NOT NULL,
    writer_environment_id TEXT,
    writer_thread_id TEXT,
    writer_generation INTEGER NOT NULL DEFAULT 0,
    handoff_state TEXT,
    legacy_refs_json TEXT NOT NULL,
    conflicted INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS mesh_thread_aliases_logical_idx
    ON mesh_thread_aliases(logical_thread_id)`,
] as const;

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  for (const statement of MESH_THREAD_ALIAS_SCHEMA_STATEMENTS) {
    yield* sql.unsafe(statement);
  }
});
