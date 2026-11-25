import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE workspace_relocations (
      thread_id TEXT PRIMARY KEY,
      project_id TEXT NOT NULL,
      command_id TEXT NOT NULL UNIQUE,
      source TEXT NOT NULL,
      destination TEXT NOT NULL,
      source_device TEXT NOT NULL,
      source_inode TEXT NOT NULL,
      created_at TEXT NOT NULL
    )
  `;
});
