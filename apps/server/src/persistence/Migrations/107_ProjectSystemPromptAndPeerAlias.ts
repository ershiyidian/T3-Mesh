import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE projection_projects ADD COLUMN system_prompt TEXT NOT NULL DEFAULT ''`;
  yield* sql`ALTER TABLE peer_environment_links ADD COLUMN local_alias TEXT`;
  yield* sql`ALTER TABLE peer_environment_links ADD COLUMN name_revision INTEGER NOT NULL DEFAULT 0`;
});
