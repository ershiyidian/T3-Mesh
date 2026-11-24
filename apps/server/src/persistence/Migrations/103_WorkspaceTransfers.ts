import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE workspace_transfer_receipts (
      caller TEXT NOT NULL,
      request_id TEXT NOT NULL,
      operation TEXT NOT NULL,
      relative_path TEXT NOT NULL,
      byte_length INTEGER NOT NULL,
      complete INTEGER NOT NULL DEFAULT 0,
      PRIMARY KEY (caller, request_id)
    ) WITHOUT ROWID
  `;
});
