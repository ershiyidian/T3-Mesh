import type * as SqlClient from "effect/sql/SqlClient";

export const localWriterEligible = (
  sql: SqlClient.SqlClient,
  threadId: string | ReturnType<SqlClient.SqlClient["literal"]>,
  localId: string | null,
) => sql`
  NOT EXISTS (
    SELECT 1 FROM mesh_writer_handoffs AS handoff
    WHERE handoff.thread_id = ${threadId}
      AND (handoff.state IN ('tail_replicating', 'target_staging', 'yielded', 'completed', 'staged_inactive')
        OR (handoff.role = 'target' AND handoff.state = 'aborted')
        OR CASE WHEN handoff.state = 'activated' THEN handoff.target_environment_id
                ELSE handoff.source_environment_id END IS NOT ${localId})
  )
  AND NOT EXISTS (
    SELECT 1 FROM mesh_thread_ownership_leases AS lease
    WHERE lease.thread_id = ${threadId} AND lease.owner_environment_id IS NOT ${localId}
  )
`;
