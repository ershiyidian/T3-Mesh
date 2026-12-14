import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export const MESH_WRITER_HANDOFF_SCHEMA_STATEMENTS = [
  `CREATE TABLE IF NOT EXISTS mesh_writer_handoffs (
    thread_id TEXT PRIMARY KEY,
    handoff_id TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('source', 'target')),
    state TEXT NOT NULL CHECK (state IN (
      'active',
      'preparing',
      'draining',
      'tail_replicating',
      'target_staging',
      'yielded',
      'completed',
      'staged_inactive',
      'activated',
      'aborted'
    )),
    source_environment_id TEXT NOT NULL,
    target_environment_id TEXT NOT NULL,
    writer_generation INTEGER NOT NULL,
    source_final_sequence INTEGER,
    target_snapshot_sequence INTEGER,
    boundary_json TEXT,
    yield_proof_json TEXT,
    native_rollout_path TEXT,
    t3_history_json TEXT,
    staged_project_id TEXT,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    yielded_at INTEGER,
    activated_at INTEGER
  )`,
  `CREATE INDEX IF NOT EXISTS mesh_writer_handoffs_state_idx
    ON mesh_writer_handoffs(role, state, updated_at)`,
  `CREATE TABLE IF NOT EXISTS mesh_writer_handoff_receipts (
    command_id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    command_type TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
    error TEXT,
    source_environment_id TEXT NOT NULL,
    source_result_sequence INTEGER NOT NULL,
    target_result_sequence INTEGER NOT NULL,
    writer_generation INTEGER NOT NULL,
    recorded_at TEXT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS mesh_writer_handoff_receipts_thread_idx
    ON mesh_writer_handoff_receipts(thread_id, writer_generation)`,
] as const;

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  for (const statement of MESH_WRITER_HANDOFF_SCHEMA_STATEMENTS) yield* sql.unsafe(statement);
  yield* sql`CREATE TRIGGER mesh_guard_thread_event
    BEFORE INSERT ON orchestration_events
    WHEN NEW.aggregate_kind = 'thread' AND EXISTS (
      SELECT 1 FROM mesh_writer_handoffs
      WHERE thread_id = NEW.stream_id
        AND (state IN ('tail_replicating', 'target_staging', 'yielded', 'completed', 'staged_inactive') OR (role = 'target' AND state = 'aborted'))
    )
    BEGIN
      SELECT RAISE(ABORT, 'Thread writer handoff blocks event append');
    END`;
  yield* sql`CREATE TRIGGER mesh_guard_thread_command
    BEFORE INSERT ON orchestration_command_receipts
    WHEN NEW.aggregate_kind = 'thread' AND EXISTS (
      SELECT 1 FROM mesh_writer_handoffs
      WHERE thread_id = NEW.aggregate_id AND (
        state IN ('tail_replicating', 'target_staging', 'yielded', 'completed', 'staged_inactive')
        OR (role = 'target' AND state = 'aborted')
        OR (state = 'draining' AND NEW.command_type NOT IN (
          'thread.stop', 'provider-session.detach', 'thread.interrupt.unresponsive', 'thread.background-work.settle'
        ))
      )
    )
    BEGIN
      SELECT RAISE(ABORT, 'Thread writer handoff blocks command');
    END`;
  yield* sql`CREATE TRIGGER mesh_activate_thread_receipts
    AFTER UPDATE OF state ON mesh_writer_handoffs
    WHEN NEW.role = 'target' AND NEW.state = 'activated' AND OLD.state != 'activated'
    BEGIN
      INSERT INTO orchestration_command_receipts (
        command_id, aggregate_kind, aggregate_id, command_type, accepted_at, result_sequence, status, error
      )
      SELECT command_id, 'thread', thread_id, command_type, recorded_at, target_result_sequence, status, error
      FROM mesh_writer_handoff_receipts
      WHERE thread_id = NEW.thread_id AND writer_generation = NEW.writer_generation
      ON CONFLICT(command_id) DO UPDATE SET result_sequence = excluded.result_sequence
      WHERE orchestration_command_receipts.aggregate_kind = 'thread'
        AND orchestration_command_receipts.aggregate_id = excluded.aggregate_id
        AND orchestration_command_receipts.command_type = excluded.command_type
        AND orchestration_command_receipts.status = excluded.status
        AND orchestration_command_receipts.error IS excluded.error;
      SELECT RAISE(ABORT, 'Conflicting command receipts during writer activation')
      WHERE changes() != (
        SELECT COUNT(*) FROM mesh_writer_handoff_receipts
        WHERE thread_id = NEW.thread_id AND writer_generation = NEW.writer_generation
      );
    END`;
});
