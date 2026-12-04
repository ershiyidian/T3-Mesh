import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE mesh_replication_state (
    key TEXT PRIMARY KEY,
    value_text TEXT NOT NULL,
    updated_at INTEGER NOT NULL
  )`;
  yield* sql`CREATE TABLE mesh_remote_cursors (
    origin_environment_id TEXT PRIMARY KEY,
    last_sequence INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`;
  yield* sql`CREATE TABLE mesh_remote_events (
    origin_environment_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    thread_id TEXT,
    aggregate_kind TEXT NOT NULL,
    event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    PRIMARY KEY (origin_environment_id, sequence)
  )`;
  yield* sql`CREATE INDEX mesh_remote_events_thread_sequence_idx
    ON mesh_remote_events(origin_environment_id, thread_id, sequence)`;
  yield* sql`CREATE INDEX mesh_remote_events_event_id_idx
    ON mesh_remote_events(origin_environment_id, event_id)`;
  yield* sql`CREATE TABLE mesh_remote_project_shells (
    origin_environment_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    shell_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (origin_environment_id, project_id)
  )`;
  yield* sql`CREATE TABLE mesh_remote_thread_shells (
    origin_environment_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    location TEXT NOT NULL,
    shell_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (origin_environment_id, thread_id)
  )`;
  yield* sql`CREATE TABLE mesh_remote_thread_projections (
    origin_environment_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    snapshot_sequence INTEGER NOT NULL,
    projection_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (origin_environment_id, thread_id)
  )`;
  yield* sql`CREATE TABLE mesh_thread_ownership_leases (
    thread_id TEXT PRIMARY KEY,
    owner_environment_id TEXT NOT NULL,
    owner_epoch INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`;
  yield* sql`CREATE TABLE mesh_scheduled_task_leases (
    task_id TEXT PRIMARY KEY,
    holder_environment_id TEXT NOT NULL,
    lease_epoch INTEGER NOT NULL,
    lease_expires_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  )`;
});
