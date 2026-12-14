import {
  CommandId,
  EnvironmentId,
  NonNegativeInt,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
import {
  PROCESS_BOUND_EFFECT_TYPES,
  REPLAY_SAFE_EFFECT_TYPES_AFTER_PROCESS_LOSS,
} from "../orchestration-v2/EffectOutbox.ts";
import { ReplicaBoundary, ReplicaT3HistoryRecord } from "./MeshSessionReplicaProtocol.ts";
import { isCommandAllowedWhenThreadFenced } from "./MeshThreadOwnershipFence.ts";

export const WriterHandoffRole = Schema.Literals(["source", "target"]);
export type WriterHandoffRole = typeof WriterHandoffRole.Type;

export const WriterHandoffState = Schema.Literals([
  "active",
  "preparing",
  "draining",
  "tail_replicating",
  "target_staging",
  "yielded",
  "completed",
  "staged_inactive",
  "activated",
  "aborted",
]);
export type WriterHandoffState = typeof WriterHandoffState.Type;

export const WriterWriteKind = Schema.Literals([
  "command",
  "event",
  "outbox_claim",
  "internal_callback",
]);
export type WriterWriteKind = typeof WriterWriteKind.Type;

export const WriterYieldRecord = Schema.Struct({
  handoffId: TrimmedNonEmptyString,
  threadId: ThreadId,
  sourceEnvironmentId: EnvironmentId,
  targetEnvironmentId: EnvironmentId,
  writerGeneration: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  boundary: ReplicaBoundary,
  sourceFinalSequence: NonNegativeInt,
  yieldedAt: NonNegativeInt,
});
export type WriterYieldRecord = typeof WriterYieldRecord.Type;

export const WriterHandoffRecord = Schema.Struct({
  threadId: ThreadId,
  handoffId: TrimmedNonEmptyString,
  role: WriterHandoffRole,
  state: WriterHandoffState,
  sourceEnvironmentId: EnvironmentId,
  targetEnvironmentId: EnvironmentId,
  writerGeneration: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  sourceFinalSequence: Schema.NullOr(NonNegativeInt),
  targetSnapshotSequence: Schema.NullOr(NonNegativeInt),
  boundary: Schema.NullOr(ReplicaBoundary),
  yieldProof: Schema.NullOr(WriterYieldRecord),
  nativeRolloutPath: Schema.NullOr(Schema.String),
  t3History: Schema.NullOr(ReplicaT3HistoryRecord),
  lastError: Schema.NullOr(Schema.String),
  createdAt: Schema.Int,
  updatedAt: Schema.Int,
  yieldedAt: Schema.NullOr(Schema.Int),
  activatedAt: Schema.NullOr(Schema.Int),
});
export type WriterHandoffRecord = typeof WriterHandoffRecord.Type;

export const ImportedCommandReceiptRecord = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
  commandType: Schema.String,
  status: Schema.Literals(["accepted", "rejected"]),
  error: Schema.NullOr(Schema.String),
  sourceEnvironmentId: EnvironmentId,
  sourceResultSequence: NonNegativeInt,
  targetResultSequence: NonNegativeInt,
  writerGeneration: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  recordedAt: Schema.String,
});
export type ImportedCommandReceiptRecord = typeof ImportedCommandReceiptRecord.Type;

export class MeshWriterNotLocalError extends Schema.TaggedError<MeshWriterNotLocalError>()(
  "MeshWriterNotLocalError",
  {
    threadId: ThreadId,
    localEnvironmentId: EnvironmentId,
    writeKind: WriterWriteKind,
    reason: Schema.Literals([
      "draining",
      "tail_replicating",
      "target_staging",
      "yielded",
      "completed",
      "staged_inactive",
      "not_local_owner",
    ]),
    handoffId: Schema.NullOr(Schema.String),
    ownerEnvironmentId: EnvironmentId,
    writerGeneration: Schema.Int,
    targetSnapshotSequence: Schema.NullOr(NonNegativeInt),
  },
) {
  override get message(): string {
    return `Thread ${this.threadId} is not locally writable on ${this.localEnvironmentId} (${this.reason}, owner=${this.ownerEnvironmentId}, generation=${this.writerGeneration}).`;
  }
}

export type WriterTransactionGuardDecision =
  | {
      readonly allowed: true;
      readonly writerGeneration: number;
      readonly state: WriterHandoffState | "untracked";
    }
  | {
      readonly allowed: false;
      readonly reason: MeshWriterNotLocalError["reason"];
      readonly handoffId: string | null;
      readonly ownerEnvironmentId: EnvironmentId;
      readonly writerGeneration: number;
      readonly targetSnapshotSequence: number | null;
    };

export interface ThreadDrainSnapshot {
  readonly drained: boolean;
  readonly activeRunIds: ReadonlyArray<string>;
  readonly processBoundEffectIds: ReadonlyArray<string>;
  readonly replaySafeEffectIds: ReadonlyArray<string>;
  readonly unknownEffectIds: ReadonlyArray<string>;
  readonly latestEventSequence: number;
}

export interface SubscriptionCursorResetDecision {
  readonly resetRequired: boolean;
  readonly writerGeneration: number;
  readonly snapshotSequence: number;
  readonly streamAfterSequence: number;
}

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

export const OUTBOX_CLAIM_LOCAL_WRITER_SQL_PREDICATE = `NOT EXISTS (
  SELECT 1
  FROM mesh_writer_handoffs AS handoff
  WHERE handoff.thread_id = candidate.thread_id
    AND handoff.state IN ('tail_replicating', 'target_staging', 'yielded', 'completed', 'staged_inactive')
)`;

const PROCESS_BOUND_SET = new Set<string>(PROCESS_BOUND_EFFECT_TYPES);
const REPLAY_SAFE_SET = new Set<string>(REPLAY_SAFE_EFFECT_TYPES_AFTER_PROCESS_LOSS);
const ACTIVE_RUN_STATUSES = ["queued", "preparing", "starting", "running", "waiting"] as const;

const decodeBoundary = Schema.decodeUnknownSync(Schema.fromJsonString(ReplicaBoundary));
const encodeBoundary = Schema.encodeSync(Schema.fromJsonString(ReplicaBoundary));
const decodeYieldRecord = Schema.decodeUnknownSync(Schema.fromJsonString(WriterYieldRecord));
const encodeYieldRecord = Schema.encodeSync(Schema.fromJsonString(WriterYieldRecord));
const decodeT3History = Schema.decodeUnknownSync(Schema.fromJsonString(ReplicaT3HistoryRecord));
const encodeT3History = Schema.encodeSync(Schema.fromJsonString(ReplicaT3HistoryRecord));

interface HandoffRow {
  readonly thread_id: string;
  readonly handoff_id: string;
  readonly role: WriterHandoffRole;
  readonly state: WriterHandoffState;
  readonly source_environment_id: string;
  readonly target_environment_id: string;
  readonly writer_generation: number;
  readonly source_final_sequence: number | null;
  readonly target_snapshot_sequence: number | null;
  readonly boundary_json: string | null;
  readonly yield_proof_json: string | null;
  readonly native_rollout_path: string | null;
  readonly t3_history_json: string | null;
  readonly last_error: string | null;
  readonly created_at: number;
  readonly updated_at: number;
  readonly yielded_at: number | null;
  readonly activated_at: number | null;
}

function rowToRecord(row: HandoffRow): WriterHandoffRecord {
  return {
    threadId: ThreadId.make(row.thread_id),
    handoffId: row.handoff_id,
    role: row.role,
    state: row.state,
    sourceEnvironmentId: EnvironmentId.make(row.source_environment_id),
    targetEnvironmentId: EnvironmentId.make(row.target_environment_id),
    writerGeneration: row.writer_generation,
    sourceFinalSequence: row.source_final_sequence,
    targetSnapshotSequence: row.target_snapshot_sequence,
    boundary: row.boundary_json === null ? null : decodeBoundary(row.boundary_json),
    yieldProof: row.yield_proof_json === null ? null : decodeYieldRecord(row.yield_proof_json),
    nativeRolloutPath: row.native_rollout_path,
    t3History: row.t3_history_json === null ? null : decodeT3History(row.t3_history_json),
    lastError: row.last_error,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    yieldedAt: row.yielded_at,
    activatedAt: row.activated_at,
  };
}

export const ensureMeshWriterHandoffSchema = Effect.fn("MeshWriterHandoffStore.ensureSchema")(
  function* (sql: SqlClient.SqlClient) {
    for (const statement of MESH_WRITER_HANDOFF_SCHEMA_STATEMENTS) {
      yield* sql.unsafe(statement);
    }
  },
);

export const readWriterHandoffInTransaction = Effect.fn("MeshWriterHandoffStore.read")(function* (
  sql: SqlClient.SqlClient,
  threadId: ThreadId,
) {
  const rows = yield* sql<HandoffRow>`
    SELECT *
    FROM mesh_writer_handoffs
    WHERE thread_id = ${threadId}
    LIMIT 1
  `;
  const row = rows[0];
  return row === undefined ? null : rowToRecord(row);
});

export const listWriterHandoffs = Effect.fn("MeshWriterHandoffStore.list")(function* (
  sql: SqlClient.SqlClient,
) {
  const rows = yield* sql<HandoffRow>`
    SELECT *
    FROM mesh_writer_handoffs
    ORDER BY updated_at ASC
  `;
  return rows.map(rowToRecord);
});

export const upsertWriterHandoffInTransaction = Effect.fn("MeshWriterHandoffStore.upsert")(
  function* (sql: SqlClient.SqlClient, record: WriterHandoffRecord) {
    const boundaryJson = record.boundary === null ? null : encodeBoundary(record.boundary);
    const yieldProofJson = record.yieldProof === null ? null : encodeYieldRecord(record.yieldProof);
    const t3HistoryJson = record.t3History === null ? null : encodeT3History(record.t3History);
    yield* sql`
      INSERT INTO mesh_writer_handoffs (
        thread_id,
        handoff_id,
        role,
        state,
        source_environment_id,
        target_environment_id,
        writer_generation,
        source_final_sequence,
        target_snapshot_sequence,
        boundary_json,
        yield_proof_json,
        native_rollout_path,
        t3_history_json,
        last_error,
        created_at,
        updated_at,
        yielded_at,
        activated_at
      )
      VALUES (
        ${record.threadId},
        ${record.handoffId},
        ${record.role},
        ${record.state},
        ${record.sourceEnvironmentId},
        ${record.targetEnvironmentId},
        ${record.writerGeneration},
        ${record.sourceFinalSequence},
        ${record.targetSnapshotSequence},
        ${boundaryJson},
        ${yieldProofJson},
        ${record.nativeRolloutPath},
        ${t3HistoryJson},
        ${record.lastError},
        ${record.createdAt},
        ${record.updatedAt},
        ${record.yieldedAt},
        ${record.activatedAt}
      )
      ON CONFLICT(thread_id) DO UPDATE SET
        handoff_id = excluded.handoff_id,
        role = excluded.role,
        state = excluded.state,
        source_environment_id = excluded.source_environment_id,
        target_environment_id = excluded.target_environment_id,
        writer_generation = excluded.writer_generation,
        source_final_sequence = excluded.source_final_sequence,
        target_snapshot_sequence = excluded.target_snapshot_sequence,
        boundary_json = excluded.boundary_json,
        yield_proof_json = excluded.yield_proof_json,
        native_rollout_path = excluded.native_rollout_path,
        t3_history_json = excluded.t3_history_json,
        last_error = excluded.last_error,
        updated_at = excluded.updated_at,
        yielded_at = excluded.yielded_at,
        activated_at = excluded.activated_at
    `;
  },
);

export const checkLocalThreadWritableInTransaction = Effect.fn(
  "MeshWriterHandoffStore.checkLocalThreadWritableInTransaction",
)(function* (
  sql: SqlClient.SqlClient,
  input: {
    readonly threadId: ThreadId;
    readonly localEnvironmentId: EnvironmentId;
    readonly writeKind: WriterWriteKind;
    readonly commandType?: string;
  },
): Effect.fn.Return<WriterTransactionGuardDecision, SqlError.SqlError> {
  const handoff = yield* readWriterHandoffInTransaction(sql, input.threadId);
  if (handoff !== null) {
    if (handoff.state === "yielded" || handoff.state === "completed") {
      return {
        allowed: false,
        reason: handoff.state,
        handoffId: handoff.handoffId,
        ownerEnvironmentId: handoff.targetEnvironmentId,
        writerGeneration: handoff.writerGeneration,
        targetSnapshotSequence: handoff.targetSnapshotSequence,
      };
    }
    if (handoff.state === "staged_inactive") {
      return {
        allowed: false,
        reason: "staged_inactive",
        handoffId: handoff.handoffId,
        ownerEnvironmentId: handoff.sourceEnvironmentId,
        writerGeneration: handoff.writerGeneration,
        targetSnapshotSequence: handoff.targetSnapshotSequence,
      };
    }
    if (handoff.state === "tail_replicating" || handoff.state === "target_staging") {
      return {
        allowed: false,
        reason: handoff.state,
        handoffId: handoff.handoffId,
        ownerEnvironmentId: handoff.sourceEnvironmentId,
        writerGeneration: handoff.writerGeneration,
        targetSnapshotSequence: handoff.targetSnapshotSequence,
      };
    }
    if (handoff.state === "draining") {
      if (
        input.writeKind === "command" &&
        (input.commandType === undefined || !isCommandAllowedWhenThreadFenced(input.commandType))
      ) {
        return {
          allowed: false,
          reason: "draining",
          handoffId: handoff.handoffId,
          ownerEnvironmentId: handoff.sourceEnvironmentId,
          writerGeneration: handoff.writerGeneration,
          targetSnapshotSequence: handoff.targetSnapshotSequence,
        };
      }
      return {
        allowed: true,
        writerGeneration: handoff.writerGeneration,
        state: handoff.state,
      };
    }
    if (handoff.state === "activated") {
      if (handoff.targetEnvironmentId !== input.localEnvironmentId) {
        return {
          allowed: false,
          reason: "not_local_owner",
          handoffId: handoff.handoffId,
          ownerEnvironmentId: handoff.targetEnvironmentId,
          writerGeneration: handoff.writerGeneration,
          targetSnapshotSequence: handoff.targetSnapshotSequence,
        };
      }
      return {
        allowed: true,
        writerGeneration: handoff.writerGeneration,
        state: handoff.state,
      };
    }
    if (handoff.sourceEnvironmentId !== input.localEnvironmentId) {
      return {
        allowed: false,
        reason: "not_local_owner",
        handoffId: handoff.handoffId,
        ownerEnvironmentId: handoff.sourceEnvironmentId,
        writerGeneration: handoff.writerGeneration,
        targetSnapshotSequence: handoff.targetSnapshotSequence,
      };
    }
    return {
      allowed: true,
      writerGeneration: handoff.writerGeneration,
      state: handoff.state,
    };
  }

  const leaseRows = yield* sql<{
    readonly owner_environment_id: string;
    readonly owner_epoch: number;
  }>`
    SELECT owner_environment_id, owner_epoch
    FROM mesh_thread_ownership_leases
    WHERE thread_id = ${input.threadId}
    LIMIT 1
  `.pipe(Effect.orElseSucceed(() => []));
  const lease = leaseRows[0];
  if (lease !== undefined && lease.owner_environment_id !== input.localEnvironmentId) {
    return {
      allowed: false,
      reason: "not_local_owner",
      handoffId: null,
      ownerEnvironmentId: EnvironmentId.make(lease.owner_environment_id),
      writerGeneration: lease.owner_epoch,
      targetSnapshotSequence: null,
    };
  }

  return {
    allowed: true,
    writerGeneration: lease?.owner_epoch ?? 0,
    state: "untracked",
  };
});

export const assertLocalThreadWritableInTransaction = Effect.fn(
  "MeshWriterHandoffStore.assertLocalThreadWritableInTransaction",
)(function* (
  sql: SqlClient.SqlClient,
  input: {
    readonly threadId: ThreadId;
    readonly localEnvironmentId: EnvironmentId;
    readonly writeKind: WriterWriteKind;
    readonly commandType?: string;
  },
) {
  const decision = yield* checkLocalThreadWritableInTransaction(sql, input);
  if (!decision.allowed) {
    return yield* new MeshWriterNotLocalError({
      threadId: input.threadId,
      localEnvironmentId: input.localEnvironmentId,
      writeKind: input.writeKind,
      reason: decision.reason,
      handoffId: decision.handoffId,
      ownerEnvironmentId: decision.ownerEnvironmentId,
      writerGeneration: decision.writerGeneration,
      targetSnapshotSequence: decision.targetSnapshotSequence,
    });
  }
  return decision;
});

export const assertOutboxClaimWritableInTransaction = Effect.fn(
  "MeshWriterHandoffStore.assertOutboxClaimWritableInTransaction",
)(function* (
  sql: SqlClient.SqlClient,
  input: {
    readonly threadId: ThreadId;
    readonly localEnvironmentId: EnvironmentId;
  },
) {
  return yield* assertLocalThreadWritableInTransaction(sql, {
    threadId: input.threadId,
    localEnvironmentId: input.localEnvironmentId,
    writeKind: "outbox_claim",
  });
});

export const inspectThreadDrainStateInTransaction = Effect.fn(
  "MeshWriterHandoffStore.inspectThreadDrainStateInTransaction",
)(function* (
  sql: SqlClient.SqlClient,
  threadId: ThreadId,
): Effect.fn.Return<ThreadDrainSnapshot, SqlError.SqlError> {
  const activeRuns = yield* sql<{ readonly run_id: string }>`
    SELECT run_id
    FROM orchestration_v2_projection_runs
    WHERE thread_id = ${threadId}
      AND status IN ${sql.in(ACTIVE_RUN_STATUSES)}
    ORDER BY ordinal ASC
  `;
  const pendingEffects = yield* sql<{
    readonly effect_id: string;
    readonly effect_type: string;
  }>`
    SELECT effect_id, effect_type
    FROM orchestration_v2_effect_outbox
    WHERE thread_id = ${threadId}
      AND status IN ('pending', 'running')
    ORDER BY rowid ASC
  `;
  const seqRows = yield* sql<{ readonly max_seq: number | null }>`
    SELECT MAX(sequence) AS max_seq
    FROM orchestration_v2_events
    WHERE thread_id = ${threadId}
  `;

  const processBoundEffectIds: Array<string> = [];
  const replaySafeEffectIds: Array<string> = [];
  const unknownEffectIds: Array<string> = [];
  for (const row of pendingEffects) {
    if (PROCESS_BOUND_SET.has(row.effect_type)) {
      processBoundEffectIds.push(row.effect_id);
    } else if (REPLAY_SAFE_SET.has(row.effect_type)) {
      replaySafeEffectIds.push(row.effect_id);
    } else {
      unknownEffectIds.push(row.effect_id);
    }
  }

  return {
    drained:
      activeRuns.length === 0 &&
      processBoundEffectIds.length === 0 &&
      replaySafeEffectIds.length === 0 &&
      unknownEffectIds.length === 0,
    activeRunIds: activeRuns.map((row) => row.run_id),
    processBoundEffectIds,
    replaySafeEffectIds,
    unknownEffectIds,
    latestEventSequence: seqRows[0]?.max_seq ?? 0,
  };
});

export const recordImportedCommandReceiptInTransaction = Effect.fn(
  "MeshWriterHandoffStore.recordImportedCommandReceiptInTransaction",
)(function* (sql: SqlClient.SqlClient, receipt: ImportedCommandReceiptRecord) {
  yield* sql`
    INSERT INTO orchestration_command_receipts (
      command_id,
      aggregate_kind,
      aggregate_id,
      command_type,
      accepted_at,
      result_sequence,
      status,
      error
    )
    VALUES (
      ${receipt.commandId},
      'thread',
      ${receipt.threadId},
      ${receipt.commandType},
      ${receipt.recordedAt},
      ${receipt.targetResultSequence},
      ${receipt.status},
      ${receipt.error}
    )
    ON CONFLICT(command_id) DO NOTHING
  `;
  yield* sql`
    INSERT INTO mesh_writer_handoff_receipts (
      command_id,
      thread_id,
      command_type,
      status,
      error,
      source_environment_id,
      source_result_sequence,
      target_result_sequence,
      writer_generation,
      recorded_at
    )
    VALUES (
      ${receipt.commandId},
      ${receipt.threadId},
      ${receipt.commandType},
      ${receipt.status},
      ${receipt.error},
      ${receipt.sourceEnvironmentId},
      ${receipt.sourceResultSequence},
      ${receipt.targetResultSequence},
      ${receipt.writerGeneration},
      ${receipt.recordedAt}
    )
    ON CONFLICT(command_id) DO NOTHING
  `;
});

export const lookupCommandReceiptInTransaction = Effect.fn(
  "MeshWriterHandoffStore.lookupCommandReceiptInTransaction",
)(function* (
  sql: SqlClient.SqlClient,
  input: {
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
  },
) {
  const handoffRows = yield* sql<{
    readonly command_id: string;
    readonly thread_id: string;
    readonly command_type: string;
    readonly status: "accepted" | "rejected";
    readonly error: string | null;
    readonly source_environment_id: string;
    readonly source_result_sequence: number;
    readonly target_result_sequence: number;
    readonly writer_generation: number;
    readonly recorded_at: string;
  }>`
    SELECT *
    FROM mesh_writer_handoff_receipts
    WHERE command_id = ${input.commandId}
      AND thread_id = ${input.threadId}
    LIMIT 1
  `;
  const imported = handoffRows[0];
  if (imported !== undefined) {
    return {
      commandId: CommandId.make(imported.command_id),
      threadId: ThreadId.make(imported.thread_id),
      commandType: imported.command_type,
      status: imported.status,
      error: imported.error,
      resultSequence: imported.target_result_sequence,
      sourceResultSequence: imported.source_result_sequence,
      writerGeneration: imported.writer_generation,
      imported: true as const,
      recordedAt: imported.recorded_at,
    };
  }
  const localRows = yield* sql<{
    readonly command_id: string;
    readonly aggregate_id: string;
    readonly command_type: string;
    readonly status: "accepted" | "rejected";
    readonly error: string | null;
    readonly result_sequence: number;
    readonly accepted_at: string;
  }>`
    SELECT command_id, aggregate_id, command_type, status, error, result_sequence, accepted_at
    FROM orchestration_command_receipts
    WHERE command_id = ${input.commandId}
      AND aggregate_kind = 'thread'
      AND aggregate_id = ${input.threadId}
    LIMIT 1
  `;
  const local = localRows[0];
  if (local === undefined) return null;
  const handoff = yield* readWriterHandoffInTransaction(sql, input.threadId);
  return {
    commandId: CommandId.make(local.command_id),
    threadId: ThreadId.make(local.aggregate_id),
    commandType: local.command_type,
    status: local.status,
    error: local.error,
    resultSequence: local.result_sequence,
    sourceResultSequence: local.result_sequence,
    writerGeneration: handoff?.writerGeneration ?? 0,
    imported: false as const,
    recordedAt: local.accepted_at,
  };
});

export const getSubscriptionCursorResetInTransaction = Effect.fn(
  "MeshWriterHandoffStore.getSubscriptionCursorResetInTransaction",
)(function* (
  sql: SqlClient.SqlClient,
  input: {
    readonly threadId: ThreadId;
    readonly clientWriterGeneration: number;
    readonly clientAfterSequence: number;
  },
): Effect.fn.Return<SubscriptionCursorResetDecision, SqlError.SqlError> {
  const handoff = yield* readWriterHandoffInTransaction(sql, input.threadId);
  const currentGeneration = handoff?.writerGeneration ?? 0;
  const seqRows = yield* sql<{ readonly max_seq: number | null }>`
    SELECT MAX(sequence) AS max_seq
    FROM orchestration_v2_events
    WHERE thread_id = ${input.threadId}
  `;
  const latestLocalSeq = seqRows[0]?.max_seq ?? 0;
  const snapshotSequence = handoff?.targetSnapshotSequence ?? latestLocalSeq;
  if (currentGeneration > input.clientWriterGeneration) {
    return {
      resetRequired: true,
      writerGeneration: currentGeneration,
      snapshotSequence,
      streamAfterSequence: snapshotSequence,
    };
  }
  return {
    resetRequired: false,
    writerGeneration: currentGeneration,
    snapshotSequence: latestLocalSeq,
    streamAfterSequence: input.clientAfterSequence,
  };
});
