import { EnvironmentId, ScopedThreadRef, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";

import { deriveLegacyLogicalThreadId } from "./MeshHomeQaArchive.ts";
import type { WriterHandoffRecord, WriterHandoffState } from "./MeshWriterHandoffStore.ts";

export interface MeshThreadAliasStateRecord {
  readonly threadId: ThreadId;
  readonly logicalThreadId: ThreadId;
  readonly originEnvironmentId: EnvironmentId;
  readonly originThreadId: ThreadId;
  readonly writerRef: ScopedThreadRef | null;
  readonly writerGeneration: number;
  readonly handoffState: WriterHandoffState | null;
  readonly legacyRefs: ReadonlyArray<ScopedThreadRef>;
  readonly conflicted: boolean;
  readonly updatedAt: number;
}

export type WriterHandoffAliasSource = Pick<
  WriterHandoffRecord,
  | "threadId"
  | "role"
  | "state"
  | "sourceEnvironmentId"
  | "targetEnvironmentId"
  | "writerGeneration"
  | "updatedAt"
>;

export interface OwnershipLeaseAliasSource {
  readonly threadId: ThreadId;
  readonly ownerEnvironmentId: EnvironmentId;
  readonly ownerEpoch: number;
  readonly updatedAt: number;
}

interface AliasRow {
  readonly thread_id: string;
  readonly logical_thread_id: string;
  readonly origin_environment_id: string;
  readonly origin_thread_id: string;
  readonly writer_environment_id: string | null;
  readonly writer_thread_id: string | null;
  readonly writer_generation: number;
  readonly handoff_state: WriterHandoffState | null;
  readonly legacy_refs_json: string;
  readonly conflicted: number;
  readonly updated_at: number;
}

interface HandoffSummaryRow {
  readonly thread_id: string;
  readonly role: "source" | "target";
  readonly state: WriterHandoffState;
  readonly source_environment_id: string;
  readonly target_environment_id: string;
  readonly writer_generation: number;
  readonly updated_at: number;
}

interface LeaseSummaryRow {
  readonly thread_id: string;
  readonly owner_environment_id: string;
  readonly owner_epoch: number;
  readonly updated_at: number;
}

const encodeLegacyRefs = Schema.encodeSync(Schema.fromJsonString(Schema.Array(ScopedThreadRef)));

function scopedRefKey(ref: ScopedThreadRef): string {
  return `${ref.environmentId}\u0000${ref.threadId}`;
}

function sameScopedRef(a: ScopedThreadRef, b: ScopedThreadRef): boolean {
  return a.environmentId === b.environmentId && a.threadId === b.threadId;
}

function normalizeScopedRefs(refs: ReadonlyArray<ScopedThreadRef>): ReadonlyArray<ScopedThreadRef> {
  const byKey = new Map<string, ScopedThreadRef>();
  for (const ref of refs) {
    byKey.set(scopedRefKey(ref), ref);
  }
  return [...byKey.values()].sort(
    (a, b) =>
      a.environmentId.localeCompare(b.environmentId) || a.threadId.localeCompare(b.threadId),
  );
}

function parseLegacyRefsJson(raw: string): ReadonlyArray<ScopedThreadRef> {
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed)) return [];
    const refs: Array<ScopedThreadRef> = [];
    for (const item of parsed) {
      if (typeof item !== "object" || item === null) continue;
      const record = item as Record<string, unknown>;
      if (
        typeof record.environmentId !== "string" ||
        record.environmentId.trim().length === 0 ||
        typeof record.threadId !== "string" ||
        record.threadId.trim().length === 0
      ) {
        continue;
      }
      refs.push({
        environmentId: EnvironmentId.make(record.environmentId),
        threadId: ThreadId.make(record.threadId),
      });
    }
    return normalizeScopedRefs(refs);
  } catch {
    return [];
  }
}

function rowToAliasRecord(row: AliasRow): MeshThreadAliasStateRecord {
  const originEnvironmentId = EnvironmentId.make(row.origin_environment_id);
  const originThreadId = ThreadId.make(row.origin_thread_id);
  const writerRef =
    row.writer_environment_id !== null && row.writer_thread_id !== null && row.conflicted === 0
      ? {
          environmentId: EnvironmentId.make(row.writer_environment_id),
          threadId: ThreadId.make(row.writer_thread_id),
        }
      : null;
  const parsedLegacyRefs = parseLegacyRefsJson(row.legacy_refs_json);
  const legacyRefs = normalizeScopedRefs([
    { environmentId: originEnvironmentId, threadId: originThreadId },
    ...parsedLegacyRefs,
    ...(writerRef !== null ? [writerRef] : []),
  ]);
  return {
    threadId: ThreadId.make(row.thread_id),
    logicalThreadId: ThreadId.make(row.logical_thread_id),
    originEnvironmentId,
    originThreadId,
    writerRef,
    writerGeneration: row.writer_generation,
    handoffState: row.handoff_state,
    legacyRefs,
    conflicted: row.conflicted !== 0,
    updatedAt: row.updated_at,
  };
}

export function isWriterHandoffTransferredState(state: WriterHandoffState | null): boolean {
  return state === "yielded" || state === "completed" || state === "activated";
}

export function resolveWriterEnvironmentFromHandoff(
  record: Pick<WriterHandoffRecord, "state" | "sourceEnvironmentId" | "targetEnvironmentId">,
): EnvironmentId {
  return isWriterHandoffTransferredState(record.state)
    ? record.targetEnvironmentId
    : record.sourceEnvironmentId;
}

export function applyWriterHandoffToThreadAlias(
  existing: MeshThreadAliasStateRecord | null,
  record: WriterHandoffAliasSource,
): MeshThreadAliasStateRecord {
  const sourceRef: ScopedThreadRef = {
    environmentId: record.sourceEnvironmentId,
    threadId: record.threadId,
  };
  const targetRef: ScopedThreadRef = {
    environmentId: record.targetEnvironmentId,
    threadId: record.threadId,
  };
  const transferred = isWriterHandoffTransferredState(record.state);
  const nextWriterRef = transferred ? targetRef : sourceRef;

  if (existing === null) {
    return {
      threadId: record.threadId,
      logicalThreadId: deriveLegacyLogicalThreadId(record.sourceEnvironmentId, record.threadId),
      originEnvironmentId: record.sourceEnvironmentId,
      originThreadId: record.threadId,
      writerRef: nextWriterRef,
      writerGeneration: record.writerGeneration,
      handoffState: record.state,
      legacyRefs: normalizeScopedRefs(transferred ? [sourceRef, targetRef] : [sourceRef]),
      conflicted: false,
      updatedAt: record.updatedAt,
    };
  }

  if (record.writerGeneration < existing.writerGeneration) {
    return existing;
  }

  const updatedAt = Math.max(existing.updatedAt, record.updatedAt);

  if (existing.conflicted) {
    return {
      ...existing,
      writerRef: null,
      conflicted: true,
      legacyRefs: normalizeScopedRefs(
        transferred
          ? [...existing.legacyRefs, sourceRef, targetRef]
          : [...existing.legacyRefs, sourceRef],
      ),
      updatedAt,
    };
  }

  if (record.writerGeneration === existing.writerGeneration) {
    const existingTransferred = isWriterHandoffTransferredState(existing.handoffState);
    if (existingTransferred) {
      if (transferred) {
        if (existing.writerRef !== null && !sameScopedRef(existing.writerRef, nextWriterRef)) {
          return {
            ...existing,
            writerRef: null,
            conflicted: true,
            legacyRefs: normalizeScopedRefs([...existing.legacyRefs, sourceRef, targetRef]),
            updatedAt,
          };
        }
        return {
          ...existing,
          writerRef: nextWriterRef,
          handoffState: record.state,
          legacyRefs: normalizeScopedRefs([...existing.legacyRefs, sourceRef, targetRef]),
          updatedAt,
        };
      }
      if (
        record.state !== "aborted" &&
        existing.writerRef !== null &&
        sameScopedRef(existing.writerRef, targetRef)
      ) {
        return existing;
      }
      return {
        ...existing,
        writerRef: null,
        conflicted: true,
        legacyRefs: normalizeScopedRefs([...existing.legacyRefs, sourceRef, targetRef]),
        updatedAt,
      };
    }

    if (
      !transferred &&
      existing.writerRef !== null &&
      !sameScopedRef(existing.writerRef, nextWriterRef)
    ) {
      return {
        ...existing,
        writerRef: null,
        conflicted: true,
        legacyRefs: normalizeScopedRefs([...existing.legacyRefs, sourceRef]),
        updatedAt,
      };
    }

    return {
      ...existing,
      writerRef: nextWriterRef,
      handoffState: record.state,
      legacyRefs: normalizeScopedRefs(
        transferred
          ? [...existing.legacyRefs, sourceRef, targetRef]
          : [...existing.legacyRefs, sourceRef],
      ),
      updatedAt,
    };
  }

  return {
    ...existing,
    writerRef: nextWriterRef,
    writerGeneration: record.writerGeneration,
    handoffState: record.state,
    legacyRefs: normalizeScopedRefs(
      transferred
        ? [...existing.legacyRefs, sourceRef, targetRef]
        : [...existing.legacyRefs, sourceRef],
    ),
    conflicted: false,
    updatedAt,
  };
}

export function applyOwnershipLeaseToThreadAlias(
  existing: MeshThreadAliasStateRecord,
  lease: OwnershipLeaseAliasSource,
): MeshThreadAliasStateRecord {
  const leaseRef: ScopedThreadRef = {
    environmentId: lease.ownerEnvironmentId,
    threadId: lease.threadId,
  };
  if (lease.ownerEpoch < existing.writerGeneration) {
    return existing;
  }
  const updatedAt = Math.max(existing.updatedAt, lease.updatedAt);
  if (existing.conflicted) {
    return {
      ...existing,
      writerRef: null,
      conflicted: true,
      legacyRefs: normalizeScopedRefs([...existing.legacyRefs, leaseRef]),
      updatedAt,
    };
  }
  if (lease.ownerEpoch === existing.writerGeneration) {
    if (existing.writerRef !== null && !sameScopedRef(existing.writerRef, leaseRef)) {
      return {
        ...existing,
        writerRef: null,
        conflicted: true,
        legacyRefs: normalizeScopedRefs([...existing.legacyRefs, leaseRef]),
        updatedAt,
      };
    }
    return existing;
  }
  return {
    ...existing,
    writerRef: leaseRef,
    writerGeneration: lease.ownerEpoch,
    legacyRefs: normalizeScopedRefs([...existing.legacyRefs, leaseRef]),
    updatedAt,
  };
}

export const readThreadAliasInTransaction = Effect.fn("MeshThreadAliasStore.read")(function* (
  sql: SqlClient.SqlClient,
  threadId: ThreadId,
): Effect.fn.Return<MeshThreadAliasStateRecord | null, SqlError.SqlError> {
  const rows = yield* sql<AliasRow>`
    SELECT
      thread_id,
      logical_thread_id,
      origin_environment_id,
      origin_thread_id,
      writer_environment_id,
      writer_thread_id,
      writer_generation,
      handoff_state,
      legacy_refs_json,
      conflicted,
      updated_at
    FROM mesh_thread_aliases
    WHERE thread_id = ${threadId}
    LIMIT 1
  `;
  const row = rows[0];
  return row === undefined ? null : rowToAliasRecord(row);
});

export const upsertThreadAliasInTransaction = Effect.fn("MeshThreadAliasStore.upsert")(function* (
  sql: SqlClient.SqlClient,
  record: MeshThreadAliasStateRecord,
) {
  const legacyRefsJson = encodeLegacyRefs(normalizeScopedRefs(record.legacyRefs));
  yield* sql`
    INSERT INTO mesh_thread_aliases (
      thread_id,
      logical_thread_id,
      origin_environment_id,
      origin_thread_id,
      writer_environment_id,
      writer_thread_id,
      writer_generation,
      handoff_state,
      legacy_refs_json,
      conflicted,
      updated_at
    )
    VALUES (
      ${record.threadId},
      ${record.logicalThreadId},
      ${record.originEnvironmentId},
      ${record.originThreadId},
      ${record.conflicted ? null : (record.writerRef?.environmentId ?? null)},
      ${record.conflicted ? null : (record.writerRef?.threadId ?? null)},
      ${record.writerGeneration},
      ${record.handoffState},
      ${legacyRefsJson},
      ${record.conflicted ? 1 : 0},
      ${record.updatedAt}
    )
    ON CONFLICT(thread_id) DO UPDATE SET
      logical_thread_id = excluded.logical_thread_id,
      origin_environment_id = excluded.origin_environment_id,
      origin_thread_id = excluded.origin_thread_id,
      writer_environment_id = excluded.writer_environment_id,
      writer_thread_id = excluded.writer_thread_id,
      writer_generation = excluded.writer_generation,
      handoff_state = excluded.handoff_state,
      legacy_refs_json = excluded.legacy_refs_json,
      conflicted = excluded.conflicted,
      updated_at = excluded.updated_at
  `;
});

export const syncThreadAliasFromWriterHandoffInTransaction = Effect.fn(
  "MeshThreadAliasStore.syncFromWriterHandoff",
)(function* (sql: SqlClient.SqlClient, record: WriterHandoffAliasSource) {
  const existing = yield* readThreadAliasInTransaction(sql, record.threadId);
  const next = applyWriterHandoffToThreadAlias(existing, record);
  yield* upsertThreadAliasInTransaction(sql, next);
  return next;
});

export const listMeshThreadAliases = Effect.fn("MeshThreadAliasStore.list")(function* (
  sql: SqlClient.SqlClient,
): Effect.fn.Return<ReadonlyArray<MeshThreadAliasStateRecord>, SqlError.SqlError> {
  const [aliasRows, handoffRows, leaseRows] = yield* Effect.all([
    sql<AliasRow>`
      SELECT
        thread_id,
        logical_thread_id,
        origin_environment_id,
        origin_thread_id,
        writer_environment_id,
        writer_thread_id,
        writer_generation,
        handoff_state,
        legacy_refs_json,
        conflicted,
        updated_at
      FROM mesh_thread_aliases
      ORDER BY logical_thread_id ASC
    `.pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<AliasRow>)),
    sql<HandoffSummaryRow>`
      SELECT
        thread_id,
        role,
        state,
        source_environment_id,
        target_environment_id,
        writer_generation,
        updated_at
      FROM mesh_writer_handoffs
      ORDER BY updated_at ASC
    `.pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<HandoffSummaryRow>)),
    sql<LeaseSummaryRow>`
      SELECT
        thread_id,
        owner_environment_id,
        owner_epoch,
        updated_at
      FROM mesh_thread_ownership_leases
      ORDER BY updated_at ASC
    `.pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<LeaseSummaryRow>)),
  ]);

  const byThreadId = new Map<ThreadId, MeshThreadAliasStateRecord>();
  for (const row of aliasRows) {
    const record = rowToAliasRecord(row);
    byThreadId.set(record.threadId, record);
  }

  for (const row of handoffRows) {
    const threadId = ThreadId.make(row.thread_id);
    const existing = byThreadId.get(threadId) ?? null;
    const merged = applyWriterHandoffToThreadAlias(existing, {
      threadId,
      role: row.role,
      state: row.state,
      sourceEnvironmentId: EnvironmentId.make(row.source_environment_id),
      targetEnvironmentId: EnvironmentId.make(row.target_environment_id),
      writerGeneration: row.writer_generation,
      updatedAt: row.updated_at,
    });
    byThreadId.set(threadId, merged);
  }

  for (const row of leaseRows) {
    const threadId = ThreadId.make(row.thread_id);
    const existing = byThreadId.get(threadId);
    if (existing === undefined) continue;
    const merged = applyOwnershipLeaseToThreadAlias(existing, {
      threadId,
      ownerEnvironmentId: EnvironmentId.make(row.owner_environment_id),
      ownerEpoch: row.owner_epoch,
      updatedAt: row.updated_at,
    });
    byThreadId.set(threadId, merged);
  }

  return [...byThreadId.values()].sort((a, b) =>
    a.logicalThreadId.localeCompare(b.logicalThreadId),
  );
});
