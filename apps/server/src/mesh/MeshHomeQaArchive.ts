import {
  EnvironmentId,
  MessageId,
  ThreadId,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
import { DEFAULT_CLUSTER_ID, getClusterTrustState } from "./ClusterTrust.ts";

export type HomeQaRole = "user" | "assistant";

export type HomeQaTerminalStatus =
  | "completed"
  | "failed"
  | "interrupted"
  | "cancelled"
  | "rolled_back"
  | null;

export type HomeQaDeltaKind =
  | "thread.upsert"
  | "thread.delete"
  | "message.upsert"
  | "message.delete";

export interface ClusterThreadRef {
  readonly clusterId: string;
  readonly logicalThreadId: ThreadId;
  readonly originEnvironmentId: EnvironmentId;
  readonly originThreadId: ThreadId;
}

export interface HomeQaMessageRecord {
  readonly messageId: MessageId;
  readonly role: HomeQaRole;
  readonly text: string;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly terminalStatus: HomeQaTerminalStatus;
  readonly editedAt: string | null;
  readonly deletedAt: string | null;
  readonly revision: number;
}

export interface HomeQaThreadRecord {
  readonly threadRef: ClusterThreadRef;
  readonly title: string;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly terminalStatus: HomeQaTerminalStatus;
  readonly archivedAt: string | null;
  readonly deletedAt: string | null;
  readonly revision: number;
  readonly messages: ReadonlyArray<HomeQaMessageRecord>;
}

export interface HomeQaArchiveDelta {
  readonly schemaVersion: 1;
  readonly deliveryId: string;
  readonly kind: HomeQaDeltaKind;
  readonly threadRef: ClusterThreadRef;
  readonly sequence: number;
  readonly revision: number;
  readonly occurredAt: string;
  readonly title?: string | undefined;
  readonly archivedAt?: string | null | undefined;
  readonly deletedAt?: string | null | undefined;
  readonly terminalStatus?: HomeQaTerminalStatus | undefined;
  readonly message?: HomeQaMessageRecord | undefined;
  readonly deletedMessageId?: MessageId | undefined;
}

export interface HomeQaIngestResult {
  readonly accepted: boolean;
  readonly reason: "applied" | "duplicate" | "stale" | "invalid";
}

export interface HomeQaOutboxState {
  readonly scannedSequence: number;
  readonly ackedSequence: number;
  readonly pending: ReadonlyArray<HomeQaArchiveDelta>;
  readonly busyRunsByThread: Readonly<Record<string, ReadonlyArray<string>>>;
}

interface StoredHomeQaThread {
  readonly threadRef: ClusterThreadRef;
  readonly title: string;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly terminalStatus: HomeQaTerminalStatus;
  readonly archivedAt: string | null;
  readonly deletedAt: string | null;
  readonly revision: number;
  readonly messagesById: Record<string, HomeQaMessageRecord>;
}

const ACTIVE_RUN_STATUSES = new Set(["preparing", "queued", "starting", "running", "waiting"]);

const TERMINAL_RUN_STATUSES = new Set([
  "completed",
  "failed",
  "interrupted",
  "cancelled",
  "rolled_back",
]);

const QA_ARCHIVE_THREAD_PREFIX = "qa-archive:thread:";
const QA_ARCHIVE_ALIAS_PREFIX = "qa-archive:alias:";
const QA_ARCHIVE_CURSOR_PREFIX = "qa-archive:cursor:";
const QA_OUTBOX_SCANNED_PREFIX = "qa-outbox:scanned:";
const QA_OUTBOX_ACKED_PREFIX = "qa-outbox:acked:";
const QA_OUTBOX_PENDING_PREFIX = "qa-outbox:pending:";
const QA_OUTBOX_BUSY_PREFIX = "qa-outbox:busy:";

export const HOME_QA_SUBJECT_PREFIX = "t3.orch.qa";

export function sanitizeQaSubjectSegment(raw: string): string {
  const cleaned = raw.replace(/[^a-zA-Z0-9:_%-]/g, "_");
  return cleaned.length > 0 ? cleaned.slice(0, 180) : "root";
}

export function buildHomeQaSubject(threadRef: ClusterThreadRef): string {
  return `${HOME_QA_SUBJECT_PREFIX}.${sanitizeQaSubjectSegment(threadRef.clusterId)}.${sanitizeQaSubjectSegment(threadRef.originEnvironmentId)}.${sanitizeQaSubjectSegment(threadRef.logicalThreadId)}`;
}

export function resolveLocalClusterId(clusterIdOverride?: string): string {
  if (typeof clusterIdOverride === "string" && clusterIdOverride.trim().length > 0) {
    return clusterIdOverride.trim();
  }
  return getClusterTrustState()?.clusterId ?? DEFAULT_CLUSTER_ID;
}

export function deriveLegacyLogicalThreadId(
  originEnvironmentId: EnvironmentId,
  originThreadId: ThreadId,
): ThreadId {
  return ThreadId.make(
    `legacy:${originEnvironmentId.length}:${originEnvironmentId}:${originThreadId}`,
  );
}

export function resolveClusterThreadRef(input: {
  readonly clusterId?: string | undefined;
  readonly logicalThreadId?: ThreadId | null | undefined;
  readonly originEnvironmentId: EnvironmentId;
  readonly originThreadId: ThreadId;
}): ClusterThreadRef {
  const clusterId = resolveLocalClusterId(input.clusterId);
  const logicalThreadId =
    input.logicalThreadId !== undefined && input.logicalThreadId !== null
      ? input.logicalThreadId
      : deriveLegacyLogicalThreadId(input.originEnvironmentId, input.originThreadId);
  return {
    clusterId,
    logicalThreadId,
    originEnvironmentId: input.originEnvironmentId,
    originThreadId: input.originThreadId,
  };
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function asNonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value : null;
}

function asNullableString(value: unknown): string | null | undefined {
  if (value === undefined) return undefined;
  if (value === null) return null;
  return typeof value === "string" ? value : undefined;
}

function asNonNegativeInt(value: unknown): number | null {
  return typeof value === "number" && Number.isInteger(value) && value >= 0 ? value : null;
}

function normalizeTerminalStatus(value: unknown): HomeQaTerminalStatus | undefined {
  if (value === undefined) return undefined;
  if (value === null) return null;
  if (typeof value === "string" && TERMINAL_RUN_STATUSES.has(value)) {
    return value as HomeQaTerminalStatus;
  }
  return undefined;
}

function normalizeIsoTimestamp(value: unknown, fallback: string): string {
  if (typeof value === "string" && value.length > 0) {
    return value;
  }
  if (value instanceof Date && !Number.isNaN(value.getTime())) {
    return value.toISOString();
  }
  const rec = asRecord(value);
  if (rec !== null && typeof rec.epochMillis === "number" && Number.isFinite(rec.epochMillis)) {
    return DateTime.formatIso(DateTime.makeUnsafe(rec.epochMillis));
  }
  return fallback;
}

export function isThreadProjectionIdle(
  projection: OrchestrationV2ThreadProjection | null | undefined,
): boolean {
  if (projection === null || projection === undefined) return true;
  for (const run of projection.runs ?? []) {
    if (ACTIVE_RUN_STATUSES.has(run.status)) {
      return false;
    }
  }
  for (const message of projection.messages ?? []) {
    if (message.streaming === true) {
      return false;
    }
  }
  for (const item of projection.turnItems ?? []) {
    if (item.type === "assistant_message" && item.streaming === true) {
      return false;
    }
  }
  return true;
}

function sanitizeMessageRecord(raw: unknown): HomeQaMessageRecord | null {
  const rec = asRecord(raw);
  if (rec === null) return null;
  const messageId = asNonEmptyString(rec.messageId);
  const role = rec.role === "user" || rec.role === "assistant" ? rec.role : null;
  const text = typeof rec.text === "string" ? rec.text : null;
  const createdAt = asNonEmptyString(rec.createdAt);
  const updatedAt = asNonEmptyString(rec.updatedAt);
  const revision = asNonNegativeInt(rec.revision);
  const terminalStatus = normalizeTerminalStatus(
    rec.terminalStatus === undefined ? null : rec.terminalStatus,
  );
  const editedAt = asNullableString(rec.editedAt === undefined ? null : rec.editedAt);
  const deletedAt = asNullableString(rec.deletedAt === undefined ? null : rec.deletedAt);
  if (
    messageId === null ||
    role === null ||
    text === null ||
    createdAt === null ||
    updatedAt === null ||
    revision === null ||
    terminalStatus === undefined ||
    editedAt === undefined ||
    deletedAt === undefined
  ) {
    return null;
  }
  return {
    messageId: MessageId.make(messageId),
    role,
    text,
    createdAt,
    updatedAt,
    terminalStatus,
    editedAt,
    deletedAt,
    revision,
  };
}

function sanitizeThreadRef(raw: unknown): ClusterThreadRef | null {
  const rec = asRecord(raw);
  if (rec === null) return null;
  const clusterId = asNonEmptyString(rec.clusterId);
  const logicalThreadId = asNonEmptyString(rec.logicalThreadId);
  const originEnvironmentId = asNonEmptyString(rec.originEnvironmentId);
  const originThreadId = asNonEmptyString(rec.originThreadId);
  if (
    clusterId === null ||
    logicalThreadId === null ||
    originEnvironmentId === null ||
    originThreadId === null
  ) {
    return null;
  }
  return {
    clusterId,
    logicalThreadId: ThreadId.make(logicalThreadId),
    originEnvironmentId: EnvironmentId.make(originEnvironmentId),
    originThreadId: ThreadId.make(originThreadId),
  };
}

export function decodeHomeQaArchiveDelta(raw: unknown): HomeQaArchiveDelta | null {
  const rec = asRecord(raw);
  if (rec === null) return null;
  if (rec.schemaVersion !== 1) return null;
  const kind =
    rec.kind === "thread.upsert" ||
    rec.kind === "thread.delete" ||
    rec.kind === "message.upsert" ||
    rec.kind === "message.delete"
      ? rec.kind
      : null;
  const deliveryId = asNonEmptyString(rec.deliveryId);
  const threadRef = sanitizeThreadRef(rec.threadRef);
  const sequence = asNonNegativeInt(rec.sequence);
  const revision = asNonNegativeInt(rec.revision);
  const occurredAt = asNonEmptyString(rec.occurredAt);
  if (
    kind === null ||
    deliveryId === null ||
    threadRef === null ||
    sequence === null ||
    revision === null ||
    occurredAt === null
  ) {
    return null;
  }

  const title = typeof rec.title === "string" ? rec.title : undefined;
  const archivedAt = asNullableString(rec.archivedAt);
  const deletedAt = asNullableString(rec.deletedAt);
  const terminalStatus = normalizeTerminalStatus(rec.terminalStatus);

  if (kind === "message.upsert") {
    const message = sanitizeMessageRecord(rec.message);
    if (message === null) return null;
    return {
      schemaVersion: 1,
      deliveryId,
      kind,
      threadRef,
      sequence,
      revision,
      occurredAt,
      ...(title === undefined ? {} : { title }),
      ...(terminalStatus === undefined ? {} : { terminalStatus }),
      message,
    };
  }

  if (kind === "message.delete") {
    const deletedMessageId = asNonEmptyString(rec.deletedMessageId);
    if (deletedMessageId === null) return null;
    return {
      schemaVersion: 1,
      deliveryId,
      kind,
      threadRef,
      sequence,
      revision,
      occurredAt,
      deletedMessageId: MessageId.make(deletedMessageId),
      deletedAt: deletedAt ?? occurredAt,
    };
  }

  if (kind === "thread.delete") {
    return {
      schemaVersion: 1,
      deliveryId,
      kind,
      threadRef,
      sequence,
      revision,
      occurredAt,
      deletedAt: deletedAt ?? occurredAt,
    };
  }

  return {
    schemaVersion: 1,
    deliveryId,
    kind,
    threadRef,
    sequence,
    revision,
    occurredAt,
    ...(title === undefined ? {} : { title }),
    ...(archivedAt === undefined ? {} : { archivedAt }),
    ...(deletedAt === undefined ? {} : { deletedAt }),
    ...(terminalStatus === undefined ? {} : { terminalStatus }),
  };
}

export function serializeHomeQaArchiveDelta(delta: HomeQaArchiveDelta): string {
  const sanitized = decodeHomeQaArchiveDelta(delta);
  if (sanitized === null) {
    throw new Error("Invalid Home QA archive delta");
  }
  return JSON.stringify(sanitized);
}

export function buildDeliveryId(
  threadRef: ClusterThreadRef,
  kind: HomeQaDeltaKind,
  revision: number,
  messageId?: string,
): string {
  return `${threadRef.clusterId}:${threadRef.logicalThreadId}:${kind}:${messageId ?? "thread"}:${revision}`;
}
export interface ExtractHomeQaResult {
  readonly delta: HomeQaArchiveDelta | null;
  readonly runBusyUpdate?: {
    readonly threadId: ThreadId;
    readonly runId: string;
    readonly active: boolean;
  };
}

export function extractHomeQaFromEvent(input: {
  readonly originEnvironmentId: EnvironmentId;
  readonly clusterId: string;
  readonly sequence: number;
  readonly rawEvent: Record<string, unknown>;
  readonly logicalThreadId?: ThreadId | null;
}): ExtractHomeQaResult {
  const rawEvent = input.rawEvent;
  const aggregateKind = rawEvent.aggregateKind === "project" ? "project" : "thread";
  if (aggregateKind !== "thread") {
    return { delta: null };
  }
  const eventData = asRecord(rawEvent.event) ?? rawEvent;
  const eventType = typeof eventData.type === "string" ? eventData.type : "";
  const payload = asRecord(eventData.payload) ?? eventData;
  const rawThreadId =
    asNonEmptyString(rawEvent.aggregateId) ??
    asNonEmptyString(eventData.threadId) ??
    asNonEmptyString(payload.threadId) ??
    asNonEmptyString(payload.id);
  if (rawThreadId === null) {
    return { delta: null };
  }
  const originThreadId = ThreadId.make(rawThreadId);
  const threadRef = resolveClusterThreadRef({
    clusterId: input.clusterId,
    logicalThreadId: input.logicalThreadId,
    originEnvironmentId: input.originEnvironmentId,
    originThreadId,
  });
  const occurredAt = normalizeIsoTimestamp(
    eventData.occurredAt ?? rawEvent.occurredAt ?? payload.updatedAt ?? payload.createdAt,
    "1970-01-01T00:00:00.000Z",
  );
  const revision = input.sequence;

  if (eventType === "run.created" || eventType === "run.updated") {
    const runId = asNonEmptyString(payload.id) ?? asNonEmptyString(eventData.runId);
    const status = typeof payload.status === "string" ? payload.status : "";
    const active = ACTIVE_RUN_STATUSES.has(status);
    const terminalStatus = normalizeTerminalStatus(status);
    const runBusyUpdate = runId === null ? undefined : { threadId: originThreadId, runId, active };
    if (terminalStatus !== undefined && terminalStatus !== null) {
      return {
        ...(runBusyUpdate === undefined ? {} : { runBusyUpdate }),
        delta: {
          schemaVersion: 1,
          deliveryId: buildDeliveryId(threadRef, "thread.upsert", revision),
          kind: "thread.upsert",
          threadRef,
          sequence: input.sequence,
          revision,
          occurredAt,
          terminalStatus,
        },
      };
    }
    return {
      ...(runBusyUpdate === undefined ? {} : { runBusyUpdate }),
      delta: null,
    };
  }

  if (eventType === "thread.deleted" || eventType === "thread.delete") {
    const deletedAt =
      payload.deletedAt === null || payload.deletedAt === undefined
        ? occurredAt
        : normalizeIsoTimestamp(payload.deletedAt, occurredAt);
    return {
      delta: {
        schemaVersion: 1,
        deliveryId: buildDeliveryId(threadRef, "thread.delete", revision),
        kind: "thread.delete",
        threadRef,
        sequence: input.sequence,
        revision,
        occurredAt,
        deletedAt,
      },
    };
  }

  if (
    eventType === "thread.created" ||
    eventType === "thread.metadata-updated" ||
    eventType === "thread.archived" ||
    eventType === "thread.unarchived"
  ) {
    const title = typeof payload.title === "string" ? payload.title : undefined;
    const archivedAt =
      payload.archivedAt === undefined
        ? undefined
        : payload.archivedAt === null
          ? null
          : normalizeIsoTimestamp(payload.archivedAt, occurredAt);
    const deletedAt =
      payload.deletedAt === undefined
        ? undefined
        : payload.deletedAt === null
          ? null
          : normalizeIsoTimestamp(payload.deletedAt, occurredAt);
    if (deletedAt !== undefined && deletedAt !== null) {
      return {
        delta: {
          schemaVersion: 1,
          deliveryId: buildDeliveryId(threadRef, "thread.delete", revision),
          kind: "thread.delete",
          threadRef,
          sequence: input.sequence,
          revision,
          occurredAt,
          deletedAt,
        },
      };
    }
    return {
      delta: {
        schemaVersion: 1,
        deliveryId: buildDeliveryId(threadRef, "thread.upsert", revision),
        kind: "thread.upsert",
        threadRef,
        sequence: input.sequence,
        revision,
        occurredAt,
        ...(title === undefined ? {} : { title }),
        ...(archivedAt === undefined ? {} : { archivedAt }),
      },
    };
  }

  if (eventType === "message.deleted" || eventType === "message.delete") {
    const deletedMessageId = asNonEmptyString(payload.messageId) ?? asNonEmptyString(payload.id);
    if (deletedMessageId === null) return { delta: null };
    const deletedAt =
      payload.deletedAt === undefined || payload.deletedAt === null
        ? occurredAt
        : normalizeIsoTimestamp(payload.deletedAt, occurredAt);
    return {
      delta: {
        schemaVersion: 1,
        deliveryId: buildDeliveryId(threadRef, "message.delete", revision, deletedMessageId),
        kind: "message.delete",
        threadRef,
        sequence: input.sequence,
        revision,
        occurredAt,
        deletedMessageId: MessageId.make(deletedMessageId),
        deletedAt,
      },
    };
  }

  if (eventType === "message.updated") {
    const role = payload.role === "user" || payload.role === "assistant" ? payload.role : null;
    if (role === null) return { delta: null };
    if (role === "assistant" && payload.streaming !== false) {
      return { delta: null };
    }
    const messageId = asNonEmptyString(payload.id);
    const text = typeof payload.text === "string" ? payload.text : null;
    if (messageId === null || text === null) return { delta: null };
    const createdAt = normalizeIsoTimestamp(payload.createdAt, occurredAt);
    const updatedAt = normalizeIsoTimestamp(payload.updatedAt, occurredAt);
    const terminalStatus: HomeQaTerminalStatus =
      role === "assistant"
        ? (normalizeTerminalStatus(payload.terminalStatus) ?? "completed")
        : null;
    const message: HomeQaMessageRecord = {
      messageId: MessageId.make(messageId),
      role,
      text,
      createdAt,
      updatedAt,
      terminalStatus,
      editedAt: updatedAt !== createdAt ? updatedAt : null,
      deletedAt: null,
      revision,
    };
    return {
      delta: {
        schemaVersion: 1,
        deliveryId: buildDeliveryId(threadRef, "message.upsert", revision, messageId),
        kind: "message.upsert",
        threadRef,
        sequence: input.sequence,
        revision,
        occurredAt,
        ...(terminalStatus === null ? {} : { terminalStatus }),
        message,
      },
    };
  }

  if (eventType === "turn-item.updated") {
    if (payload.type !== "assistant_message") return { delta: null };
    if (payload.streaming !== false) return { delta: null };
    if (payload.textOmitted === true) return { delta: null };
    const status = typeof payload.status === "string" ? payload.status : "";
    if (ACTIVE_RUN_STATUSES.has(status) || status === "in_progress" || status === "pending") {
      return { delta: null };
    }
    const messageId = asNonEmptyString(payload.messageId);
    const text = typeof payload.text === "string" ? payload.text : null;
    if (messageId === null || text === null) return { delta: null };
    const createdAt = normalizeIsoTimestamp(payload.startedAt ?? payload.updatedAt, occurredAt);
    const updatedAt = normalizeIsoTimestamp(payload.completedAt ?? payload.updatedAt, occurredAt);
    const terminalStatus = normalizeTerminalStatus(status) ?? "completed";
    const message: HomeQaMessageRecord = {
      messageId: MessageId.make(messageId),
      role: "assistant",
      text,
      createdAt,
      updatedAt,
      terminalStatus,
      editedAt: null,
      deletedAt: null,
      revision,
    };
    return {
      delta: {
        schemaVersion: 1,
        deliveryId: buildDeliveryId(threadRef, "message.upsert", revision, messageId),
        kind: "message.upsert",
        threadRef,
        sequence: input.sequence,
        revision,
        occurredAt,
        terminalStatus,
        message,
      },
    };
  }

  return { delta: null };
}

function pendingKeyForDelta(delta: HomeQaArchiveDelta): string {
  const threadKey = `${delta.threadRef.clusterId}:${delta.threadRef.logicalThreadId}`;
  if (delta.kind === "message.upsert" && delta.message !== undefined) {
    return `msg:${threadKey}:${delta.message.messageId}`;
  }
  if (delta.kind === "message.delete" && delta.deletedMessageId !== undefined) {
    return `msg:${threadKey}:${delta.deletedMessageId}`;
  }
  return `thread:${threadKey}`;
}

export function coalescePendingHomeQaDeltas(
  existing: ReadonlyArray<HomeQaArchiveDelta>,
  incoming: ReadonlyArray<HomeQaArchiveDelta>,
): ReadonlyArray<HomeQaArchiveDelta> {
  const byKey = new Map<string, HomeQaArchiveDelta>();
  const deletedThreads = new Map<string, number>();

  const applyOne = (rawDelta: HomeQaArchiveDelta) => {
    const delta = decodeHomeQaArchiveDelta(rawDelta);
    if (delta === null) return;
    const threadScope = `${delta.threadRef.clusterId}:${delta.threadRef.logicalThreadId}`;
    const deletedRev = deletedThreads.get(threadScope);
    if (deletedRev !== undefined && delta.revision <= deletedRev) {
      return;
    }
    const key = pendingKeyForDelta(delta);
    const prev = byKey.get(key);

    if (delta.kind === "thread.delete") {
      deletedThreads.set(threadScope, Math.max(deletedRev ?? 0, delta.revision));
      for (const [k, v] of byKey.entries()) {
        if (
          `${v.threadRef.clusterId}:${v.threadRef.logicalThreadId}` === threadScope &&
          v.revision <= delta.revision
        ) {
          byKey.delete(k);
        }
      }
      byKey.set(key, delta);
      return;
    }

    if (prev === undefined) {
      byKey.set(key, delta);
      return;
    }

    if (delta.revision < prev.revision) {
      return;
    }

    if (prev.kind === "thread.upsert" && delta.kind === "thread.upsert") {
      byKey.set(key, {
        ...prev,
        ...delta,
        title: delta.title ?? prev.title,
        archivedAt: delta.archivedAt !== undefined ? delta.archivedAt : prev.archivedAt,
        terminalStatus:
          delta.terminalStatus !== undefined ? delta.terminalStatus : prev.terminalStatus,
        deliveryId: buildDeliveryId(delta.threadRef, "thread.upsert", delta.revision),
      });
      return;
    }

    if (
      prev.kind === "message.upsert" &&
      delta.kind === "message.upsert" &&
      prev.message !== undefined &&
      delta.message !== undefined
    ) {
      const mergedMessage: HomeQaMessageRecord = {
        ...delta.message,
        createdAt: prev.message.createdAt,
        editedAt:
          delta.message.text !== prev.message.text
            ? delta.message.updatedAt
            : (delta.message.editedAt ?? prev.message.editedAt),
        terminalStatus: delta.message.terminalStatus ?? prev.message.terminalStatus,
      };
      byKey.set(key, {
        ...delta,
        message: mergedMessage,
        deliveryId: buildDeliveryId(
          delta.threadRef,
          "message.upsert",
          delta.revision,
          mergedMessage.messageId,
        ),
      });
      return;
    }

    byKey.set(key, delta);
  };

  for (const d of existing) applyOne(d);
  for (const d of incoming) applyOne(d);

  return [...byKey.values()].sort((a, b) => a.sequence - b.sequence || a.revision - b.revision);
}
function threadStateKey(clusterId: string, logicalThreadId: ThreadId): string {
  return `${QA_ARCHIVE_THREAD_PREFIX}${clusterId}:${logicalThreadId}`;
}

function aliasStateKey(
  clusterId: string,
  originEnvironmentId: EnvironmentId,
  originThreadId: ThreadId,
): string {
  return `${QA_ARCHIVE_ALIAS_PREFIX}${clusterId}:${originEnvironmentId}:${originThreadId}`;
}

function archiveCursorKey(clusterId: string, originEnvironmentId: EnvironmentId): string {
  return `${QA_ARCHIVE_CURSOR_PREFIX}${clusterId}:${originEnvironmentId}`;
}

function outboxScannedKey(environmentId: EnvironmentId): string {
  return `${QA_OUTBOX_SCANNED_PREFIX}${environmentId}`;
}

function outboxAckedKey(environmentId: EnvironmentId): string {
  return `${QA_OUTBOX_ACKED_PREFIX}${environmentId}`;
}

function outboxPendingKey(environmentId: EnvironmentId): string {
  return `${QA_OUTBOX_PENDING_PREFIX}${environmentId}`;
}

function outboxBusyKey(environmentId: EnvironmentId): string {
  return `${QA_OUTBOX_BUSY_PREFIX}${environmentId}`;
}

function toPublicThreadRecord(
  stored: StoredHomeQaThread,
  includeDeleted: boolean,
): HomeQaThreadRecord {
  const messages = Object.values(stored.messagesById)
    .filter((msg) => includeDeleted || msg.deletedAt === null)
    .sort((a, b) => a.createdAt.localeCompare(b.createdAt) || a.revision - b.revision);
  return {
    threadRef: stored.threadRef,
    title: stored.title,
    createdAt: stored.createdAt,
    updatedAt: stored.updatedAt,
    terminalStatus: stored.terminalStatus,
    archivedAt: stored.archivedAt,
    deletedAt: stored.deletedAt,
    revision: stored.revision,
    messages,
  };
}

function parseStoredThread(raw: string): StoredHomeQaThread | null {
  try {
    const parsed = JSON.parse(raw) as unknown;
    const rec = asRecord(parsed);
    if (rec === null) return null;
    const threadRef = sanitizeThreadRef(rec.threadRef);
    const revision = asNonNegativeInt(rec.revision);
    if (threadRef === null || revision === null) return null;
    const rawMap = asRecord(rec.messagesById) ?? {};
    const messagesById: Record<string, HomeQaMessageRecord> = {};
    for (const [id, entry] of Object.entries(rawMap)) {
      const sanitized = sanitizeMessageRecord(entry);
      if (sanitized !== null) {
        messagesById[id] = sanitized;
      }
    }
    return {
      threadRef,
      title: typeof rec.title === "string" ? rec.title : "",
      createdAt: typeof rec.createdAt === "string" ? rec.createdAt : "1970-01-01T00:00:00.000Z",
      updatedAt: typeof rec.updatedAt === "string" ? rec.updatedAt : "1970-01-01T00:00:00.000Z",
      terminalStatus: normalizeTerminalStatus(rec.terminalStatus) ?? null,
      archivedAt: asNullableString(rec.archivedAt) ?? null,
      deletedAt: asNullableString(rec.deletedAt) ?? null,
      revision,
      messagesById,
    };
  } catch {
    return null;
  }
}

function encodeJsonString(value: unknown): string {
  return JSON.stringify(value);
}

function parsePendingDeltasJson(raw: string): ReadonlyArray<HomeQaArchiveDelta> {
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed
      .map((entry) => decodeHomeQaArchiveDelta(entry))
      .filter((entry): entry is HomeQaArchiveDelta => entry !== null);
  } catch {
    return [];
  }
}

function parseBusyRunsMapJson(raw: string): Record<string, ReadonlyArray<string>> {
  const result: Record<string, ReadonlyArray<string>> = {};
  try {
    const parsed = JSON.parse(raw) as unknown;
    const rec = asRecord(parsed);
    if (rec === null) return result;
    for (const [tid, list] of Object.entries(rec)) {
      if (Array.isArray(list)) {
        const filtered = list.filter((item): item is string => typeof item === "string");
        if (filtered.length > 0) {
          result[tid] = filtered;
        }
      }
    }
    return result;
  } catch {
    return {};
  }
}

export const ingestHomeQaDelta = Effect.fn("MeshHomeQaArchive.ingestHomeQaDelta")(function* (
  sql: SqlClient.SqlClient,
  rawDelta: unknown,
): Effect.fn.Return<HomeQaIngestResult, SqlError.SqlError> {
  const delta = decodeHomeQaArchiveDelta(rawDelta);
  if (delta === null) {
    return { accepted: false, reason: "invalid" };
  }
  const now = yield* Clock.currentTimeMillis;
  const key = threadStateKey(delta.threadRef.clusterId, delta.threadRef.logicalThreadId);
  const aliasKey = aliasStateKey(
    delta.threadRef.clusterId,
    delta.threadRef.originEnvironmentId,
    delta.threadRef.originThreadId,
  );
  const cursorKey = archiveCursorKey(
    delta.threadRef.clusterId,
    delta.threadRef.originEnvironmentId,
  );

  return yield* sql.withTransaction(
    Effect.gen(function* () {
      const existingRows = yield* sql<{ readonly value_text: string }>`
        SELECT value_text FROM mesh_replication_state WHERE key = ${key}
      `;
      const existing =
        existingRows[0] === undefined ? null : parseStoredThread(existingRows[0].value_text);

      let next: StoredHomeQaThread = existing ?? {
        threadRef: delta.threadRef,
        title: delta.title ?? "",
        createdAt: delta.occurredAt,
        updatedAt: delta.occurredAt,
        terminalStatus: delta.terminalStatus ?? null,
        archivedAt: delta.archivedAt ?? null,
        deletedAt: null,
        revision: 0,
        messagesById: {},
      };

      if (existing !== null && existing.deletedAt !== null && delta.revision <= existing.revision) {
        return {
          accepted: false as const,
          reason:
            delta.revision === existing.revision ? ("duplicate" as const) : ("stale" as const),
        };
      }

      if (delta.kind === "thread.delete") {
        if (existing !== null && delta.revision < existing.revision) {
          return { accepted: false as const, reason: "stale" as const };
        }
        const clearedMessages: Record<string, HomeQaMessageRecord> = {};
        for (const [id, msg] of Object.entries(next.messagesById)) {
          clearedMessages[id] = {
            ...msg,
            text: "",
            deletedAt: msg.deletedAt ?? delta.deletedAt ?? delta.occurredAt,
            revision: Math.max(msg.revision, delta.revision),
          };
        }
        next = {
          ...next,
          deletedAt: delta.deletedAt ?? delta.occurredAt,
          updatedAt: delta.occurredAt,
          revision: delta.revision,
          messagesById: clearedMessages,
        };
      } else if (delta.kind === "thread.upsert") {
        if (existing !== null && delta.revision <= existing.revision) {
          return {
            accepted: false as const,
            reason:
              delta.revision === existing.revision ? ("duplicate" as const) : ("stale" as const),
          };
        }
        next = {
          ...next,
          title: delta.title !== undefined ? delta.title : next.title,
          archivedAt: delta.archivedAt !== undefined ? delta.archivedAt : next.archivedAt,
          terminalStatus:
            delta.terminalStatus !== undefined ? delta.terminalStatus : next.terminalStatus,
          updatedAt: delta.occurredAt,
          revision: delta.revision,
        };
      } else if (delta.kind === "message.upsert" && delta.message !== undefined) {
        const incomingMsg = delta.message;
        const prevMsg = next.messagesById[incomingMsg.messageId];
        if (prevMsg !== undefined && incomingMsg.revision <= prevMsg.revision) {
          return {
            accepted: false as const,
            reason:
              incomingMsg.revision === prevMsg.revision
                ? ("duplicate" as const)
                : ("stale" as const),
          };
        }
        const mergedMsg: HomeQaMessageRecord =
          prevMsg === undefined
            ? incomingMsg
            : {
                ...incomingMsg,
                createdAt: prevMsg.createdAt,
                editedAt:
                  incomingMsg.text !== prevMsg.text
                    ? incomingMsg.updatedAt
                    : (incomingMsg.editedAt ?? prevMsg.editedAt),
              };
        next = {
          ...next,
          title: delta.title !== undefined ? delta.title : next.title,
          terminalStatus:
            delta.terminalStatus !== undefined ? delta.terminalStatus : next.terminalStatus,
          updatedAt: delta.occurredAt > next.updatedAt ? delta.occurredAt : next.updatedAt,
          revision: Math.max(next.revision, delta.revision),
          messagesById: {
            ...next.messagesById,
            [mergedMsg.messageId]: mergedMsg,
          },
        };
      } else if (delta.kind === "message.delete" && delta.deletedMessageId !== undefined) {
        const msgId = delta.deletedMessageId;
        const prevMsg = next.messagesById[msgId];
        if (prevMsg !== undefined && delta.revision < prevMsg.revision) {
          return { accepted: false as const, reason: "stale" as const };
        }
        if (
          prevMsg !== undefined &&
          prevMsg.deletedAt !== null &&
          delta.revision === prevMsg.revision
        ) {
          return { accepted: false as const, reason: "duplicate" as const };
        }
        const tombstone: HomeQaMessageRecord = {
          messageId: msgId,
          role: prevMsg?.role ?? "user",
          text: "",
          createdAt: prevMsg?.createdAt ?? delta.occurredAt,
          updatedAt: delta.occurredAt,
          terminalStatus: null,
          editedAt: null,
          deletedAt: delta.deletedAt ?? delta.occurredAt,
          revision: delta.revision,
        };
        next = {
          ...next,
          updatedAt: delta.occurredAt > next.updatedAt ? delta.occurredAt : next.updatedAt,
          revision: Math.max(next.revision, delta.revision),
          messagesById: {
            ...next.messagesById,
            [msgId]: tombstone,
          },
        };
      }

      yield* sql`
        INSERT INTO mesh_replication_state(key, value_text, updated_at)
        VALUES (${key}, ${encodeJsonString(next)}, ${now})
        ON CONFLICT(key) DO UPDATE SET value_text = excluded.value_text, updated_at = excluded.updated_at
      `;
      yield* sql`
        INSERT INTO mesh_replication_state(key, value_text, updated_at)
        VALUES (${aliasKey}, ${delta.threadRef.logicalThreadId}, ${now})
        ON CONFLICT(key) DO UPDATE SET value_text = excluded.value_text, updated_at = excluded.updated_at
      `;
      const cursorRows = yield* sql<{ readonly value_text: string }>`
        SELECT value_text FROM mesh_replication_state WHERE key = ${cursorKey}
      `;
      const prevCursor = Number(cursorRows[0]?.value_text ?? 0);
      const nextCursor = Math.max(Number.isFinite(prevCursor) ? prevCursor : 0, delta.sequence);
      yield* sql`
        INSERT INTO mesh_replication_state(key, value_text, updated_at)
        VALUES (${cursorKey}, ${String(nextCursor)}, ${now})
        ON CONFLICT(key) DO UPDATE SET value_text = excluded.value_text, updated_at = excluded.updated_at
      `;
      return { accepted: true as const, reason: "applied" as const };
    }),
  );
});

export const readHomeQaThread = Effect.fn("MeshHomeQaArchive.readHomeQaThread")(function* (
  sql: SqlClient.SqlClient,
  input: {
    readonly clusterId?: string;
    readonly logicalThreadId: ThreadId;
    readonly includeDeleted?: boolean;
  },
) {
  const clusterId = resolveLocalClusterId(input.clusterId);
  const key = threadStateKey(clusterId, input.logicalThreadId);
  const rows = yield* sql<{ readonly value_text: string }>`
    SELECT value_text FROM mesh_replication_state WHERE key = ${key}
  `;
  if (rows[0] === undefined) return null;
  const stored = parseStoredThread(rows[0].value_text);
  if (stored === null) return null;
  if (input.includeDeleted !== true && stored.deletedAt !== null) {
    return null;
  }
  return toPublicThreadRecord(stored, input.includeDeleted === true);
});

export const readHomeQaThreadByLegacyRef = Effect.fn(
  "MeshHomeQaArchive.readHomeQaThreadByLegacyRef",
)(function* (
  sql: SqlClient.SqlClient,
  input: {
    readonly clusterId?: string;
    readonly originEnvironmentId: EnvironmentId;
    readonly originThreadId: ThreadId;
    readonly includeDeleted?: boolean;
  },
) {
  const clusterId = resolveLocalClusterId(input.clusterId);
  const aliasKey = aliasStateKey(clusterId, input.originEnvironmentId, input.originThreadId);
  const aliasRows = yield* sql<{ readonly value_text: string }>`
    SELECT value_text FROM mesh_replication_state WHERE key = ${aliasKey}
  `;
  const logicalThreadId =
    aliasRows[0] !== undefined
      ? ThreadId.make(aliasRows[0].value_text)
      : deriveLegacyLogicalThreadId(input.originEnvironmentId, input.originThreadId);
  return yield* readHomeQaThread(sql, {
    clusterId,
    logicalThreadId,
    ...(input.includeDeleted === undefined ? {} : { includeDeleted: input.includeDeleted }),
  });
});

export const listHomeQaThreads = Effect.fn("MeshHomeQaArchive.listHomeQaThreads")(function* (
  sql: SqlClient.SqlClient,
  input?: {
    readonly clusterId?: string;
    readonly includeDeleted?: boolean;
  },
) {
  const prefix =
    input?.clusterId !== undefined
      ? `${QA_ARCHIVE_THREAD_PREFIX}${input.clusterId}:`
      : QA_ARCHIVE_THREAD_PREFIX;
  const rows = yield* sql<{ readonly value_text: string }>`
    SELECT value_text FROM mesh_replication_state WHERE key LIKE ${`${prefix}%`} ORDER BY key ASC
  `;
  const results: Array<HomeQaThreadRecord> = [];
  for (const row of rows) {
    const stored = parseStoredThread(row.value_text);
    if (stored === null) continue;
    if (input?.includeDeleted !== true && stored.deletedAt !== null) continue;
    results.push(toPublicThreadRecord(stored, input?.includeDeleted === true));
  }
  return results;
});

export const readHomeQaOutboxState = Effect.fn("MeshHomeQaArchive.readHomeQaOutboxState")(
  function* (
    sql: SqlClient.SqlClient,
    environmentId: EnvironmentId,
  ): Effect.fn.Return<HomeQaOutboxState, SqlError.SqlError> {
    const [scannedRows, ackedRows, pendingRows, busyRows] = yield* Effect.all([
      sql<{ readonly value_text: string }>`
        SELECT value_text FROM mesh_replication_state WHERE key = ${outboxScannedKey(environmentId)}
      `,
      sql<{ readonly value_text: string }>`
        SELECT value_text FROM mesh_replication_state WHERE key = ${outboxAckedKey(environmentId)}
      `,
      sql<{ readonly value_text: string }>`
        SELECT value_text FROM mesh_replication_state WHERE key = ${outboxPendingKey(environmentId)}
      `,
      sql<{ readonly value_text: string }>`
        SELECT value_text FROM mesh_replication_state WHERE key = ${outboxBusyKey(environmentId)}
      `,
    ]);
    const scannedSequence = Number(scannedRows[0]?.value_text ?? 0);
    const ackedSequence = Number(ackedRows[0]?.value_text ?? 0);
    const pending =
      pendingRows[0] !== undefined ? parsePendingDeltasJson(pendingRows[0].value_text) : [];
    const busyRunsByThread =
      busyRows[0] !== undefined ? parseBusyRunsMapJson(busyRows[0].value_text) : {};
    return {
      scannedSequence: Number.isFinite(scannedSequence) ? scannedSequence : 0,
      ackedSequence: Number.isFinite(ackedSequence) ? ackedSequence : 0,
      pending,
      busyRunsByThread,
    };
  },
);

export const writeHomeQaOutboxState = Effect.fn("MeshHomeQaArchive.writeHomeQaOutboxState")(
  function* (sql: SqlClient.SqlClient, environmentId: EnvironmentId, state: HomeQaOutboxState) {
    const now = yield* Clock.currentTimeMillis;
    yield* sql.withTransaction(
      Effect.gen(function* () {
        yield* sql`
          INSERT INTO mesh_replication_state(key, value_text, updated_at)
          VALUES (${outboxScannedKey(environmentId)}, ${String(state.scannedSequence)}, ${now})
          ON CONFLICT(key) DO UPDATE SET value_text = excluded.value_text, updated_at = excluded.updated_at
        `;
        yield* sql`
          INSERT INTO mesh_replication_state(key, value_text, updated_at)
          VALUES (${outboxAckedKey(environmentId)}, ${String(state.ackedSequence)}, ${now})
          ON CONFLICT(key) DO UPDATE SET value_text = excluded.value_text, updated_at = excluded.updated_at
        `;
        yield* sql`
          INSERT INTO mesh_replication_state(key, value_text, updated_at)
          VALUES (${outboxPendingKey(environmentId)}, ${encodeJsonString(state.pending)}, ${now})
          ON CONFLICT(key) DO UPDATE SET value_text = excluded.value_text, updated_at = excluded.updated_at
        `;
        yield* sql`
          INSERT INTO mesh_replication_state(key, value_text, updated_at)
          VALUES (${outboxBusyKey(environmentId)}, ${encodeJsonString(state.busyRunsByThread)}, ${now})
          ON CONFLICT(key) DO UPDATE SET value_text = excluded.value_text, updated_at = excluded.updated_at
        `;
      }),
    );
  },
);

export function updateBusyRunsMap(
  current: Readonly<Record<string, ReadonlyArray<string>>>,
  update: {
    readonly threadId: ThreadId;
    readonly runId: string;
    readonly active: boolean;
  },
): Record<string, ReadonlyArray<string>> {
  const next: Record<string, ReadonlyArray<string>> = { ...current };
  const existing = new Set(next[update.threadId] ?? []);
  if (update.active) {
    existing.add(update.runId);
  } else {
    existing.delete(update.runId);
  }
  if (existing.size === 0) {
    delete next[update.threadId];
  } else {
    next[update.threadId] = [...existing];
  }
  return next;
}
