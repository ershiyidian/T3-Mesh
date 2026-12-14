import {
  CommandId,
  EnvironmentId,
  MeshContinuationNativeId,
  ModelSelection,
  ProjectId,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { selectDefaultSessionReplicas } from "./ClusterConfigSync.ts";

export const MESH_SESSION_REPLICA_CHUNK_PATH = "/api/mesh/session-replicas/chunk";
export const MESH_SESSION_REPLICA_HISTORY_PATH = "/api/mesh/session-replicas/history";
export const MESH_SESSION_REPLICA_STATUS_PATH = "/api/mesh/session-replicas/status";
export const EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

export type NativeThreadId = typeof MeshContinuationNativeId.Type;

export const RolloutFileName = Schema.String.check(
  Schema.isPattern(/^rollout-\d{4}-\d{2}-\d{2}T[\d-]+-[a-f0-9-]{36}\.jsonl$/u),
);
export type RolloutFileName = typeof RolloutFileName.Type;

export const Sha256Hex = Schema.String.check(Schema.isPattern(/^[a-f0-9]{64}$/u));
export type Sha256Hex = typeof Sha256Hex.Type;

export const ReplicaNodeRole = Schema.Literals(["compute", "home", "gateway", "mobile-edge"]);
export type ReplicaNodeRole = typeof ReplicaNodeRole.Type;

export const ReplicaBoundary = Schema.Struct({
  runId: RunId,
  runOrdinal: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  eventSequence: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  completedAt: Schema.Int,
});
export type ReplicaBoundary = typeof ReplicaBoundary.Type;

export const ReplicaWorkspaceBinding = Schema.Struct({
  environmentId: EnvironmentId,
  projectId: ProjectId,
  cwd: TrimmedNonEmptyString,
  isPrimary: Schema.Boolean,
});
export type ReplicaWorkspaceBinding = typeof ReplicaWorkspaceBinding.Type;

export const ReplicaAttachmentDependency = Schema.Struct({
  mediaId: TrimmedNonEmptyString,
  ownerEnvironmentId: EnvironmentId,
  mimeType: Schema.optional(TrimmedNonEmptyString),
  byteSize: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
});
export type ReplicaAttachmentDependency = typeof ReplicaAttachmentDependency.Type;

export const ReplicaCommandReceipt = Schema.Struct({
  commandId: CommandId,
  resultSequence: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  status: Schema.Literals(["applied", "rejected", "unknown"]),
  recordedAt: Schema.Int,
});
export type ReplicaCommandReceipt = typeof ReplicaCommandReceipt.Type;

export const ReplicaPendingWorkItem = Schema.Struct({
  id: TrimmedNonEmptyString,
  kind: Schema.Literals(["scheduled", "subagent", "approval", "effect", "input"]),
  summary: Schema.String,
});
export type ReplicaPendingWorkItem = typeof ReplicaPendingWorkItem.Type;

export const ReplicaHistoryMessage = Schema.Struct({
  id: TrimmedNonEmptyString,
  role: Schema.Literals(["user", "assistant", "system"]),
  text: Schema.String,
  createdAt: Schema.Int,
  attachmentMediaIds: Schema.optional(Schema.Array(TrimmedNonEmptyString)),
});
export type ReplicaHistoryMessage = typeof ReplicaHistoryMessage.Type;

export const ReplicaT3HistoryRecord = Schema.Struct({
  version: Schema.Literal(1),
  sourceEnvironmentId: EnvironmentId,
  threadId: ThreadId,
  title: TrimmedNonEmptyString,
  modelSelection: ModelSelection,
  boundary: ReplicaBoundary,
  messages: Schema.Array(ReplicaHistoryMessage),
  applicationEvents: Schema.optionalKey(Schema.Array(Schema.String)),
  projectionDigest: Sha256Hex,
  commandReceipts: Schema.Array(ReplicaCommandReceipt),
  pendingWork: Schema.Array(ReplicaPendingWorkItem),
  workspaceBindings: Schema.Array(ReplicaWorkspaceBinding),
  attachmentDependencies: Schema.Array(ReplicaAttachmentDependency),
});
export type ReplicaT3HistoryRecord = typeof ReplicaT3HistoryRecord.Type;

export const RolloutTransferMode = Schema.Literals(["baseline", "delta"]);
export type RolloutTransferMode = typeof RolloutTransferMode.Type;

export const RolloutChunkFrame = Schema.Struct({
  version: Schema.Literal(1),
  transferId: TrimmedNonEmptyString,
  sourceEnvironmentId: EnvironmentId,
  threadId: ThreadId,
  nativeThreadId: MeshContinuationNativeId,
  rolloutFile: RolloutFileName,
  generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  mode: RolloutTransferMode,
  boundary: ReplicaBoundary,
  baseOffsetBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  basePrefixSha256: Sha256Hex,
  chunkOffsetBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  chunkLengthBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  totalBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  finalSha256: Sha256Hex,
  chunkSha256: Sha256Hex,
  isLastChunk: Schema.Boolean,
  dataBase64: Schema.String,
});
export type RolloutChunkFrame = typeof RolloutChunkFrame.Type;

export const ReplicaAckStatus = Schema.Literals([
  "applied",
  "staged_rollout",
  "staged_history",
  "need_baseline",
  "need_chunk",
  "duplicate",
  "rejected_home",
  "rejected_invalid",
]);
export type ReplicaAckStatus = typeof ReplicaAckStatus.Type;

export const ReplicaAck = Schema.Struct({
  accepted: Schema.Boolean,
  status: ReplicaAckStatus,
  generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  receivedBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  committedRolloutBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  committedRolloutSha256: Schema.NullOr(Sha256Hex),
  committedBoundary: Schema.NullOr(ReplicaBoundary),
  recoverableRunOrdinal: Schema.Int.check(Schema.isGreaterThanOrEqualTo(-1)),
  reason: Schema.optional(Schema.String),
});
export type ReplicaAck = typeof ReplicaAck.Type;

export const ReplicaLagState = Schema.Literals([
  "local_only",
  "syncing",
  "caught_up",
  "lagging",
  "degraded",
]);
export type ReplicaLagState = typeof ReplicaLagState.Type;

export const ReplicaLagStatus = Schema.Struct({
  threadId: ThreadId,
  targetEnvironmentId: Schema.NullOr(EnvironmentId),
  state: ReplicaLagState,
  localCompletedRunOrdinal: Schema.Int.check(Schema.isGreaterThanOrEqualTo(-1)),
  replicatedRunOrdinal: Schema.Int.check(Schema.isGreaterThanOrEqualTo(-1)),
  lagTurns: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  localEventSequence: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  replicatedEventSequence: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  lagEvents: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  localRolloutBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  replicatedRolloutBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  lagBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  lastSyncedAt: Schema.NullOr(Schema.Int),
  lastError: Schema.NullOr(Schema.String),
});
export type ReplicaLagStatus = typeof ReplicaLagStatus.Type;

export class MeshSessionReplicaError extends Schema.TaggedError<MeshSessionReplicaError>()(
  "MeshSessionReplicaError",
  {
    stage: Schema.Literals(["select", "inspect", "plan", "send", "receive", "store", "recover"]),
    reason: Schema.String,
    threadId: Schema.optional(ThreadId),
    targetEnvironmentId: Schema.optional(EnvironmentId),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `Session replica ${this.stage} failed: ${this.reason}`;
  }
}

export interface ReplicaCandidateNode {
  readonly environmentId: EnvironmentId;
  readonly role: ReplicaNodeRole;
  readonly online: boolean;
  readonly fullAccess: boolean;
  readonly hasNativeProvider: boolean;
  readonly priority: number;
  readonly isHome?: boolean;
}

export function isHomeOrNonComputeRole(role: ReplicaNodeRole): boolean {
  return role !== "compute";
}

export function isHomeEnvironment(input: {
  readonly environmentId: EnvironmentId;
  readonly role?: ReplicaNodeRole;
  readonly isHome?: boolean;
  readonly homeEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
}): boolean {
  if (input.isHome === true) return true;
  if (input.role !== undefined && isHomeOrNonComputeRole(input.role)) return true;
  if (input.homeEnvironmentIds !== undefined) {
    const homeSet =
      input.homeEnvironmentIds instanceof Set
        ? input.homeEnvironmentIds
        : new Set<EnvironmentId>(input.homeEnvironmentIds);
    if (homeSet.has(input.environmentId)) return true;
  }
  return false;
}

export function selectReplicaComputeTargets(input: {
  readonly selfEnvironmentId: EnvironmentId;
  readonly candidates: ReadonlyArray<ReplicaCandidateNode>;
  readonly homeEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
  readonly preferredNodes?: ReadonlyArray<EnvironmentId>;
  readonly replicaCount?: number;
}): ReadonlyArray<EnvironmentId> {
  const computeCandidates = input.candidates.filter(
    (candidate) =>
      candidate.hasNativeProvider &&
      !isHomeEnvironment({
        environmentId: candidate.environmentId,
        role: candidate.role,
        ...(candidate.isHome === undefined ? {} : { isHome: candidate.isHome }),
        ...(input.homeEnvironmentIds === undefined
          ? {}
          : { homeEnvironmentIds: input.homeEnvironmentIds }),
      }),
  );
  const homeSet =
    input.homeEnvironmentIds === undefined
      ? new Set<EnvironmentId>()
      : input.homeEnvironmentIds instanceof Set
        ? input.homeEnvironmentIds
        : new Set<EnvironmentId>(input.homeEnvironmentIds);
  const filteredPreferred = (input.preferredNodes ?? []).filter((id) => !homeSet.has(id));
  return selectDefaultSessionReplicas({
    selfEnvironmentId: input.selfEnvironmentId,
    candidates: computeCandidates,
    preferredNodes: filteredPreferred,
    replicaCount: input.replicaCount ?? 1,
  });
}

export function boundariesEqual(a: ReplicaBoundary, b: ReplicaBoundary): boolean {
  return (
    a.runId === b.runId && a.runOrdinal === b.runOrdinal && a.eventSequence === b.eventSequence
  );
}

export function compareBoundaries(a: ReplicaBoundary, b: ReplicaBoundary): number {
  if (a.runOrdinal !== b.runOrdinal) return a.runOrdinal - b.runOrdinal;
  if (a.eventSequence !== b.eventSequence) return a.eventSequence - b.eventSequence;
  return a.completedAt - b.completedAt;
}

export function boundaryKey(boundary: ReplicaBoundary): string {
  return `${boundary.runId}:${boundary.runOrdinal}:${boundary.eventSequence}`;
}
