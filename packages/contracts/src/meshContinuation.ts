import * as Schema from "effect/Schema";
import { EnvironmentId, ProjectId, RunId, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";
import { ModelSelection } from "./modelSelection.ts";

export const MeshContinuationNativeId = Schema.String.check(
  Schema.isPattern(/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/u),
);

export const MeshContinuationManifest = Schema.Struct({
  version: Schema.Literal(1),
  sourceEnvironmentId: EnvironmentId,
  sourceThreadId: ThreadId,
  runId: RunId,
  runOrdinal: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
  nativeThreadId: MeshContinuationNativeId,
  rolloutFile: Schema.String.check(
    Schema.isPattern(/^rollout-\d{4}-\d{2}-\d{2}T[\d-]+-[a-f0-9-]{36}\.jsonl$/u),
  ),
  title: TrimmedNonEmptyString,
  modelSelection: ModelSelection,
  git: Schema.NullOr(
    Schema.Struct({
      ref: Schema.String.check(Schema.isPattern(/^refs\/t3\/[a-z0-9_/-]+$/iu)),
      commit: Schema.String.check(Schema.isPattern(/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/u)),
      base: Schema.String.check(Schema.isPattern(/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/u)),
    }),
  ),
  nonGitWorkspace: Schema.optional(Schema.Boolean),
});
export type MeshContinuationManifest = typeof MeshContinuationManifest.Type;

export const MeshContinuationExportInput = Schema.Struct({
  threadId: ThreadId,
  directory: TrimmedNonEmptyString,
  /** Defaults to false for lightweight session-only failover (no Git workspace.bundle). */
  includeWorkspace: Schema.optional(Schema.Boolean),
});
export type MeshContinuationExportInput = typeof MeshContinuationExportInput.Type;

export const MeshContinuationRestoreInput = Schema.Struct({
  projectId: ProjectId,
  directory: TrimmedNonEmptyString,
});
export type MeshContinuationRestoreInput = typeof MeshContinuationRestoreInput.Type;

export const MeshContinuationRestoreResult = Schema.Struct({
  threadId: ThreadId,
  nativeThreadId: MeshContinuationNativeId,
});

export const MeshCheckpointBackupId = Schema.String.check(
  Schema.isPattern(/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/u),
);

export const MeshCheckpointBackupTarget = Schema.Struct({
  threadId: ThreadId,
  environmentId: Schema.NullOr(EnvironmentId),
});
export type MeshCheckpointBackupTarget = typeof MeshCheckpointBackupTarget.Type;

export const MeshCheckpointBackupConfiguration = Schema.Struct({
  environmentId: Schema.NullOr(EnvironmentId),
  sentRunId: Schema.NullOr(RunId),
  nodes: Schema.Array(
    Schema.Struct({ environmentId: EnvironmentId, label: TrimmedNonEmptyString }),
  ),
});

export const MeshCheckpointBackup = Schema.Struct({
  id: MeshCheckpointBackupId,
  sourceEnvironmentId: EnvironmentId,
  sourceThreadId: ThreadId,
  runId: RunId,
  title: TrimmedNonEmptyString,
  receivedAt: Schema.Int,
});
export type MeshCheckpointBackup = typeof MeshCheckpointBackup.Type;

export const MeshCheckpointBackupRestoreInput = Schema.Struct({
  id: MeshCheckpointBackupId,
  projectId: ProjectId,
});
export type MeshCheckpointBackupRestoreInput = typeof MeshCheckpointBackupRestoreInput.Type;

export const MeshOfflineThreadForkInput = Schema.Struct({
  originEnvironmentId: EnvironmentId,
  sourceThreadId: ThreadId,
  projectId: ProjectId,
  modelSelection: Schema.optional(ModelSelection),
  prompt: Schema.optional(TrimmedNonEmptyString),
  fenceSourceThread: Schema.optional(Schema.Boolean),
});
export type MeshOfflineThreadForkInput = typeof MeshOfflineThreadForkInput.Type;

export const MeshOfflineThreadForkResult = Schema.Struct({
  threadId: ThreadId,
  ownerEpoch: Schema.Int,
  replicatedMessageCount: Schema.Int,
});
export type MeshOfflineThreadForkResult = typeof MeshOfflineThreadForkResult.Type;

export class MeshContinuationError extends Schema.TaggedError<MeshContinuationError>()(
  "MeshContinuationError",
  { message: Schema.String },
) {}
