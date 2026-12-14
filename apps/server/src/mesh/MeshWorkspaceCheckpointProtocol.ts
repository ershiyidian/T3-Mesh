import { CheckpointRef, EnvironmentId, ScopedProjectRef } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ProjectService from "../project/ProjectService.ts";
import { WorkspaceTargetTransportError } from "../orchestration-v2/MeshWorkspaceCheckpointService.ts";

export const MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH =
  "/api/mesh/checkpoints/capture-baseline";
export const MESH_WORKSPACE_CHECKPOINT_CAPTURE_AND_DIFF_PATH =
  "/api/mesh/checkpoints/capture-and-diff";
export const MESH_WORKSPACE_CHECKPOINT_DIFF_PATH = "/api/mesh/checkpoints/diff";
export const MESH_WORKSPACE_CHECKPOINT_ROLLBACK_PATH = "/api/mesh/checkpoints/rollback";
export const MESH_WORKSPACE_CHECKPOINT_DELETE_REFS_PATH = "/api/mesh/checkpoints/delete-refs";

export const WorkspaceCheckpointFileSummarySchema = Schema.Struct({
  path: Schema.String,
  kind: Schema.Literal("modified"),
  additions: Schema.Number,
  deletions: Schema.Number,
  previousPath: Schema.optionalKey(Schema.String),
});

const ManagedCheckpointRef = CheckpointRef.check(
  Schema.isPattern(
    /^refs\/t3\/orchestration-v2\/mesh-checkpoints\/[A-Za-z0-9_-]{43}\/ordinal\/(0|[1-9][0-9]*)$/u,
  ),
);

export const WorkspaceTargetBaselineRequestSchema = Schema.Struct({
  target: ScopedProjectRef,
  checkpointRef: ManagedCheckpointRef,
});

export const WorkspaceTargetBaselineResponseSchema = Schema.Union([
  Schema.Struct({
    status: Schema.Literal("ready"),
    checkpointRef: ManagedCheckpointRef,
    created: Schema.Boolean,
  }),
  Schema.Struct({
    status: Schema.Literal("not_git"),
  }),
  Schema.Struct({
    status: Schema.Literal("offline"),
    detail: Schema.String,
  }),
  Schema.Struct({
    status: Schema.Literal("error"),
    detail: Schema.String,
  }),
]);

export const WorkspaceTargetCaptureRequestSchema = Schema.Struct({
  target: ScopedProjectRef,
  checkpointRef: ManagedCheckpointRef,
  baselineCheckpointRef: Schema.optionalKey(ManagedCheckpointRef),
});

export const WorkspaceTargetCaptureResponseSchema = Schema.Union([
  Schema.Struct({
    status: Schema.Literal("ready"),
    checkpointRef: ManagedCheckpointRef,
    baselineCheckpointRef: Schema.NullOr(ManagedCheckpointRef),
    baselineMissing: Schema.Boolean,
    files: Schema.Array(WorkspaceCheckpointFileSummarySchema),
  }),
  Schema.Struct({
    status: Schema.Literal("missing"),
    checkpointRef: ManagedCheckpointRef,
  }),
  Schema.Struct({
    status: Schema.Literal("not_git"),
  }),
  Schema.Struct({
    status: Schema.Literal("offline"),
    detail: Schema.String,
  }),
  Schema.Struct({
    status: Schema.Literal("error"),
    detail: Schema.String,
  }),
]);

export const WorkspaceTargetDiffRequestSchema = Schema.Struct({
  target: ScopedProjectRef,
  fromCheckpointRef: ManagedCheckpointRef,
  toCheckpointRef: ManagedCheckpointRef,
  ignoreWhitespace: Schema.optionalKey(Schema.Boolean),
});

export const WorkspaceTargetDiffResponseSchema = Schema.Union([
  Schema.Struct({
    status: Schema.Literal("ready"),
    patch: Schema.String,
    files: Schema.Array(WorkspaceCheckpointFileSummarySchema),
  }),
  Schema.Struct({
    status: Schema.Literal("missing"),
    detail: Schema.String,
  }),
  Schema.Struct({
    status: Schema.Literal("not_git"),
  }),
  Schema.Struct({
    status: Schema.Literal("offline"),
    detail: Schema.String,
  }),
  Schema.Struct({
    status: Schema.Literal("error"),
    detail: Schema.String,
  }),
]);

export const WorkspaceTargetRollbackRequestSchema = Schema.Struct({
  target: ScopedProjectRef,
  targetCheckpointRef: ManagedCheckpointRef,
  expectedCurrentCheckpointRef: ManagedCheckpointRef,
  staleCheckpointRefs: Schema.optionalKey(Schema.Array(ManagedCheckpointRef)),
});

export const WorkspaceTargetRollbackResponseSchema = Schema.Union([
  Schema.Struct({
    status: Schema.Literal("restored"),
  }),
  Schema.Struct({
    status: Schema.Literal("unchanged"),
  }),
  Schema.Struct({
    status: Schema.Literal("conflict"),
    conflictingPaths: Schema.Array(Schema.String),
    headChanged: Schema.Boolean,
    detail: Schema.String,
  }),
  Schema.Struct({
    status: Schema.Literal("missing"),
    detail: Schema.String,
  }),
  Schema.Struct({
    status: Schema.Literal("not_git"),
  }),
  Schema.Struct({
    status: Schema.Literal("offline"),
    detail: Schema.String,
  }),
  Schema.Struct({
    status: Schema.Literal("error"),
    detail: Schema.String,
  }),
]);

export const WorkspaceTargetDeleteRefsRequestSchema = Schema.Struct({
  target: ScopedProjectRef,
  checkpointRefs: Schema.Array(ManagedCheckpointRef),
});

export const WorkspaceTargetDeleteRefsResponseSchema = Schema.Struct({
  ok: Schema.Literal(true),
});

export const WorkspaceTargetErrorReasonSchema = Schema.Literals([
  "offline",
  "unreachable",
  "project-not-found",
  "transport-error",
]);

export const WorkspaceTargetErrorResponseSchema = Schema.Struct({
  error: Schema.String,
  reason: Schema.optionalKey(WorkspaceTargetErrorReasonSchema),
});

export const resolveLocalProjectWorkspaceCwd = Effect.fn(
  "MeshWorkspaceCheckpoint.resolveLocalProjectWorkspaceCwd",
)(function* (input: {
  readonly ownerEnvironmentId: EnvironmentId;
  readonly projectService: ProjectService.ProjectService["Service"];
  readonly target: ScopedProjectRef;
}) {
  if (input.target.environmentId !== input.ownerEnvironmentId) {
    return null;
  }
  const project = yield* input.projectService.getById(input.target.projectId).pipe(
    Effect.mapError(
      (cause) =>
        new WorkspaceTargetTransportError({
          environmentId: input.target.environmentId,
          projectId: input.target.projectId,
          reason: "transport-error",
          detail: cause.message,
          cause,
        }),
    ),
  );
  if (Option.isNone(project)) {
    return null;
  }
  return project.value.workspaceRoot;
});
