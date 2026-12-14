import {
  CheckpointRef,
  type CheckpointScopeId,
  EnvironmentId,
  type OrchestrationV2AppThread,
  ProjectId,
  type ScopedProjectRef,
} from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Hex from "effect/encoding/Hex";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import { isGitImport, parseTurnDiffFilesFromNumstat } from "../checkpointing/Diffs.ts";

const MESH_CHECKPOINT_REFS_PREFIX = "refs/t3/orchestration-v2/mesh-checkpoints";
const TARGET_CONCURRENCY = 4;

export interface WorkspaceCheckpointFileSummary {
  readonly path: string;
  readonly kind: "modified";
  readonly additions: number;
  readonly deletions: number;
  readonly previousPath?: string;
}

export class WorkspaceTargetTransportError extends Schema.TaggedError<WorkspaceTargetTransportError>()(
  "WorkspaceTargetTransportError",
  {
    environmentId: EnvironmentId,
    projectId: ProjectId,
    reason: Schema.Literals(["offline", "unreachable", "project-not-found", "transport-error"]),
    detail: Schema.optional(Schema.String),
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export interface WorkspaceTargetBaselineInput {
  readonly target: ScopedProjectRef;
  readonly checkpointRef: CheckpointRef;
}

export type WorkspaceTargetBaselineResult =
  | {
      readonly status: "ready";
      readonly checkpointRef: CheckpointRef;
      readonly created: boolean;
    }
  | { readonly status: "not_git" }
  | { readonly status: "offline"; readonly detail: string }
  | { readonly status: "error"; readonly detail: string };

export interface WorkspaceTargetCaptureInput {
  readonly target: ScopedProjectRef;
  readonly checkpointRef: CheckpointRef;
  readonly baselineCheckpointRef?: CheckpointRef;
}

export type WorkspaceTargetCaptureResult =
  | {
      readonly status: "ready";
      readonly checkpointRef: CheckpointRef;
      readonly baselineCheckpointRef: CheckpointRef | null;
      readonly baselineMissing: boolean;
      readonly files: ReadonlyArray<WorkspaceCheckpointFileSummary>;
    }
  | { readonly status: "missing"; readonly checkpointRef: CheckpointRef }
  | { readonly status: "not_git" }
  | { readonly status: "offline"; readonly detail: string }
  | { readonly status: "error"; readonly detail: string };

export interface WorkspaceTargetDiffInput {
  readonly target: ScopedProjectRef;
  readonly fromCheckpointRef: CheckpointRef;
  readonly toCheckpointRef: CheckpointRef;
  readonly ignoreWhitespace?: boolean;
}

export type WorkspaceTargetDiffResult =
  | {
      readonly status: "ready";
      readonly patch: string;
      readonly files: ReadonlyArray<WorkspaceCheckpointFileSummary>;
    }
  | { readonly status: "missing"; readonly detail: string }
  | { readonly status: "not_git" }
  | { readonly status: "offline"; readonly detail: string }
  | { readonly status: "error"; readonly detail: string };

export interface WorkspaceTargetRollbackInput {
  readonly target: ScopedProjectRef;
  readonly targetCheckpointRef: CheckpointRef;
  readonly expectedCurrentCheckpointRef: CheckpointRef;
  readonly staleCheckpointRefs?: ReadonlyArray<CheckpointRef>;
}

export type WorkspaceTargetRollbackResult =
  | { readonly status: "restored" }
  | { readonly status: "unchanged" }
  | {
      readonly status: "conflict";
      readonly conflictingPaths: ReadonlyArray<string>;
      readonly headChanged: boolean;
      readonly detail: string;
    }
  | { readonly status: "missing"; readonly detail: string }
  | { readonly status: "not_git" }
  | { readonly status: "offline"; readonly detail: string }
  | { readonly status: "error"; readonly detail: string };

export interface WorkspaceTargetDeleteRefsInput {
  readonly target: ScopedProjectRef;
  readonly checkpointRefs: ReadonlyArray<CheckpointRef>;
}

export interface MeshWorkspaceCheckpointTransportShape {
  readonly ownerEnvironmentId: EnvironmentId;
  readonly captureBaseline: (
    input: WorkspaceTargetBaselineInput,
  ) => Effect.Effect<WorkspaceTargetBaselineResult, WorkspaceTargetTransportError>;
  readonly captureAndDiff: (
    input: WorkspaceTargetCaptureInput,
  ) => Effect.Effect<WorkspaceTargetCaptureResult, WorkspaceTargetTransportError>;
  readonly diff: (
    input: WorkspaceTargetDiffInput,
  ) => Effect.Effect<WorkspaceTargetDiffResult, WorkspaceTargetTransportError>;
  readonly rollback: (
    input: WorkspaceTargetRollbackInput,
  ) => Effect.Effect<WorkspaceTargetRollbackResult, WorkspaceTargetTransportError>;
  readonly deleteRefs: (
    input: WorkspaceTargetDeleteRefsInput,
  ) => Effect.Effect<void, WorkspaceTargetTransportError>;
}

export class MeshWorkspaceCheckpointTransport extends Context.Service<
  MeshWorkspaceCheckpointTransport,
  MeshWorkspaceCheckpointTransportShape
>()("t3/orchestration-v2/MeshWorkspaceCheckpointService/MeshWorkspaceCheckpointTransport") {}

export type WorkspaceBatchOutcome = "succeeded" | "partial" | "failed";

export interface WorkspaceBaselineEntry {
  readonly target: ScopedProjectRef;
  readonly result: WorkspaceTargetBaselineResult;
}

export interface WorkspaceBaselineBatchResult {
  readonly scopeId: CheckpointScopeId;
  readonly ordinalWithinScope: number;
  readonly outcome: WorkspaceBatchOutcome;
  readonly targets: ReadonlyArray<WorkspaceBaselineEntry>;
}

export interface WorkspaceCaptureEntry {
  readonly target: ScopedProjectRef;
  readonly result: WorkspaceTargetCaptureResult;
}

export interface WorkspaceCaptureBatchResult {
  readonly scopeId: CheckpointScopeId;
  readonly ordinalWithinScope: number;
  readonly baselineOrdinalWithinScope: number;
  readonly outcome: WorkspaceBatchOutcome;
  readonly targets: ReadonlyArray<WorkspaceCaptureEntry>;
}

export interface WorkspaceDiffEntry {
  readonly target: ScopedProjectRef;
  readonly result: WorkspaceTargetDiffResult;
}

export interface WorkspaceDiffBatchResult {
  readonly scopeId: CheckpointScopeId;
  readonly fromOrdinal: number;
  readonly toOrdinal: number;
  readonly outcome: WorkspaceBatchOutcome;
  readonly targets: ReadonlyArray<WorkspaceDiffEntry>;
}

export interface WorkspaceRollbackEntry {
  readonly target: ScopedProjectRef;
  readonly result: WorkspaceTargetRollbackResult;
}

export interface WorkspaceRollbackBatchResult {
  readonly scopeId: CheckpointScopeId;
  readonly targetOrdinal: number;
  readonly expectedCurrentOrdinal: number;
  readonly outcome: WorkspaceBatchOutcome;
  readonly targets: ReadonlyArray<WorkspaceRollbackEntry>;
}

export interface MeshWorkspaceCheckpointServiceShape {
  readonly ownerEnvironmentId: EnvironmentId;
  readonly captureBaselines: (input: {
    readonly scopeId: CheckpointScopeId;
    readonly ordinalWithinScope: number;
    readonly targets: ReadonlyArray<ScopedProjectRef>;
  }) => Effect.Effect<WorkspaceBaselineBatchResult>;
  readonly captureTurn: (input: {
    readonly scopeId: CheckpointScopeId;
    readonly ordinalWithinScope: number;
    readonly baselineOrdinalWithinScope: number;
    readonly targets: ReadonlyArray<ScopedProjectRef>;
    readonly forceMissing?: boolean;
  }) => Effect.Effect<WorkspaceCaptureBatchResult>;
  readonly diffWorkspaces: (input: {
    readonly scopeId: CheckpointScopeId;
    readonly fromOrdinal: number;
    readonly toOrdinal: number;
    readonly targets: ReadonlyArray<ScopedProjectRef>;
    readonly ignoreWhitespace?: boolean;
  }) => Effect.Effect<WorkspaceDiffBatchResult>;
  readonly rollbackWorkspaces: (input: {
    readonly scopeId: CheckpointScopeId;
    readonly targetOrdinal: number;
    readonly expectedCurrentOrdinal: number;
    readonly targets: ReadonlyArray<ScopedProjectRef>;
    readonly staleOrdinals?: ReadonlyArray<number>;
  }) => Effect.Effect<WorkspaceRollbackBatchResult>;
  readonly getRecordedBaseline: (input: {
    readonly scopeId: CheckpointScopeId;
    readonly ordinalWithinScope: number;
  }) => Effect.Effect<WorkspaceBaselineBatchResult | undefined>;
  readonly getRecordedTurn: (input: {
    readonly scopeId: CheckpointScopeId;
    readonly ordinalWithinScope: number;
  }) => Effect.Effect<WorkspaceCaptureBatchResult | undefined>;
  readonly getRecordedRollback: (input: {
    readonly scopeId: CheckpointScopeId;
    readonly targetOrdinal: number;
  }) => Effect.Effect<WorkspaceRollbackBatchResult | undefined>;
  readonly listScopeRecords: (scopeId: CheckpointScopeId) => Effect.Effect<{
    readonly baselines: ReadonlyArray<WorkspaceBaselineBatchResult>;
    readonly captures: ReadonlyArray<WorkspaceCaptureBatchResult>;
  }>;
}

export class MeshWorkspaceCheckpointService extends Context.Service<
  MeshWorkspaceCheckpointService,
  MeshWorkspaceCheckpointServiceShape
>()("t3/orchestration-v2/MeshWorkspaceCheckpointService") {}

export function scopedProjectKey(ref: ScopedProjectRef): string {
  return `${ref.environmentId}\0${ref.projectId}`;
}

export function dedupeWorkspaceTargets(
  targets: ReadonlyArray<ScopedProjectRef>,
): ReadonlyArray<ScopedProjectRef> {
  const seen = new Set<string>();
  const unique: Array<ScopedProjectRef> = [];
  for (const target of targets) {
    const key = scopedProjectKey(target);
    if (seen.has(key)) continue;
    seen.add(key);
    unique.push(target);
  }
  return unique;
}

export function isHomeWorkspaceTarget(
  target: ScopedProjectRef,
  thread: Pick<OrchestrationV2AppThread, "projectId">,
  ownerEnvironmentId: EnvironmentId,
): boolean {
  return target.environmentId === ownerEnvironmentId && target.projectId === thread.projectId;
}

export function resolveThreadWorkspaceTargets(
  thread: Pick<OrchestrationV2AppThread, "projectId" | "primaryWorkspace" | "additionalWorkspaces">,
  ownerEnvironmentId: EnvironmentId,
): ReadonlyArray<ScopedProjectRef> {
  const home: ScopedProjectRef = {
    environmentId: ownerEnvironmentId,
    projectId: thread.projectId,
  };
  const primary = thread.primaryWorkspace ?? home;
  const selected = thread.additionalWorkspaces ?? [];
  return dedupeWorkspaceTargets([primary, home, ...selected]);
}

export function resolveSecondaryWorkspaceTargets(
  thread: Pick<OrchestrationV2AppThread, "projectId" | "primaryWorkspace" | "additionalWorkspaces">,
  ownerEnvironmentId: EnvironmentId,
): ReadonlyArray<ScopedProjectRef> {
  return resolveThreadWorkspaceTargets(thread, ownerEnvironmentId).filter(
    (target) => !isHomeWorkspaceTarget(target, thread, ownerEnvironmentId),
  );
}

function normalizeScopeFsPath(value: string): string {
  const normalized = value.replace(/\\/g, "/").replace(/\/+$/, "");
  return /^[a-zA-Z]:\//.test(normalized) ? normalized.toLowerCase() : normalized;
}

export function isLocalScopeCwd(input: {
  readonly scopeCwd: string;
  readonly localHomeWorkspaceRoot: string | null;
  readonly worktreePath: string | null;
  readonly primaryWorkspace: ScopedProjectRef | null | undefined;
  readonly ownerEnvironmentId: EnvironmentId;
}): boolean {
  const hasRemotePrimary =
    input.primaryWorkspace != null &&
    input.primaryWorkspace.environmentId !== input.ownerEnvironmentId;
  if (!hasRemotePrimary) {
    return true;
  }
  const target = normalizeScopeFsPath(input.scopeCwd);
  if (
    input.localHomeWorkspaceRoot !== null &&
    normalizeScopeFsPath(input.localHomeWorkspaceRoot) === target
  ) {
    return true;
  }
  if (input.worktreePath !== null && normalizeScopeFsPath(input.worktreePath) === target) {
    return true;
  }
  return false;
}

export const captureThreadWorkspaceBaselines = Effect.fn(
  "MeshWorkspaceCheckpoint.captureThreadWorkspaceBaselines",
)(function* (input: {
  readonly thread: Pick<
    OrchestrationV2AppThread,
    "projectId" | "primaryWorkspace" | "additionalWorkspaces"
  >;
  readonly scopeId: CheckpointScopeId;
  readonly ordinalWithinScope: number;
}) {
  const service = yield* Effect.serviceOption(MeshWorkspaceCheckpointService);
  if (Option.isNone(service)) return null;
  const secondary = resolveSecondaryWorkspaceTargets(
    input.thread,
    service.value.ownerEnvironmentId,
  );
  if (secondary.length === 0) return null;
  const targets = resolveThreadWorkspaceTargets(input.thread, service.value.ownerEnvironmentId);
  return yield* service.value.captureBaselines({
    scopeId: input.scopeId,
    ordinalWithinScope: input.ordinalWithinScope,
    targets,
  });
});

export const meshCheckpointRefForTarget = Effect.fn("MeshWorkspaceCheckpoint.refForTarget")(
  function* (input: {
    readonly scopeId: CheckpointScopeId;
    readonly target: ScopedProjectRef;
    readonly ordinalWithinScope: number;
  }) {
    const digest = yield* Digest.Digest;
    const raw = `${input.scopeId}\0${input.target.environmentId}\0${input.target.projectId}`;
    const hash = yield* digest
      .digest(Digest.sha256, new TextEncoder().encode(raw))
      .pipe(Effect.orDie);
    const key = Hex.encode(hash).slice(0, 32);
    return CheckpointRef.make(
      `${MESH_CHECKPOINT_REFS_PREFIX}/${Base64Url.encode(key)}/ordinal/${input.ordinalWithinScope}`,
    );
  },
);

function summarizeOutcome<T>(
  items: ReadonlyArray<T>,
  isSuccess: (item: T) => boolean,
): WorkspaceBatchOutcome {
  if (items.length === 0) return "succeeded";
  let succeeded = 0;
  for (const item of items) {
    if (isSuccess(item)) succeeded += 1;
  }
  if (succeeded === items.length) return "succeeded";
  if (succeeded === 0) return "failed";
  return "partial";
}

function mapTransportError(error: WorkspaceTargetTransportError): {
  readonly status: "offline" | "error";
  readonly detail: string;
} {
  const detail = error.detail ?? (error.cause === undefined ? error.reason : String(error.cause));
  if (
    error.reason === "offline" ||
    error.reason === "unreachable" ||
    error.reason === "project-not-found"
  ) {
    return { status: "offline", detail };
  }
  return { status: "error", detail };
}

function toFileSummaries(
  numstat: string,
  authoredPaths: ReadonlySet<string> | null,
): ReadonlyArray<WorkspaceCheckpointFileSummary> {
  return parseTurnDiffFilesFromNumstat(numstat)
    .filter((file) => !isGitImport(file, authoredPaths))
    .map((file) => ({
      path: file.path,
      kind: "modified" as const,
      additions: file.additions,
      deletions: file.deletions,
      ...(file.previousPath === undefined ? {} : { previousPath: file.previousPath }),
    }));
}

export const makeLocalWorkspaceCheckpointTarget = Effect.fn(
  "MeshWorkspaceCheckpoint.makeLocalTarget",
)(function* (input: {
  readonly ownerEnvironmentId: EnvironmentId;
  readonly resolveCwd: (
    ref: ScopedProjectRef,
  ) => Effect.Effect<string | null, WorkspaceTargetTransportError>;
}) {
  const checkpointStore = yield* CheckpointStore.CheckpointStore;
  const fileSystem = yield* FileSystem.FileSystem;
  const locks = yield* KeyedLock.make<string>();
  const probeSequence = yield* Ref.make(0);

  const resolveAccessibleCwd = Effect.fn("MeshWorkspaceCheckpoint.resolveAccessibleCwd")(function* (
    target: ScopedProjectRef,
  ) {
    const cwd = yield* input.resolveCwd(target);
    if (cwd === null) {
      return {
        available: false as const,
        detail: `Workspace ${target.environmentId}/${target.projectId} is not mounted on this node.`,
      };
    }
    const exists = yield* fileSystem.exists(cwd).pipe(Effect.orElseSucceed(() => false));
    if (!exists) {
      return {
        available: false as const,
        detail: `Workspace directory is unavailable on disk: ${cwd}`,
      };
    }
    return { available: true as const, cwd };
  });

  const probeGit = Effect.fn("MeshWorkspaceCheckpoint.probeGit")(function* (cwd: string) {
    return yield* checkpointStore.isGitRepository(cwd).pipe(
      Effect.map((isRepo) =>
        isRepo ? ({ kind: "git" as const } as const) : ({ kind: "not_git" as const } as const),
      ),
      Effect.catch((cause) =>
        Effect.succeed({ kind: "error" as const, detail: String(cause) } as const),
      ),
    );
  });

  const captureBaseline: MeshWorkspaceCheckpointTransportShape["captureBaseline"] = Effect.fn(
    "MeshWorkspaceCheckpointTarget.captureBaseline",
  )(function* (request) {
    const resolved = yield* resolveAccessibleCwd(request.target);
    if (!resolved.available) {
      return { status: "offline", detail: resolved.detail };
    }
    return yield* locks.withLock(
      resolved.cwd,
      Effect.gen(function* () {
        const repo = yield* probeGit(resolved.cwd);
        if (repo.kind === "not_git") return { status: "not_git" as const };
        if (repo.kind === "error") return { status: "error" as const, detail: repo.detail };

        const exists = yield* checkpointStore
          .hasCheckpointRef({ cwd: resolved.cwd, checkpointRef: request.checkpointRef })
          .pipe(
            Effect.map((value) => ({ ok: true as const, value })),
            Effect.catch((cause) => Effect.succeed({ ok: false as const, detail: String(cause) })),
          );
        if (!exists.ok) return { status: "error" as const, detail: exists.detail };
        if (exists.value) {
          return {
            status: "ready" as const,
            checkpointRef: request.checkpointRef,
            created: false,
          };
        }

        const captured = yield* checkpointStore
          .captureCheckpoint({ cwd: resolved.cwd, checkpointRef: request.checkpointRef })
          .pipe(
            Effect.as({ ok: true as const }),
            Effect.catch((cause) => Effect.succeed({ ok: false as const, detail: String(cause) })),
          );
        if (!captured.ok) return { status: "error" as const, detail: captured.detail };
        return {
          status: "ready" as const,
          checkpointRef: request.checkpointRef,
          created: true,
        };
      }),
    );
  });

  const captureAndDiff: MeshWorkspaceCheckpointTransportShape["captureAndDiff"] = Effect.fn(
    "MeshWorkspaceCheckpointTarget.captureAndDiff",
  )(function* (request) {
    const resolved = yield* resolveAccessibleCwd(request.target);
    if (!resolved.available) {
      return { status: "offline", detail: resolved.detail };
    }
    return yield* locks.withLock(
      resolved.cwd,
      Effect.gen(function* () {
        const repo = yield* probeGit(resolved.cwd);
        if (repo.kind === "not_git") return { status: "not_git" as const };
        if (repo.kind === "error") return { status: "error" as const, detail: repo.detail };

        const captured = yield* checkpointStore
          .captureCheckpoint({
            cwd: resolved.cwd,
            checkpointRef: request.checkpointRef,
            ...(request.baselineCheckpointRef === undefined
              ? {}
              : { previousCheckpointRef: request.baselineCheckpointRef }),
          })
          .pipe(
            Effect.as({ ok: true as const }),
            Effect.catch((cause) => Effect.succeed({ ok: false as const, detail: String(cause) })),
          );
        if (!captured.ok) return { status: "error" as const, detail: captured.detail };

        if (request.baselineCheckpointRef === undefined) {
          return {
            status: "ready" as const,
            checkpointRef: request.checkpointRef,
            baselineCheckpointRef: null,
            baselineMissing: true,
            files: [],
          };
        }

        const baselineExists = yield* checkpointStore
          .hasCheckpointRef({
            cwd: resolved.cwd,
            checkpointRef: request.baselineCheckpointRef,
          })
          .pipe(Effect.orElseSucceed(() => false));
        if (!baselineExists) {
          return {
            status: "ready" as const,
            checkpointRef: request.checkpointRef,
            baselineCheckpointRef: request.baselineCheckpointRef,
            baselineMissing: true,
            files: [],
          };
        }

        const refs = {
          cwd: resolved.cwd,
          fromCheckpointRef: request.baselineCheckpointRef,
          toCheckpointRef: request.checkpointRef,
        };
        const diffResult = yield* Effect.all([
          checkpointStore.diffCheckpoints({
            ...refs,
            fallbackFromToHead: false,
            ignoreWhitespace: false,
            format: "numstat",
          }),
          checkpointStore.listAuthoredPaths(refs).pipe(Effect.orElseSucceed(() => null)),
        ]).pipe(
          Effect.map(([numstat, authoredPaths]) => ({
            ok: true as const,
            files: toFileSummaries(numstat, authoredPaths),
          })),
          Effect.catch((cause) => Effect.succeed({ ok: false as const, detail: String(cause) })),
        );
        if (!diffResult.ok) return { status: "error" as const, detail: diffResult.detail };

        return {
          status: "ready" as const,
          checkpointRef: request.checkpointRef,
          baselineCheckpointRef: request.baselineCheckpointRef,
          baselineMissing: false,
          files: diffResult.files,
        };
      }),
    );
  });

  const diff: MeshWorkspaceCheckpointTransportShape["diff"] = Effect.fn(
    "MeshWorkspaceCheckpointTarget.diff",
  )(function* (request) {
    const resolved = yield* resolveAccessibleCwd(request.target);
    if (!resolved.available) {
      return { status: "offline", detail: resolved.detail };
    }
    return yield* locks.withLock(
      resolved.cwd,
      Effect.gen(function* () {
        const repo = yield* probeGit(resolved.cwd);
        if (repo.kind === "not_git") return { status: "not_git" as const };
        if (repo.kind === "error") return { status: "error" as const, detail: repo.detail };

        const [fromExists, toExists] = yield* Effect.all([
          checkpointStore
            .hasCheckpointRef({ cwd: resolved.cwd, checkpointRef: request.fromCheckpointRef })
            .pipe(Effect.orElseSucceed(() => false)),
          checkpointStore
            .hasCheckpointRef({ cwd: resolved.cwd, checkpointRef: request.toCheckpointRef })
            .pipe(Effect.orElseSucceed(() => false)),
        ]);
        if (!fromExists || !toExists) {
          return {
            status: "missing" as const,
            detail: !fromExists
              ? "Baseline checkpoint ref is missing."
              : "Target checkpoint ref is missing.",
          };
        }

        const refs = {
          cwd: resolved.cwd,
          fromCheckpointRef: request.fromCheckpointRef,
          toCheckpointRef: request.toCheckpointRef,
        };
        const ignoreWhitespace = request.ignoreWhitespace ?? false;
        const result = yield* Effect.all([
          checkpointStore.diffCheckpoints({
            ...refs,
            fallbackFromToHead: false,
            ignoreWhitespace,
            format: "numstat",
          }),
          checkpointStore.listAuthoredPaths(refs).pipe(Effect.orElseSucceed(() => null)),
        ]).pipe(
          Effect.flatMap(([numstat, authoredPaths]) => {
            const files = toFileSummaries(numstat, authoredPaths);
            if (files.length === 0) {
              return Effect.succeed({ ok: true as const, patch: "", files });
            }
            const filePaths = files.flatMap((file) =>
              file.previousPath === undefined ? [file.path] : [file.previousPath, file.path],
            );
            return checkpointStore
              .diffCheckpoints({
                ...refs,
                fallbackFromToHead: false,
                ignoreWhitespace,
                format: "patch",
                filePaths,
              })
              .pipe(Effect.map((patch) => ({ ok: true as const, patch, files })));
          }),
          Effect.catch((cause) => Effect.succeed({ ok: false as const, detail: String(cause) })),
        );
        if (!result.ok) return { status: "error" as const, detail: result.detail };

        return {
          status: "ready" as const,
          patch: result.patch,
          files: result.files,
        };
      }),
    );
  });

  const rollback: MeshWorkspaceCheckpointTransportShape["rollback"] = Effect.fn(
    "MeshWorkspaceCheckpointTarget.rollback",
  )(function* (request) {
    const resolved = yield* resolveAccessibleCwd(request.target);
    if (!resolved.available) {
      return { status: "offline", detail: resolved.detail };
    }
    return yield* locks.withLock(
      resolved.cwd,
      Effect.gen(function* () {
        const repo = yield* probeGit(resolved.cwd);
        if (repo.kind === "not_git") return { status: "not_git" as const };
        if (repo.kind === "error") return { status: "error" as const, detail: repo.detail };

        const [targetExists, expectedExists] = yield* Effect.all([
          checkpointStore
            .hasCheckpointRef({ cwd: resolved.cwd, checkpointRef: request.targetCheckpointRef })
            .pipe(Effect.orElseSucceed(() => false)),
          checkpointStore
            .hasCheckpointRef({
              cwd: resolved.cwd,
              checkpointRef: request.expectedCurrentCheckpointRef,
            })
            .pipe(Effect.orElseSucceed(() => false)),
        ]);
        if (!targetExists) {
          return {
            status: "missing" as const,
            detail: "Target rollback checkpoint ref is missing.",
          };
        }
        if (!expectedExists) {
          return {
            status: "conflict" as const,
            conflictingPaths: [],
            headChanged: false,
            detail: "Expected current checkpoint ref is missing; refusing to overwrite workspace.",
          };
        }

        const turnCheck =
          request.targetCheckpointRef === request.expectedCurrentCheckpointRef
            ? { ok: true as const, changed: false }
            : yield* Effect.all([
                checkpointStore.diffCheckpoints({
                  cwd: resolved.cwd,
                  fromCheckpointRef: request.targetCheckpointRef,
                  toCheckpointRef: request.expectedCurrentCheckpointRef,
                  fallbackFromToHead: false,
                  ignoreWhitespace: false,
                  format: "numstat",
                }),
                checkpointStore.listAuthoredPaths({
                  cwd: resolved.cwd,
                  fromCheckpointRef: request.targetCheckpointRef,
                  toCheckpointRef: request.expectedCurrentCheckpointRef,
                }),
              ]).pipe(
                Effect.map(([numstat, authored]) => ({
                  ok: true as const,
                  changed: parseTurnDiffFilesFromNumstat(numstat).length > 0 || authored !== null,
                })),
                Effect.catch((cause) =>
                  Effect.succeed({ ok: false as const, detail: String(cause) }),
                ),
              );
        if (!turnCheck.ok) return { status: "error" as const, detail: turnCheck.detail };
        if (!turnCheck.changed) {
          if (request.staleCheckpointRefs && request.staleCheckpointRefs.length > 0) {
            yield* checkpointStore
              .deleteCheckpointRefs({
                cwd: resolved.cwd,
                checkpointRefs: request.staleCheckpointRefs,
              })
              .pipe(Effect.ignore);
          }
          return { status: "unchanged" as const };
        }

        const seq = yield* Ref.updateAndGet(probeSequence, (current) => current + 1);
        const probeRef = CheckpointRef.make(`${MESH_CHECKPOINT_REFS_PREFIX}/probe/${seq}`);
        const driftCheck = yield* Effect.gen(function* () {
          yield* checkpointStore.captureCheckpoint({
            cwd: resolved.cwd,
            checkpointRef: probeRef,
          });
          const [driftNumstat, driftAuthored] = yield* Effect.all([
            checkpointStore.diffCheckpoints({
              cwd: resolved.cwd,
              fromCheckpointRef: request.expectedCurrentCheckpointRef,
              toCheckpointRef: probeRef,
              fallbackFromToHead: false,
              ignoreWhitespace: false,
              format: "numstat",
            }),
            checkpointStore.listAuthoredPaths({
              cwd: resolved.cwd,
              fromCheckpointRef: request.expectedCurrentCheckpointRef,
              toCheckpointRef: probeRef,
            }),
          ]);
          const driftFiles = parseTurnDiffFilesFromNumstat(driftNumstat);
          const conflictingPaths = driftFiles.map((file) => file.path);
          const headChanged = driftAuthored !== null;
          return { ok: true as const, conflictingPaths, headChanged };
        }).pipe(
          Effect.catch((cause) => Effect.succeed({ ok: false as const, detail: String(cause) })),
          Effect.ensuring(
            checkpointStore
              .deleteCheckpointRefs({ cwd: resolved.cwd, checkpointRefs: [probeRef] })
              .pipe(Effect.ignore),
          ),
        );
        if (!driftCheck.ok) return { status: "error" as const, detail: driftCheck.detail };
        if (driftCheck.conflictingPaths.length > 0 || driftCheck.headChanged) {
          return {
            status: "conflict" as const,
            conflictingPaths: driftCheck.conflictingPaths,
            headChanged: driftCheck.headChanged,
            detail: driftCheck.headChanged
              ? "External Git HEAD or file modifications detected; refusing to overwrite workspace."
              : `External concurrent modifications detected in ${driftCheck.conflictingPaths.length} file(s); refusing to overwrite workspace.`,
          };
        }

        const restored = yield* checkpointStore
          .restoreCheckpoint({
            cwd: resolved.cwd,
            checkpointRef: request.targetCheckpointRef,
            fallbackToHead: false,
          })
          .pipe(
            Effect.map((ok) => ({ ok: true as const, restored: ok })),
            Effect.catch((cause) => Effect.succeed({ ok: false as const, detail: String(cause) })),
          );
        if (!restored.ok) return { status: "error" as const, detail: restored.detail };
        if (!restored.restored) {
          return { status: "missing" as const, detail: "Target checkpoint ref is unavailable." };
        }
        if (request.staleCheckpointRefs && request.staleCheckpointRefs.length > 0) {
          yield* checkpointStore
            .deleteCheckpointRefs({
              cwd: resolved.cwd,
              checkpointRefs: request.staleCheckpointRefs,
            })
            .pipe(Effect.ignore);
        }
        return { status: "restored" as const };
      }),
    );
  });

  const deleteRefs: MeshWorkspaceCheckpointTransportShape["deleteRefs"] = Effect.fn(
    "MeshWorkspaceCheckpointTarget.deleteRefs",
  )(function* (request) {
    const resolved = yield* resolveAccessibleCwd(request.target);
    if (!resolved.available) {
      return yield* new WorkspaceTargetTransportError({
        environmentId: request.target.environmentId,
        projectId: request.target.projectId,
        reason: "offline",
        detail: resolved.detail,
      });
    }
    yield* locks.withLock(
      resolved.cwd,
      checkpointStore
        .deleteCheckpointRefs({ cwd: resolved.cwd, checkpointRefs: request.checkpointRefs })
        .pipe(
          Effect.mapError(
            (cause) =>
              new WorkspaceTargetTransportError({
                environmentId: request.target.environmentId,
                projectId: request.target.projectId,
                reason: "transport-error",
                detail: String(cause),
                cause,
              }),
          ),
        ),
    );
  });

  return {
    ownerEnvironmentId: input.ownerEnvironmentId,
    captureBaseline,
    captureAndDiff,
    diff,
    rollback,
    deleteRefs,
  } satisfies MeshWorkspaceCheckpointTransportShape;
});

export const layer: Layer.Layer<
  MeshWorkspaceCheckpointService,
  never,
  MeshWorkspaceCheckpointTransport | Digest.Digest | SqlClient.SqlClient
> = Layer.effect(
  MeshWorkspaceCheckpointService,
  Effect.gen(function* () {
    const transport = yield* MeshWorkspaceCheckpointTransport;
    const digest = yield* Digest.Digest;
    const sql = yield* SqlClient.SqlClient;
    yield* sql`CREATE TABLE IF NOT EXISTS mesh_workspace_checkpoints (
      scope_id TEXT NOT NULL, ordinal INTEGER NOT NULL, kind TEXT NOT NULL,
      payload TEXT NOT NULL, PRIMARY KEY(scope_id, ordinal, kind)
    )`.pipe(Effect.orDie);
    const save = (
      kind: "baseline" | "turn" | "rollback",
      scopeId: CheckpointScopeId,
      ordinal: number,
      batch:
        | WorkspaceBaselineBatchResult
        | WorkspaceCaptureBatchResult
        | WorkspaceRollbackBatchResult,
    ) =>
      sql`INSERT INTO mesh_workspace_checkpoints(scope_id,ordinal,kind,payload)
        VALUES(${scopeId},${ordinal},${kind},${JSON.stringify(batch)})
        ON CONFLICT(scope_id,ordinal,kind) DO UPDATE SET payload=excluded.payload`.pipe(
        Effect.orDie,
      );
    const read = <
      A extends
        | WorkspaceBaselineBatchResult
        | WorkspaceCaptureBatchResult
        | WorkspaceRollbackBatchResult,
    >(
      kind: "baseline" | "turn" | "rollback",
      scopeId: CheckpointScopeId,
      ordinal?: number,
    ) =>
      sql<{
        payload: string;
      }>`SELECT payload FROM mesh_workspace_checkpoints WHERE scope_id=${scopeId} AND kind=${kind}
        ${ordinal === undefined ? sql`` : sql`AND ordinal=${ordinal}`} ORDER BY ordinal`.pipe(
        Effect.map((rows) => rows.map((row) => JSON.parse(row.payload) as A)),
        Effect.orDie,
      );
    const refFor = (
      scopeId: CheckpointScopeId,
      target: ScopedProjectRef,
      ordinalWithinScope: number,
    ) =>
      meshCheckpointRefForTarget({ scopeId, target, ordinalWithinScope }).pipe(
        Effect.provideService(Digest.Digest, digest),
      );

    const captureBaselines: MeshWorkspaceCheckpointServiceShape["captureBaselines"] = Effect.fn(
      "MeshWorkspaceCheckpointService.captureBaselines",
    )(function* (input) {
      const uniqueTargets = dedupeWorkspaceTargets(input.targets);
      const entries = yield* Effect.forEach(
        uniqueTargets,
        (target) =>
          Effect.gen(function* () {
            const checkpointRef = yield* refFor(input.scopeId, target, input.ordinalWithinScope);
            const result = yield* transport
              .captureBaseline({ target, checkpointRef })
              .pipe(Effect.catch((error) => Effect.succeed(mapTransportError(error))));
            return { target, result } satisfies WorkspaceBaselineEntry;
          }),
        { concurrency: TARGET_CONCURRENCY },
      );
      const batch: WorkspaceBaselineBatchResult = {
        scopeId: input.scopeId,
        ordinalWithinScope: input.ordinalWithinScope,
        outcome: summarizeOutcome(entries, (entry) => entry.result.status === "ready"),
        targets: entries,
      };
      yield* save("baseline", batch.scopeId, batch.ordinalWithinScope, batch);
      return batch;
    });

    const captureTurn: MeshWorkspaceCheckpointServiceShape["captureTurn"] = Effect.fn(
      "MeshWorkspaceCheckpointService.captureTurn",
    )(function* (input) {
      const uniqueTargets = dedupeWorkspaceTargets(input.targets);
      const entries = yield* Effect.forEach(
        uniqueTargets,
        (target) =>
          Effect.gen(function* () {
            const checkpointRef = yield* refFor(input.scopeId, target, input.ordinalWithinScope);
            if (input.forceMissing === true) {
              return {
                target,
                result: { status: "missing" as const, checkpointRef },
              } satisfies WorkspaceCaptureEntry;
            }
            const baselineCheckpointRef = yield* refFor(
              input.scopeId,
              target,
              input.baselineOrdinalWithinScope,
            );
            const result = yield* transport
              .captureAndDiff({ target, checkpointRef, baselineCheckpointRef })
              .pipe(Effect.catch((error) => Effect.succeed(mapTransportError(error))));
            return { target, result } satisfies WorkspaceCaptureEntry;
          }),
        { concurrency: TARGET_CONCURRENCY },
      );
      const batch: WorkspaceCaptureBatchResult = {
        scopeId: input.scopeId,
        ordinalWithinScope: input.ordinalWithinScope,
        baselineOrdinalWithinScope: input.baselineOrdinalWithinScope,
        outcome: summarizeOutcome(entries, (entry) =>
          input.forceMissing === true
            ? entry.result.status === "missing"
            : entry.result.status === "ready",
        ),
        targets: entries,
      };
      yield* save("turn", batch.scopeId, batch.ordinalWithinScope, batch);
      return batch;
    });

    const diffWorkspaces: MeshWorkspaceCheckpointServiceShape["diffWorkspaces"] = Effect.fn(
      "MeshWorkspaceCheckpointService.diffWorkspaces",
    )(function* (input) {
      const uniqueTargets = dedupeWorkspaceTargets(input.targets);
      const entries = yield* Effect.forEach(
        uniqueTargets,
        (target) =>
          Effect.gen(function* () {
            const fromCheckpointRef = yield* refFor(input.scopeId, target, input.fromOrdinal);
            const toCheckpointRef = yield* refFor(input.scopeId, target, input.toOrdinal);
            const result = yield* transport
              .diff({
                target,
                fromCheckpointRef,
                toCheckpointRef,
                ...(input.ignoreWhitespace === undefined
                  ? {}
                  : { ignoreWhitespace: input.ignoreWhitespace }),
              })
              .pipe(Effect.catch((error) => Effect.succeed(mapTransportError(error))));
            return { target, result } satisfies WorkspaceDiffEntry;
          }),
        { concurrency: TARGET_CONCURRENCY },
      );
      return {
        scopeId: input.scopeId,
        fromOrdinal: input.fromOrdinal,
        toOrdinal: input.toOrdinal,
        outcome: summarizeOutcome(entries, (entry) => entry.result.status === "ready"),
        targets: entries,
      } satisfies WorkspaceDiffBatchResult;
    });

    const rollbackWorkspaces: MeshWorkspaceCheckpointServiceShape["rollbackWorkspaces"] = Effect.fn(
      "MeshWorkspaceCheckpointService.rollbackWorkspaces",
    )(function* (input) {
      const uniqueTargets = dedupeWorkspaceTargets(input.targets);
      const entries = yield* Effect.forEach(
        uniqueTargets,
        (target) =>
          Effect.gen(function* () {
            const targetCheckpointRef = yield* refFor(input.scopeId, target, input.targetOrdinal);
            const expectedCurrentCheckpointRef = yield* refFor(
              input.scopeId,
              target,
              input.expectedCurrentOrdinal,
            );
            const staleCheckpointRefs =
              input.staleOrdinals && input.staleOrdinals.length > 0
                ? yield* Effect.forEach(input.staleOrdinals, (ordinal) =>
                    refFor(input.scopeId, target, ordinal),
                  )
                : undefined;
            const result = yield* transport
              .rollback({
                target,
                targetCheckpointRef,
                expectedCurrentCheckpointRef,
                ...(staleCheckpointRefs === undefined ? {} : { staleCheckpointRefs }),
              })
              .pipe(Effect.catch((error) => Effect.succeed(mapTransportError(error))));
            return { target, result } satisfies WorkspaceRollbackEntry;
          }),
        { concurrency: TARGET_CONCURRENCY },
      );
      const batch: WorkspaceRollbackBatchResult = {
        scopeId: input.scopeId,
        targetOrdinal: input.targetOrdinal,
        expectedCurrentOrdinal: input.expectedCurrentOrdinal,
        outcome: summarizeOutcome(
          entries,
          (entry) => entry.result.status === "restored" || entry.result.status === "unchanged",
        ),
        targets: entries,
      };
      yield* save("rollback", batch.scopeId, batch.targetOrdinal, batch);
      return batch;
    });

    const getRecordedBaseline: MeshWorkspaceCheckpointServiceShape["getRecordedBaseline"] = (
      input,
    ) =>
      read<WorkspaceBaselineBatchResult>("baseline", input.scopeId, input.ordinalWithinScope).pipe(
        Effect.map((rows) => rows[0]),
      );
    const getRecordedTurn: MeshWorkspaceCheckpointServiceShape["getRecordedTurn"] = (input) =>
      read<WorkspaceCaptureBatchResult>("turn", input.scopeId, input.ordinalWithinScope).pipe(
        Effect.map((rows) => rows[0]),
      );
    const getRecordedRollback: MeshWorkspaceCheckpointServiceShape["getRecordedRollback"] = (
      input,
    ) =>
      read<WorkspaceRollbackBatchResult>("rollback", input.scopeId, input.targetOrdinal).pipe(
        Effect.map((rows) => rows[0]),
      );
    const listScopeRecords: MeshWorkspaceCheckpointServiceShape["listScopeRecords"] = (scopeId) =>
      Effect.all({
        baselines: read<WorkspaceBaselineBatchResult>("baseline", scopeId),
        captures: read<WorkspaceCaptureBatchResult>("turn", scopeId),
      });

    return MeshWorkspaceCheckpointService.of({
      ownerEnvironmentId: transport.ownerEnvironmentId,
      captureBaselines,
      captureTurn,
      diffWorkspaces,
      rollbackWorkspaces,
      getRecordedBaseline,
      getRecordedTurn,
      getRecordedRollback,
      listScopeRecords,
    });
  }),
);
