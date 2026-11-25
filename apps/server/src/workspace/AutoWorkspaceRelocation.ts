import { CommandId, ThreadId } from "@t3tools/contracts";
import { isNetworkPath } from "@t3tools/shared/path";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import { promotedWorkspace } from "../orchestration-v2/AutoWorkspaceSelection.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as WorkspaceRelocationFiles from "./WorkspaceRelocationFiles.ts";
import * as WorkspaceRelocationJournal from "./WorkspaceRelocationJournal.ts";
import { withCheckpointRestoreReservation, withWorkspaceLease } from "./workspaceLease.ts";

export class AutoWorkspaceRelocationError extends Schema.TaggedError<AutoWorkspaceRelocationError>()(
  "AutoWorkspaceRelocationError",
  { threadId: ThreadId, cause: Schema.Defect() },
) {
  override get message(): string {
    return "Could not finish moving the temporary workspace.";
  }
}

export class AutoWorkspaceRelocation extends Context.Service<
  AutoWorkspaceRelocation,
  {
    readonly tryRelocate: (
      threadId: ThreadId,
    ) => Effect.Effect<boolean, AutoWorkspaceRelocationError>;
    readonly recoverAfterRestart: Effect.Effect<void, AutoWorkspaceRelocationError>;
    readonly start: Effect.Effect<void, AutoWorkspaceRelocationError, Scope.Scope>;
  }
>()("t3/workspace/AutoWorkspaceRelocation") {}

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const sql = yield* SqlClient.SqlClient;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const random = yield* SecureRandom.SecureRandom;
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const projects = yield* ProjectStore.ProjectStoreV2;
  const outbox = yield* EffectOutbox.EffectOutboxV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const terminals = yield* TerminalManager.TerminalManager;
  const files = yield* WorkspaceRelocationFiles.WorkspaceRelocationFiles;
  const journal = yield* WorkspaceRelocationJournal.WorkspaceRelocationJournal;

  const tryRelocate: AutoWorkspaceRelocation["Service"]["tryRelocate"] = Effect.fn(
    "AutoWorkspaceRelocation.tryRelocate",
  )(
    function* (threadId) {
      if ((yield* journal.pending).includes(threadId)) return yield* journal.finish(threadId);
      const shell = yield* projections.getThreadShell(threadId);
      if (
        shell === null ||
        shell.deletedAt !== null ||
        shell.archivedAt !== null ||
        (shell.primaryWorkspace == null &&
          (shell.primaryWorkspace === null || shell.additionalWorkspaces?.length !== 1))
      )
        return false;
      const projection = yield* projections.getThreadRecords(threadId, ["runs"]);
      const thread = projection.thread;
      if (
        thread.deletedAt !== null ||
        thread.branch !== null ||
        projection.runs.some((run) =>
          ["preparing", "queued", "starting", "running", "waiting"].includes(run.status),
        )
      )
        return false;
      for (const effectId of yield* outbox.pendingWorkspaceEffectIds(threadId)) {
        yield* outbox.awaitSettled(effectId);
      }
      if (yield* outbox.hasUnsettledWorkspaceEffects(threadId)) return false;
      const project = yield* projects.get(thread.projectId);
      if (Option.isNone(project)) return false;
      if (thread.primaryWorkspace === undefined && thread.additionalWorkspaces?.length === 1) {
        const primary = promotedWorkspace({
          baseDir: config.baseDir,
          projectRoot: project.value.workspaceRoot,
          current: undefined,
          selected: thread.additionalWorkspaces,
          path,
        });
        if (primary !== undefined && primary !== null) {
          yield* engine.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make(`workspace-primary:${yield* random.uuidV4()}`),
            threadId,
            primaryWorkspace: primary,
            expectedPrimaryUnset: true,
          });
        }
        return false;
      }
      if (thread.primaryWorkspace == null) return false;
      const source = path.resolve(thread.worktreePath ?? project.value.workspaceRoot);
      const parent = path.dirname(source);
      const scratch = path.resolve(config.baseDir, "scratch");
      const automatic = path.resolve(config.baseDir, "auto-projects");
      const normalize = (value: string) => (path.sep === "\\" ? value.toLowerCase() : value);
      if (![normalize(scratch), normalize(automatic)].includes(normalize(parent))) return false;
      const reserved = yield* files.reserve({ baseDir: config.baseDir, source });
      const destination = reserved.destination;
      const commandId = CommandId.make(`workspace-relocation:${yield* random.uuidV4()}`);
      const execute = Effect.gen(function* () {
        if (!(yield* journal.terminalIdle(threadId, source))) return false;
        const realSource = yield* fs.realPath(source);
        const contains = (root: string, candidate: string) => {
          const relative = path.relative(normalize(root), normalize(candidate));
          return (
            relative === "" ||
            (!path.isAbsolute(relative) &&
              relative !== ".." &&
              !relative.startsWith(`..${path.sep}`))
          );
        };
        const bindings = yield* projections.getThreadWorktreePaths({ includeArchived: true });
        for (const binding of bindings) {
          if (binding.threadId === threadId) continue;
          if (isNetworkPath(binding.worktreePath)) {
            if (contains(source, binding.worktreePath)) return false;
            continue;
          }
          const actual = yield* fs
            .realPath(binding.worktreePath)
            .pipe(Effect.orElseSucceed(() => path.resolve(binding.worktreePath)));
          if (contains(source, binding.worktreePath) || contains(realSource, actual)) return false;
        }
        for (const other of yield* projects.list()) {
          if (other.projectId === thread.projectId) continue;
          if (isNetworkPath(other.workspaceRoot)) {
            if (contains(source, other.workspaceRoot)) return false;
            continue;
          }
          const actual = yield* fs
            .realPath(other.workspaceRoot)
            .pipe(Effect.orElseSucceed(() => path.resolve(other.workspaceRoot)));
          if (contains(source, other.workspaceRoot) || contains(realSource, actual)) return false;
        }
        const current = yield* fs.lstat(source);
        if (
          current.type !== "Directory" ||
          String(current.dev) !== reserved.sourceDevice ||
          Option.isNone(current.ino) ||
          String(current.ino.value) !== reserved.sourceInode
        )
          return false;
        yield* engine.dispatch({
          type: "thread.workspace.relocate",
          commandId,
          threadId,
          expectedCwd: source,
          cwd: destination,
          sourceDevice: reserved.sourceDevice,
          sourceInode: reserved.sourceInode,
        });
        const effects = yield* outbox.listByCommandId(commandId);
        for (const effect of effects) {
          if (effect.request.type === "provider-session.detach")
            yield* outbox.awaitSettled(effect.id);
        }
        return yield* journal.finishReserved(threadId);
      });
      const result = yield* withCheckpointRestoreReservation(
        fs,
        path,
        source,
        withCheckpointRestoreReservation(
          fs,
          path,
          destination,
          withWorkspaceLease(source, withWorkspaceLease(destination, execute)),
        ),
      ).pipe(
        Effect.onExit((exit) =>
          Exit.isSuccess(exit) && exit.value === true
            ? Effect.void
            : journal.pending.pipe(
                Effect.flatMap((pending) =>
                  pending.includes(threadId)
                    ? Effect.void
                    : fs.remove(path.dirname(destination)).pipe(Effect.ignore),
                ),
                Effect.ignore,
              ),
        ),
      );
      return result;
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.mapError((cause) => new AutoWorkspaceRelocationError({ threadId, cause })),
      ),
  );
  const recoverAfterRestart = Effect.gen(function* () {
    const pending = yield* journal.pending;
    yield* Effect.forEach(
      pending,
      (threadId) =>
        journal
          .finish(threadId, { afterRestart: true })
          .pipe(
            Effect.catch((cause) =>
              Effect.logWarning("Automatic workspace recovery deferred", { threadId, cause }),
            ),
          ),
      { discard: true },
    );
  }).pipe(
    Effect.mapError(
      (cause) =>
        new AutoWorkspaceRelocationError({ threadId: ThreadId.make("workspace-recovery"), cause }),
    ),
  );

  const start = Effect.gen(function* () {
    const queue = yield* Queue.unbounded<ThreadId>();
    const queued = new Set<ThreadId>();
    const enqueue = (threadId: ThreadId) =>
      Effect.suspend(() => {
        if (queued.has(threadId)) return Effect.void;
        queued.add(threadId);
        return Queue.offer(queue, threadId).pipe(Effect.asVoid);
      });
    const latest = yield* eventSink.latestSequence();
    yield* Queue.take(queue).pipe(
      Effect.flatMap((threadId) =>
        Effect.sync(() => queued.delete(threadId)).pipe(
          Effect.andThen(tryRelocate(threadId)),
          Effect.catch((cause) =>
            Effect.logWarning("Automatic workspace relocation deferred", { threadId, cause }),
          ),
        ),
      ),
      Effect.forever,
      Effect.forkScoped,
    );
    yield* engine.streamStoredEventsFrom({ afterSequence: latest }).pipe(
      Stream.runForEach(({ event }) => {
        switch (event.type) {
          case "thread.metadata-updated":
            return event.payload.primaryWorkspace != null ||
              (event.payload.primaryWorkspace === undefined &&
                event.payload.additionalWorkspaces?.length === 1)
              ? enqueue(event.threadId)
              : Effect.void;
          case "checkpoint.captured":
          case "provider-session.detached":
            return enqueue(event.threadId);
          case "run.updated":
            return ["completed", "failed", "cancelled", "interrupted", "rolled_back"].includes(
              event.payload.status,
            )
              ? enqueue(event.threadId)
              : Effect.void;
          default:
            return Effect.void;
        }
      }),
      Effect.catch((cause) =>
        Effect.logWarning("Automatic workspace relocation event stream stopped", { cause }),
      ),
      Effect.forkScoped,
    );
    const unsubscribe = yield* terminals.subscribeMetadata((event) => {
      if (event.type === "remove") return enqueue(ThreadId.make(event.threadId));
      if (
        event.type === "upsert" &&
        event.terminal.status !== "running" &&
        event.terminal.status !== "starting"
      )
        return enqueue(ThreadId.make(event.terminal.threadId));
      return Effect.void;
    });
    yield* Effect.addFinalizer(() => Effect.sync(unsubscribe));
    const candidates = yield* sql<{ readonly thread_id: string }>`
      SELECT thread_id FROM orchestration_v2_projection_threads
      WHERE deleted_at IS NULL AND archived_at IS NULL
        AND (json_type(payload_json, '$.primaryWorkspace') = 'object'
          OR (json_type(payload_json, '$.primaryWorkspace') IS NULL
            AND json_array_length(payload_json, '$.additionalWorkspaces') = 1))
    `.pipe(NodeSqliteClient.readOnly);
    yield* Effect.forEach(candidates, (row) => enqueue(ThreadId.make(row.thread_id)), {
      discard: true,
    });
  }).pipe(
    Effect.mapError(
      (cause) =>
        new AutoWorkspaceRelocationError({ threadId: ThreadId.make("workspace-worker"), cause }),
    ),
  );
  return AutoWorkspaceRelocation.of({ tryRelocate, recoverAfterRestart, start });
});

export const layer = Layer.effect(AutoWorkspaceRelocation, make);
