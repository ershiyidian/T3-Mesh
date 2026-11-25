import {
  CommandId,
  OrchestrationV2ProviderSessionJson,
  ThreadId,
  type TerminalSummary,
} from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { isNetworkPath } from "@t3tools/shared/path";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import type * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as WorkspaceRelocationFiles from "./WorkspaceRelocationFiles.ts";
import { withCheckpointRestoreReservation, withWorkspaceLease } from "./workspaceLease.ts";

export class WorkspaceRelocationJournalError extends Schema.TaggedError<WorkspaceRelocationJournalError>()(
  "WorkspaceRelocationJournalError",
  { threadId: ThreadId, cause: Schema.Defect() },
) {
  override get message(): string {
    return "The automatic workspace move is not ready to finish.";
  }
}

export class WorkspaceRelocationJournal extends Context.Service<
  WorkspaceRelocationJournal,
  {
    readonly finish: (
      threadId: ThreadId,
      options?: { readonly afterRestart?: boolean },
    ) => Effect.Effect<boolean, WorkspaceRelocationJournalError>;
    /** The caller holds both workspace reservations and leases. */
    readonly finishReserved: (
      threadId: ThreadId,
    ) => Effect.Effect<boolean, WorkspaceRelocationJournalError>;
    readonly terminalIdle: (
      threadId: ThreadId,
      source: string,
    ) => Effect.Effect<boolean, WorkspaceRelocationJournalError>;
    readonly pending: Effect.Effect<ReadonlyArray<ThreadId>, WorkspaceRelocationJournalError>;
  }
>()("t3/workspace/WorkspaceRelocationJournal") {}

const decodeSession = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2ProviderSessionJson),
);
const isJournalError = Schema.is(WorkspaceRelocationJournalError);

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig.ServerConfig;
  const files = yield* WorkspaceRelocationFiles.WorkspaceRelocationFiles;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const projects = yield* ProjectStore.ProjectStoreV2;
  const providerSessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const outbox = yield* EffectOutbox.EffectOutboxV2;
  const terminals = yield* TerminalManager.TerminalManager;
  const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;

  type Row = {
    readonly thread_id: string;
    readonly project_id: string;
    readonly command_id: string;
    readonly source: string;
    readonly destination: string;
    readonly source_device: string;
    readonly source_inode: string;
  };
  const read = (threadId: ThreadId) =>
    sql<Row>`SELECT * FROM workspace_relocations WHERE thread_id = ${threadId}`.pipe(
      NodeSqliteClient.readOnly,
      Effect.map((rows) => rows[0]),
    );
  const normalize = (value: string) => {
    const resolved = path.resolve(value);
    return path.sep === "\\" ? resolved.toLowerCase() : resolved;
  };
  const contains = (parent: string, target: string) => {
    const relative = path.relative(normalize(parent), normalize(target));
    return (
      relative === "" ||
      (!path.isAbsolute(relative) && relative !== ".." && !relative.startsWith(`..${path.sep}`))
    );
  };
  const real = (value: string): Effect.Effect<string, PlatformError.PlatformError> =>
    fs.realPath(value).pipe(
      Effect.catchReason("PlatformError", "NotFound", () => {
        const parent = path.dirname(value);
        return parent === value
          ? Effect.succeed(value)
          : real(parent).pipe(Effect.map((resolved) => path.join(resolved, path.basename(value))));
      }),
    );
  const occupied = Effect.fnUntraced(function* (root: string, cwd: string) {
    if (isNetworkPath(cwd)) return contains(root, cwd);
    const [actualRoot, actualCwd] = yield* Effect.all([real(root), real(cwd)]);
    return contains(root, cwd) || contains(actualRoot, actualCwd);
  });

  const terminalIdle: WorkspaceRelocationJournal["Service"]["terminalIdle"] = Effect.fn(
    "WorkspaceRelocationJournal.terminalIdle",
  )(
    function* (threadId, source) {
      let active: ReadonlyArray<TerminalSummary> = [];
      const unsubscribe = yield* terminals.subscribeMetadata((event) =>
        Effect.sync(() => {
          if (event.type === "snapshot") active = event.terminals;
          else if (event.type === "upsert")
            active = [
              ...active.filter(
                (entry) =>
                  entry.threadId !== event.terminal.threadId ||
                  entry.terminalId !== event.terminal.terminalId,
              ),
              event.terminal,
            ];
          else
            active = active.filter(
              (entry) => entry.threadId !== event.threadId || entry.terminalId !== event.terminalId,
            );
        }),
      );
      return yield* Effect.gen(function* () {
        for (const terminal of active) {
          if (
            (terminal.status === "starting" || terminal.status === "running") &&
            ((yield* occupied(source, terminal.cwd)) ||
              (terminal.worktreePath !== null && (yield* occupied(source, terminal.worktreePath))))
          )
            return false;
        }
        return true;
      }).pipe(Effect.ensuring(Effect.sync(unsubscribe)));
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.mapError((cause) => new WorkspaceRelocationJournalError({ threadId, cause })),
      ),
  );

  const finishLocked = Effect.fn("WorkspaceRelocationJournal.finishLocked")(function* (
    threadId: ThreadId,
    row: Row,
    afterRestart = false,
  ) {
    const fail = (cause: string) => new WorkspaceRelocationJournalError({ threadId, cause });
    const current = yield* read(threadId);
    if (current === undefined || current.command_id !== row.command_id) return false;
    const thread = yield* projections.getThread(threadId);
    const project = yield* projects.get(thread.projectId);
    if (
      thread.deletedAt !== null ||
      thread.projectId !== row.project_id ||
      Option.isNone(project) ||
      thread.worktreePath === null ||
      normalize(thread.worktreePath) !== normalize(row.destination) ||
      contains(row.source, project.value.workspaceRoot)
    )
      return yield* fail("The workspace references changed.");
    const bindings = yield* projections.getThreadWorktreePaths({ includeArchived: true });
    if (
      bindings.some(
        (binding) => binding.threadId !== threadId && contains(row.source, binding.worktreePath),
      )
    )
      return yield* fail("Another thread still uses the old directory.");
    const otherProjects = yield* projects.list();
    if (
      otherProjects.some(
        (other) =>
          other.projectId !== thread.projectId && contains(row.source, other.workspaceRoot),
      )
    )
      return yield* fail("Another project still uses the old directory.");
    const pending = yield* outbox.listByCommandId(CommandId.make(row.command_id));
    if (
      !afterRestart &&
      pending.some(
        (effect) =>
          effect.request.type === "provider-session.detach" && effect.status !== "succeeded",
      )
    )
      return yield* fail("The previous provider session has not stopped.");
    const sessionRows = yield* sql<{
      readonly payload_json: string;
    }>`SELECT payload_json FROM orchestration_v2_projection_provider_sessions WHERE status != 'stopped'`.pipe(
      NodeSqliteClient.readOnly,
    );
    for (const sessionRow of sessionRows) {
      const session = yield* decodeSession(sessionRow.payload_json);
      if (
        (yield* occupied(row.source, session.cwd)) &&
        (yield* providerSessions.isLive(session.id))
      )
        return yield* fail("A provider session still uses the old directory.");
    }
    if (!(yield* terminalIdle(threadId, row.source)))
      return yield* fail("An open terminal still uses the old directory.");
    yield* files.move({
      baseDir: config.baseDir,
      source: row.source,
      destination: row.destination,
      sourceDevice: row.source_device,
      sourceInode: row.source_inode,
    });
    yield* sql`DELETE FROM workspace_relocations WHERE thread_id = ${threadId} AND command_id = ${row.command_id}`;
    return true;
  });

  const finishReserved: WorkspaceRelocationJournal["Service"]["finishReserved"] = Effect.fn(
    "WorkspaceRelocationJournal.finishReserved",
  )(
    function* (threadId) {
      const row = yield* read(threadId);
      return row === undefined
        ? false
        : yield* threadCommands.withLock(threadId, finishLocked(threadId, row));
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.mapError((cause) =>
          isJournalError(cause) ? cause : new WorkspaceRelocationJournalError({ threadId, cause }),
        ),
      ),
  );

  const finish: WorkspaceRelocationJournal["Service"]["finish"] = Effect.fn(
    "WorkspaceRelocationJournal.finish",
  )(
    function* (threadId, options) {
      const row = yield* read(threadId);
      if (row === undefined) return false;
      if (options?.afterRestart !== true) {
        const effects = yield* outbox.listByCommandId(CommandId.make(row.command_id));
        for (const effect of effects) {
          if (
            effect.request.type === "provider-session.detach" &&
            (effect.status === "pending" || effect.status === "running")
          )
            yield* outbox.awaitSettled(effect.id);
        }
      }
      const [source, destination] = yield* Effect.all([real(row.source), real(row.destination)]);
      if (contains(source, destination) || contains(destination, source))
        return yield* new WorkspaceRelocationJournalError({
          threadId,
          cause: "The relocation paths overlap.",
        });
      return yield* withCheckpointRestoreReservation(
        fs,
        path,
        row.source,
        withCheckpointRestoreReservation(
          fs,
          path,
          row.destination,
          withWorkspaceLease(
            path.resolve(row.source),
            withWorkspaceLease(
              path.resolve(row.destination),
              threadCommands.withLock(
                threadId,
                finishLocked(threadId, row, options?.afterRestart === true),
              ),
            ),
          ),
        ),
      );
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.mapError((cause) =>
          isJournalError(cause) ? cause : new WorkspaceRelocationJournalError({ threadId, cause }),
        ),
      ),
  );
  return WorkspaceRelocationJournal.of({
    finish,
    finishReserved,
    terminalIdle,
    pending: sql<{
      readonly thread_id: string;
    }>`SELECT thread_id FROM workspace_relocations ORDER BY created_at, thread_id`.pipe(
      NodeSqliteClient.readOnly,
      Effect.map((rows) => rows.map((row) => ThreadId.make(row.thread_id))),
      Effect.mapError(
        (cause) =>
          new WorkspaceRelocationJournalError({
            threadId: ThreadId.make("workspace-relocations"),
            cause,
          }),
      ),
    ),
  });
});

export const layer = Layer.effect(WorkspaceRelocationJournal, make);
