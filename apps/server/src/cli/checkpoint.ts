import {
  AuthAccessWriteScope,
  AuthFilesystemWriteScope,
  AuthOrchestrationOperateScope,
  EnvironmentId,
  MeshCheckpointBackupId,
  MeshContinuationError,
  ProjectId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import { Argument, Command, GlobalFlag } from "effect/cli";
import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import { readLiveServerRuntimeState } from "../serverRuntimeState.ts";
import { baseDirFlag, resolveCliAuthConfig } from "./config.ts";
import * as RunningServer from "./runningServer.ts";

const withServer = Effect.fn("cli.checkpoint.withServer")(function* <A, E, R>(
  input: { baseDir: Option.Option<string> },
  run: (api: RunningServer.ServerClient["meshContinuation"]) => Effect.Effect<A, E, R>,
) {
  const logLevel = yield* GlobalFlag.LogLevel;
  const config = yield* resolveCliAuthConfig(input, logLevel, { quietLogs: true });
  const state = yield* readLiveServerRuntimeState(config.serverRuntimeStatePath);
  if (Option.isNone(state)) {
    return yield* new MeshContinuationError({ message: "Start the local T3 Mesh server first." });
  }
  return yield* RunningServer.serverClient(state.value.origin, [
    AuthAccessWriteScope,
    AuthFilesystemWriteScope,
    AuthOrchestrationOperateScope,
  ]).pipe(
    Effect.flatMap((client) => run(client.meshContinuation)),
    Effect.scoped,
    Effect.provide(EnvironmentAuth.layerRuntime.pipe(Layer.provide(ServerConfig.layer(config)))),
  );
});

const print = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(Effect.flatMap((result) => Console.log(JSON.stringify(result))));

const exportCommand = Command.make("export", {
  threadId: Argument.String("thread-id").pipe(Argument.withSchema(ThreadId)),
  directory: Argument.String("directory"),
  baseDir: baseDirFlag,
}).pipe(
  Command.withDescription("Export a finished Codex turn and its workspace checkpoint."),
  Command.withHandler((flags) =>
    print(
      withServer(flags, (api) =>
        Path.Path.pipe(
          Effect.flatMap((path) =>
            api.exportCheckpoint({
              headers: {},
              payload: { threadId: flags.threadId, directory: path.resolve(flags.directory) },
            }),
          ),
        ),
      ),
    ),
  ),
);

const restoreCommand = Command.make("restore", {
  projectId: Argument.String("project-id").pipe(Argument.withSchema(ProjectId)),
  directory: Argument.String("directory"),
  baseDir: baseDirFlag,
}).pipe(
  Command.withDescription("Resume an exported Codex checkpoint in a local project."),
  Command.withHandler((flags) =>
    print(
      withServer(flags, (api) =>
        Path.Path.pipe(
          Effect.flatMap((path) =>
            api.restoreCheckpoint({
              headers: {},
              payload: { projectId: flags.projectId, directory: path.resolve(flags.directory) },
            }),
          ),
        ),
      ),
    ),
  ),
);

const backupCommand = Command.make("backup", {
  threadId: Argument.String("thread-id").pipe(Argument.withSchema(ThreadId)),
  environmentId: Argument.String("environment-id").pipe(Argument.withSchema(EnvironmentId)),
  baseDir: baseDirFlag,
}).pipe(
  Command.withDescription("Keep the latest completed Codex checkpoint on a linked node."),
  Command.withHandler((flags) =>
    print(
      withServer(flags, (api) =>
        api.setBackupTarget({
          headers: {},
          payload: { threadId: flags.threadId, environmentId: flags.environmentId },
        }),
      ),
    ),
  ),
);

const stopBackupCommand = Command.make("stop-backup", {
  threadId: Argument.String("thread-id").pipe(Argument.withSchema(ThreadId)),
  baseDir: baseDirFlag,
}).pipe(
  Command.withDescription("Stop sending updates for a thread's checkpoint backup."),
  Command.withHandler((flags) =>
    print(
      withServer(flags, (api) =>
        api.setBackupTarget({
          headers: {},
          payload: { threadId: flags.threadId, environmentId: null },
        }),
      ),
    ),
  ),
);

const listBackupsCommand = Command.make("backups", { baseDir: baseDirFlag }).pipe(
  Command.withDescription("List the checkpoint backups stored on this node."),
  Command.withHandler((flags) =>
    print(withServer(flags, (api) => api.listBackups({ headers: {} }))),
  ),
);

const restoreBackupCommand = Command.make("restore-backup", {
  id: Argument.String("backup-id").pipe(Argument.withSchema(MeshCheckpointBackupId)),
  projectId: Argument.String("project-id").pipe(Argument.withSchema(ProjectId)),
  baseDir: baseDirFlag,
}).pipe(
  Command.withDescription("Resume a received checkpoint backup in a local project."),
  Command.withHandler((flags) =>
    print(
      withServer(flags, (api) =>
        api.restoreBackup({
          headers: {},
          payload: { id: flags.id, projectId: flags.projectId },
        }),
      ),
    ),
  ),
);

const discardBackupCommand = Command.make("discard-backup", {
  id: Argument.String("backup-id").pipe(Argument.withSchema(MeshCheckpointBackupId)),
  baseDir: baseDirFlag,
}).pipe(
  Command.withDescription("Delete a received checkpoint backup from this node."),
  Command.withHandler((flags) =>
    withServer(flags, (api) =>
      api.discardBackup({
        headers: {},
        payload: { id: flags.id },
      }),
    ),
  ),
);

const handoffCommand = Command.make("handoff", {
  threadId: Argument.String("thread-id").pipe(Argument.withSchema(ThreadId)),
  targetEnvironmentId: Argument.String("target-environment-id").pipe(
    Argument.withSchema(EnvironmentId),
  ),
  targetProjectId: Argument.String("target-project-id").pipe(Argument.withSchema(ProjectId)),
  handoffId: Argument.String("handoff-id").pipe(Argument.withSchema(TrimmedNonEmptyString)),
  baseDir: baseDirFlag,
}).pipe(
  Command.withDescription("Hand off a thread's writer ownership to another linked node."),
  Command.withHandler((flags) =>
    print(
      withServer(flags, (api) =>
        api.executePlannedHandoff({
          headers: {},
          payload: {
            threadId: flags.threadId,
            targetEnvironmentId: flags.targetEnvironmentId,
            targetProjectId: flags.targetProjectId,
            handoffId: flags.handoffId,
          },
        }),
      ),
    ),
  ),
);

const abortHandoffCommand = Command.make("abort-handoff", {
  threadId: Argument.String("thread-id").pipe(Argument.withSchema(ThreadId)),
  handoffId: Argument.String("handoff-id").pipe(Argument.withSchema(TrimmedNonEmptyString)),
  baseDir: baseDirFlag,
}).pipe(
  Command.withDescription("Abort an in-progress planned handoff for a thread."),
  Command.withHandler((flags) =>
    withServer(flags, (api) =>
      api.abortPlannedHandoff({
        headers: {},
        payload: {
          threadId: flags.threadId,
          handoffId: flags.handoffId,
        },
      }),
    ),
  ),
);

export const checkpointCommand = Command.make("checkpoint").pipe(
  Command.withDescription("Move completed Codex checkpoints between T3 Mesh nodes."),
  Command.withSubcommands([
    exportCommand,
    restoreCommand,
    backupCommand,
    stopBackupCommand,
    listBackupsCommand,
    restoreBackupCommand,
    discardBackupCommand,
    handoffCommand,
    abortHandoffCommand,
  ]),
);
