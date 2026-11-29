import {
  CheckpointRef,
  CommandId,
  MESH_CODEX,
  MeshContinuationError,
  MeshContinuationManifest,
  MeshContinuationNativeId,
  ThreadId,
  type MeshContinuationExportInput,
  type MeshContinuationRestoreInput,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as AgentSessionImporter from "../project/AgentSessionImporter.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderInstances from "../provider/ProviderInstanceRegistry.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";

export const manifestFile = "manifest.json";
export const transcriptFile = "session.jsonl";
export const workspaceFile = "workspace.bundle";
const manifestJson = Schema.fromJsonString(MeshContinuationManifest);
export const decodeManifest = Schema.decodeUnknownEffect(manifestJson);
const encodeManifest = Schema.encodeEffect(manifestJson);
const matchNativeId = Schema.is(MeshContinuationNativeId);
const decodeSessionHeader = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      type: Schema.Literal("session_meta"),
      payload: Schema.Struct({ id: MeshContinuationNativeId }),
    }),
  ),
);
const fail = (message: string) => new MeshContinuationError({ message });
const fromError = (cause: { readonly message: string }) => fail(cause.message);

const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const commands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const launch = yield* ThreadLaunch.ThreadLaunchService;
  const importer = yield* AgentSessionImporter.AgentSessionImporter;
  const projects = yield* ProjectService.ProjectService;
  const instances = yield* ProviderInstances.ProviderInstanceRegistry;
  const git = yield* GitVcsDriver.GitVcsDriver;
  const workflows = yield* GitWorkflow.GitWorkflowService;
  const checkpoints = yield* CheckpointStore.CheckpointStore;
  const restoring = yield* Semaphore.make(1);

  const runGit = (cwd: string, args: ReadonlyArray<string>) =>
    git
      .execute({ operation: "mesh continuation", cwd, args, timeoutMs: 90_000 })
      .pipe(Effect.map((result) => result.stdout.trim()));

  const codex = Effect.gen(function* () {
    const instance = yield* instances.getInstance(MESH_CODEX.instanceId);
    if (instance?.workspaceTools === undefined || !instance.enabled)
      return yield* fail("Managed Codex is unavailable on this node.");
    return instance.workspaceTools;
  });

  const readHeader = (file: string) =>
    fs.stream(file).pipe(
      Stream.decodeText(),
      Stream.splitLines,
      Stream.runHead,
      Effect.flatMap((line) =>
        Option.isSome(line)
          ? decodeSessionHeader(line.value).pipe(
              Effect.mapError(() => fail("Invalid Codex session header.")),
            )
          : Effect.fail(fail("Empty Codex session.")),
      ),
    );

  const exportCheckpoint = Effect.fn("MeshContinuation.exportCheckpoint")(
    function* (
      input: MeshContinuationExportInput,
      expectedRunId?: MeshContinuationManifest["runId"],
    ) {
      if (!path.isAbsolute(input.directory))
        return yield* fail("Use an absolute checkpoint directory.");
      if (yield* fs.exists(input.directory))
        return yield* fail("The checkpoint directory already exists.");
      const stage = yield* fs.makeTempDirectoryScoped({
        directory: path.dirname(input.directory),
        prefix: ".t3-checkpoint-",
      });
      const {
        thread,
        providerThreads,
        runs: [run],
        checkpoints: captured,
        checkpointScopes,
      } = yield* threads.getThreadRecords(
        input.threadId,
        ["providerThreads", "runs", "checkpoints", "checkpointScopes"],
        { latestRunLimit: 1 },
      );
      if (
        run?.status !== "completed" ||
        thread.deletedAt !== null ||
        (expectedRunId !== undefined && run.id !== expectedRunId)
      )
        return yield* fail("Wait for the latest turn to finish before exporting a checkpoint.");
      const provider = providerThreads.find((item) => item.id === run.providerThreadId);
      const nativeId = provider?.nativeThreadRef?.nativeId;
      if (
        provider?.providerInstanceId !== MESH_CODEX.instanceId ||
        run.modelSelection.instanceId !== MESH_CODEX.instanceId ||
        run.providerInstanceId !== MESH_CODEX.instanceId ||
        !matchNativeId(nativeId)
      )
        return yield* fail("This checkpoint requires a completed Codex turn.");
      const checkpoint = captured.find((item) => item.id === run.checkpointId);
      const scope = checkpointScopes.find((item) => item.id === checkpoint?.scopeId);
      if (!checkpoint || !scope) return yield* fail("The turn has no saved workspace checkpoint.");

      const tools = yield* codex;
      const rollout = yield* tools.nativeThreadPath(nativeId);
      if (!rollout) return yield* fail("Codex could not find the original session.");
      const [sessionsRoot, sourcePath] = yield* Effect.all([
        fs.realPath(path.join(tools.codexHome, "sessions")),
        fs.realPath(rollout),
      ]);
      const relative = path.relative(sessionsRoot, sourcePath);
      if (
        relative === "" ||
        relative === ".." ||
        relative.startsWith(".." + path.sep) ||
        path.isAbsolute(relative)
      )
        return yield* fail("Codex returned a session outside its managed session directory.");

      // Capture the settled prefix under the thread lock. Copy it after releasing the lock so
      // a large transcript and Git bundle cannot delay the next user message.
      const { size } = yield* commands.withLock(
        input.threadId,
        Effect.gen(function* () {
          const current = yield* threads.getThreadRecords(input.threadId, ["runs"], {
            latestRunLimit: 1,
          });
          const latest = current.runs[0];
          if (
            latest?.id !== run.id ||
            latest.status !== "completed" ||
            latest.checkpointId !== checkpoint.id ||
            current.thread.deletedAt !== null
          )
            return yield* fail("The conversation changed before its checkpoint could be exported.");
          return yield* fs.stat(sourcePath);
        }),
      );
      const transcript = path.join(stage, transcriptFile);
      yield* fs.stream(sourcePath, { bytesToRead: size }).pipe(Stream.run(fs.sink(transcript)));
      if ((yield* fs.stat(transcript)).size !== size)
        return yield* fail("The Codex session changed during the export.");
      const header = yield* readHeader(transcript);
      if (header.payload.id !== nativeId) return yield* fail("The Codex session identity changed.");

      const { cwd } = scope;
      let workspace: MeshContinuationManifest["git"] = null;
      if (input.includeWorkspace === true && checkpoint.status === "ready") {
        const [commit, base] = yield* Effect.all([
          runGit(cwd, ["rev-parse", "--verify", `${checkpoint.ref}^{commit}`]),
          runGit(cwd, ["rev-parse", "--verify", `${checkpoint.ref}^1`]),
        ]);
        yield* runGit(cwd, [
          "bundle",
          "create",
          path.join(stage, workspaceFile),
          checkpoint.ref,
          `^${base}`,
        ]);
        workspace = { ref: checkpoint.ref, commit, base };
      } else if (yield* checkpoints.isGitRepository(cwd)) {
        return yield* fail("The Git workspace checkpoint is unavailable.");
      }
      const manifest: MeshContinuationManifest = {
        version: 1,
        sourceEnvironmentId: yield* identity.getEnvironmentId,
        sourceThreadId: input.threadId,
        title: thread.title,
        modelSelection: run.modelSelection,
        runId: run.id,
        runOrdinal: run.ordinal,
        rolloutFile: path.basename(sourcePath),
        nativeThreadId: nativeId,
        git: workspace,
      };
      yield* fs.writeFileString(path.join(stage, manifestFile), yield* encodeManifest(manifest));
      yield* fs.rename(stage, input.directory);
      return manifest;
    },
    Effect.scoped,
    Effect.mapError(fromError),
  );

  const restoreCheckpoint = Effect.fn("MeshContinuation.restoreCheckpoint")(
    function* (input: MeshContinuationRestoreInput) {
      if (!path.isAbsolute(input.directory))
        return yield* fail("Use an absolute checkpoint directory.");
      const manifest = yield* fs.readFileString(path.join(input.directory, manifestFile)).pipe(
        Effect.flatMap(decodeManifest),
        Effect.mapError(() => fail("The checkpoint manifest is invalid.")),
      );
      if (
        !manifest.rolloutFile.endsWith(`-${manifest.nativeThreadId}.jsonl`) ||
        manifest.modelSelection.instanceId !== MESH_CODEX.instanceId
      ) {
        return yield* fail("The checkpoint does not identify a Codex session.");
      }
      const original = yield* identity.getEnvironmentId;
      if (original === manifest.sourceEnvironmentId)
        return yield* fail("Choose another node to continue this Codex session.");
      const threadId = ThreadId.make(`mesh-continuation:${manifest.nativeThreadId}`);
      const result = { threadId, nativeThreadId: manifest.nativeThreadId };
      const existing = yield* threads.getThreadShell(threadId);
      if (existing !== null) {
        if (existing.projectId !== input.projectId)
          return yield* fail("The session was already restored into another project.");
        return result;
      }
      const project = yield* projects.getById(input.projectId);
      if (Option.isNone(project)) return yield* fail("Choose a project on this node.");
      const cwd = project.value.workspaceRoot;
      const source = path.join(input.directory, transcriptFile);
      const header = yield* readHeader(source);
      if (header.payload.id !== manifest.nativeThreadId)
        return yield* fail("The checkpoint contains a different Codex session.");
      const tools = yield* codex;
      const date = manifest.rolloutFile.slice("rollout-".length, "rollout-".length + 10).split("-");
      const directory = path.join(tools.codexHome, "sessions", ...date);
      const destination = path.join(directory, manifest.rolloutFile);

      let worktree: { readonly path: string; readonly branch: string } | undefined;
      let installed = false;
      let committed = false;
      yield* Effect.gen(function* () {
        if (manifest.git !== null) {
          const snapshot = manifest.git;
          const bundle = path.join(input.directory, workspaceFile);
          yield* runGit(cwd, ["fetch", "--no-tags", "--no-write-fetch-head", bundle, snapshot.ref]);
          if (
            (yield* runGit(cwd, ["rev-parse", "--verify", `${snapshot.commit}^1`])) !==
            snapshot.base
          )
            return yield* fail("The checkpoint does not match the project's Git base.");
          const branch = `mesh-recovery/${manifest.nativeThreadId}`;
          const created = yield* workflows.createWorktree({
            cwd,
            refName: snapshot.base,
            newRefName: branch,
            baseRefName: snapshot.base,
            path: null,
          });
          worktree = { path: created.worktree.path, branch };
          const restored = yield* checkpoints.restoreCheckpoint({
            cwd: worktree.path,
            checkpointRef: CheckpointRef.make(snapshot.commit),
          });
          if (!restored) return yield* fail("Could not restore the workspace checkpoint.");
        }
        yield* fs.makeDirectory(directory, { recursive: true });
        const staging = yield* fs.makeTempDirectoryScoped({ directory, prefix: ".t3-recovery-" });
        const temp = path.join(staging, transcriptFile);
        yield* fs.copyFile(source, temp);
        yield* fs.link(temp, destination);
        installed = true;
        yield* launch.launch({
          commandId: CommandId.make(`mesh-continuation:${manifest.nativeThreadId}`),
          threadId,
          projectId: input.projectId,
          title: manifest.title,
          recoveredFrom: {
            environmentId: manifest.sourceEnvironmentId,
            threadId: manifest.sourceThreadId,
            runId: manifest.runId,
            title: manifest.title,
          },
          modelSelection: manifest.modelSelection,
          runtimeMode: "approval-required",
          interactionMode: "default",
          workspaceStrategy:
            worktree === undefined
              ? { type: "root" }
              : { type: "existing_worktree", worktreePath: worktree.path, branch: worktree.branch },
          importedNativeThread: {
            ref: {
              driver: MESH_CODEX.driver,
              nativeId: manifest.nativeThreadId,
              strength: "strong",
            },
          },
          createdBy: "user",
          creationSource: "server",
        });
        committed = true;
      }).pipe(
        Effect.scoped,
        Effect.onError(() =>
          Effect.gen(function* () {
            if (
              committed ||
              (yield* threads.getThreadShell(threadId).pipe(Effect.orElseSucceed(() => null))) !==
                null
            )
              return;
            if (installed) yield* fs.remove(destination).pipe(Effect.ignore({ log: true }));
            if (worktree !== undefined) {
              yield* workflows
                .removeWorktree({ cwd, path: worktree.path, force: true })
                .pipe(Effect.ignore({ log: true }));
              yield* runGit(cwd, ["branch", "-D", worktree.branch]).pipe(
                Effect.ignore({ log: true }),
              );
            }
          }),
        ),
      );
      yield* importer
        .importNativeHistory({ threadId, workspaceRoot: cwd })
        .pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Could not load the restored Codex history", { threadId, cause }),
          ),
        );
      return result;
    },
    restoring.withPermit,
    Effect.mapError(fromError),
  );

  return { exportCheckpoint, restoreCheckpoint };
});

export class MeshContinuationService extends Context.Service<
  MeshContinuationService,
  Effect.Success<typeof make>
>()("t3/mesh/MeshContinuationService") {}

export const layer = Layer.effect(MeshContinuationService, make).pipe(
  Layer.provide(ThreadCommandExecutor.layer),
);
