import {
  CheckpointRef,
  CommandId,
  EnvironmentId,
  MESH_CODEX,
  MeshContinuationError,
  MeshContinuationManifest,
  MeshContinuationNativeId,
  RunId,
  ThreadId,
  type MeshContinuationExportInput,
  type MeshContinuationRestoreInput,
  type MeshOfflineThreadForkInput,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as HttpClient from "effect/http/HttpClient";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as ServerConfig from "../config.ts";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as AgentSessionImporter from "../project/AgentSessionImporter.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderInstances from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import { StringCodec } from "nats";
import { listKnownClusterNodeAnnouncements } from "./ClusterTrust.ts";
import * as MeshEventReplication from "./MeshEventReplication.ts";
import { isProviderLocallyReady } from "./MeshProviderRouter.ts";
import {
  decodeThreadOwnershipLease,
  encodeThreadOwnershipLease,
  getCachedThreadOwnership,
  recordThreadOwnershipInMemory,
  setLocalThreadFenceEnvironment,
  startNatsThreadOwnershipWatcher,
  threadOwnershipLeaseKey,
} from "./MeshThreadOwnershipFence.ts";
import { getActiveNatsRuntime, getNatsMeshStatus } from "./NatsMeshPlane.ts";
import {
  assertLocalThreadWritableInTransaction,
  checkLocalThreadWritableInTransaction,
  ensureMeshWriterHandoffSchema,
  getSubscriptionCursorResetInTransaction,
  listWriterHandoffs,
  lookupCommandReceiptInTransaction,
  readWriterHandoffInTransaction,
  type WriterWriteKind,
} from "./MeshWriterHandoffStore.ts";

const leaseCodec = StringCodec();

let originOnlineProbeOverrideForTests:
  | ((originEnvironmentId: EnvironmentId) => Promise<boolean> | boolean)
  | null = null;

export function setOriginOnlineProbeOverrideForTests(
  override: ((originEnvironmentId: EnvironmentId) => Promise<boolean> | boolean) | null,
): void {
  originOnlineProbeOverrideForTests = override;
}

export const manifestFile = "manifest.json";
export const transcriptFile = "session.jsonl";
export const workspaceFile = "workspace.bundle";
const workspacePatchFile = "workspace.patch";
const untrackedWorkspaceDirectory = "workspace-untracked";
const nonGitWorkspaceDirectory = "workspace-archive";
const EXCLUDED_ARCHIVE_DIRS = new Set([
  ".git",
  "node_modules",
  ".next",
  ".turbo",
  "dist",
  "build",
  ".t3-mesh",
]);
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
const OriginEnvironmentDescriptorJson = Schema.fromJsonString(
  Schema.Struct({
    environmentId: Schema.optional(Schema.String),
  }),
);
const decodeOriginEnvironmentDescriptor = Schema.decodeUnknownOption(
  OriginEnvironmentDescriptorJson,
);
const NatsHealthProbeRequestJson = Schema.fromJsonString(
  Schema.Struct({
    method: Schema.String,
    path: Schema.String,
    headers: Schema.Record(Schema.String, Schema.String),
  }),
);
const encodeNatsHealthProbeRequest = Schema.encodeSync(NatsHealthProbeRequestJson);
const NatsHealthProbeResponseJson = Schema.fromJsonString(
  Schema.Struct({
    status: Schema.optional(Schema.Number),
  }),
);
const decodeNatsHealthProbeResponse = Schema.decodeUnknownOption(NatsHealthProbeResponseJson);
const fail = (message: string) => new MeshContinuationError({ message });
const fromError = (cause: { readonly message: string }) => fail(cause.message);

export function nextThreadOwnershipEpoch(input: {
  readonly replicatedEpoch: number | undefined;
  readonly persistedEpoch: number | undefined;
}): number {
  return Math.max(input.replicatedEpoch ?? 0, input.persistedEpoch ?? 0) + 1;
}

function formatPortableOfflineHistory(projection: OrchestrationV2ThreadProjection): string {
  const lines: Array<string> = [
    `[Mesh Offline Thread Takeover, Source Thread "${projection.thread.title}" (${projection.thread.id})]`,
    "The original node hosting this conversation is currently offline. Below is the replicated conversation transcript up to its last committed event:",
    "",
  ];
  let budgetChars = 48_000;
  const tailMessages = projection.messages.slice(-40);
  for (const msg of tailMessages) {
    const roleLabel = msg.role === "user" ? "User" : "Assistant";
    const snippet =
      msg.text.length > 4_000 ? `${msg.text.slice(0, 4_000)}\n...[truncated]` : msg.text;
    const entry = `### ${roleLabel}\n${snippet}\n`;
    if (entry.length > budgetChars) break;
    budgetChars -= entry.length;
    lines.push(entry);
  }
  return lines.join("\n");
}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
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
  const httpClientOption = yield* Effect.serviceOption(HttpClient.HttpClient);
  const serverConfigOption = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const peerLinksOption = yield* Effect.serviceOption(PeerLinks.PeerLinks);
  const providerRegistryOption = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  const replicationOption = yield* Effect.serviceOption(MeshEventReplication.MeshEventReplication);
  const localEnvId = yield* identity.getEnvironmentId;
  setLocalThreadFenceEnvironment(localEnvId);

  // Hydrate persisted ownership leases into memory so old-owner fencing holds across restarts even before NATS connects.
  const persistedLeases = yield* sql<{
    readonly thread_id: string;
    readonly owner_environment_id: string;
    readonly owner_epoch: number;
  }>`
    SELECT thread_id, owner_environment_id, owner_epoch FROM mesh_thread_ownership_leases
  `.pipe(Effect.orElseSucceed(() => []));
  for (const row of persistedLeases) {
    recordThreadOwnershipInMemory({
      threadId: row.thread_id,
      ownerEnvironmentId: row.owner_environment_id,
      ownerEpoch: row.owner_epoch,
    });
  }

  yield* ensureMeshWriterHandoffSchema(sql).pipe(Effect.ignore);
  const persistedHandoffs = yield* listWriterHandoffs(sql).pipe(Effect.orElseSucceed(() => []));
  for (const handoff of persistedHandoffs) {
    if (
      handoff.role === "source" &&
      (handoff.state === "yielded" || handoff.state === "completed")
    ) {
      recordThreadOwnershipInMemory({
        threadId: handoff.threadId,
        ownerEnvironmentId: handoff.targetEnvironmentId,
        ownerEpoch: handoff.writerGeneration,
      });
    } else if (handoff.role === "target" && handoff.state === "staged_inactive") {
      recordThreadOwnershipInMemory({
        threadId: handoff.threadId,
        ownerEnvironmentId: handoff.sourceEnvironmentId,
        ownerEpoch: handoff.writerGeneration,
      });
    } else if (handoff.role === "target" && handoff.state === "activated") {
      recordThreadOwnershipInMemory({
        threadId: handoff.threadId,
        ownerEnvironmentId: handoff.targetEnvironmentId,
        ownerEpoch: handoff.writerGeneration,
      });
    }
  }

  const runContext = yield* Effect.context<never>();
  const runPromise = Effect.runPromiseWith(runContext);
  const stopWatcher = startNatsThreadOwnershipWatcher({
    localEnvironmentId: localEnvId,
    onLeaseObserved: async (record) => {
      await runPromise(
        Clock.currentTimeMillis.pipe(
          Effect.flatMap(
            (now) => sql`
              INSERT INTO mesh_thread_ownership_leases(thread_id, owner_environment_id, owner_epoch, updated_at)
              VALUES (${record.threadId}, ${record.ownerEnvironmentId}, ${record.ownerEpoch}, ${now})
              ON CONFLICT(thread_id) DO UPDATE SET
                owner_environment_id = excluded.owner_environment_id,
                owner_epoch = MAX(mesh_thread_ownership_leases.owner_epoch, excluded.owner_epoch),
                updated_at = excluded.updated_at
              WHERE excluded.owner_epoch > mesh_thread_ownership_leases.owner_epoch
            `,
          ),
          Effect.ignore,
        ),
      );
    },
    onLeaseCleared: async (clearedThreadId) => {
      await runPromise(
        sql`
            DELETE FROM mesh_thread_ownership_leases
            WHERE thread_id = ${clearedThreadId}
          `.pipe(Effect.ignore),
      );
    },
    onLocalThreadFencedOut: async (record) => {
      const tid = ThreadId.make(record.threadId);
      await runPromise(
        Effect.gen(function* () {
          const shell = yield* threads.getThreadShell(tid).pipe(Effect.orElseSucceed(() => null));
          if (shell === null || shell.activeRunId === null) return;
          yield* threads
            .dispatch({
              type: "thread.stop",
              commandId: CommandId.make(
                `mesh-fence-stop:${record.threadId}:epoch-${record.ownerEpoch}`,
              ),
              threadId: tid,
            })
            .pipe(Effect.ignore);
        }),
      );
    },
  });
  yield* Effect.addFinalizer(() => Effect.sync(stopWatcher));

  const leaseKey = (threadId: ThreadId) => threadOwnershipLeaseKey(threadId);

  const copyNonGitWorkspaceTree = Effect.fn("MeshContinuation.copyNonGitWorkspaceTree")(function* (
    sourceRoot: string,
    destinationRoot: string,
  ): Effect.fn.Return<void, MeshContinuationError> {
    const entries = yield* fs.readDirectory(sourceRoot).pipe(Effect.mapError(fromError));
    yield* fs.makeDirectory(destinationRoot, { recursive: true }).pipe(Effect.mapError(fromError));
    for (const entry of entries) {
      if (EXCLUDED_ARCHIVE_DIRS.has(entry) || entry.startsWith(".t3-")) continue;
      const srcPath = path.join(sourceRoot, entry);
      const dstPath = path.join(destinationRoot, entry);
      const info = yield* fs.stat(srcPath).pipe(Effect.mapError(fromError));
      if (info.type === "Directory") {
        yield* copyNonGitWorkspaceTree(srcPath, dstPath);
      } else if (info.type === "File") {
        yield* fs.copyFile(srcPath, dstPath).pipe(Effect.mapError(fromError));
      }
    }
  });

  const acquireOrBumpThreadOwnership = Effect.fn("MeshContinuation.acquireOrBumpThreadOwnership")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly targetEnvironmentId: EnvironmentId;
    }) {
      const now = yield* Clock.currentTimeMillis;
      const runtime = getActiveNatsRuntime();
      const key = leaseKey(input.threadId);
      let ownerEpoch: number;
      if (runtime?.kvThreadLeases !== null && runtime?.kvThreadLeases !== undefined) {
        const bucket = runtime.kvThreadLeases;
        const entry = yield* Effect.tryPromise({
          try: () => bucket.get(key),
          catch: () => "lease-missing" as const,
        }).pipe(Effect.option);
        let previous:
          | { readonly ownerEnvironmentId: string; readonly ownerEpoch: number }
          | undefined;
        const kvEntry = Option.isSome(entry) ? entry.value : null;
        if (kvEntry !== null) {
          const decoded = decodeThreadOwnershipLease(leaseCodec.decode(kvEntry.value));
          if (Option.isSome(decoded)) previous = decoded.value;
        }
        const rows = yield* sql<{ readonly owner_epoch: number }>`
          SELECT owner_epoch FROM mesh_thread_ownership_leases WHERE thread_id = ${input.threadId}
        `;
        ownerEpoch = nextThreadOwnershipEpoch({
          replicatedEpoch: previous?.ownerEpoch,
          persistedEpoch: rows[0]?.owner_epoch,
        });
        const value = leaseCodec.encode(
          encodeThreadOwnershipLease({
            threadId: String(input.threadId),
            ownerEnvironmentId: input.targetEnvironmentId,
            ownerEpoch,
          }),
        );
        const updated = yield* Effect.tryPromise({
          try: () =>
            kvEntry !== null
              ? bucket.update(key, value, kvEntry.revision)
              : bucket.create(key, value),
          catch: () => "lease-cas-failed" as const,
        }).pipe(Effect.option);
        if (Option.isNone(updated))
          return yield* fail(
            "Another node changed thread ownership during takeover. Retry the restore.",
          );
      } else {
        const rows = yield* sql<{ readonly owner_epoch: number }>`
          INSERT INTO mesh_thread_ownership_leases(thread_id, owner_environment_id, owner_epoch, updated_at)
          VALUES (${input.threadId}, ${input.targetEnvironmentId}, 1, ${now})
          ON CONFLICT(thread_id) DO UPDATE SET
            owner_environment_id = excluded.owner_environment_id,
            owner_epoch = mesh_thread_ownership_leases.owner_epoch + 1,
            updated_at = excluded.updated_at
          RETURNING owner_epoch
        `;
        ownerEpoch = rows[0]!.owner_epoch;
      }
      const applied = yield* sql<{ readonly owner_epoch: number }>`
        INSERT INTO mesh_thread_ownership_leases(thread_id, owner_environment_id, owner_epoch, updated_at)
        VALUES (${input.threadId}, ${input.targetEnvironmentId}, ${ownerEpoch}, ${now})
        ON CONFLICT(thread_id) DO UPDATE SET
          owner_environment_id = excluded.owner_environment_id,
          owner_epoch = excluded.owner_epoch,
          updated_at = excluded.updated_at
        WHERE excluded.owner_epoch > mesh_thread_ownership_leases.owner_epoch
           OR (excluded.owner_epoch = mesh_thread_ownership_leases.owner_epoch
               AND excluded.owner_environment_id = mesh_thread_ownership_leases.owner_environment_id)
        RETURNING owner_epoch
      `;
      if (
        applied.length === 0 ||
        !recordThreadOwnershipInMemory({
          threadId: String(input.threadId),
          ownerEnvironmentId: input.targetEnvironmentId,
          ownerEpoch,
        })
      ) {
        return yield* fail("Thread ownership changed during takeover.");
      }
      return { ownerEnvironmentId: input.targetEnvironmentId, ownerEpoch };
    },
  );

  const readThreadOwnership = Effect.fn("MeshContinuation.readThreadOwnership")(function* (
    threadId: ThreadId,
  ) {
    const runtime = getActiveNatsRuntime();
    if (runtime?.kvThreadLeases !== null && runtime?.kvThreadLeases !== undefined) {
      const entry = yield* Effect.tryPromise({
        try: () => runtime.kvThreadLeases!.get(leaseKey(threadId)),
        catch: () => "lease-missing" as const,
      }).pipe(Effect.option);
      const kvEntry = Option.isSome(entry) ? entry.value : null;
      if (kvEntry !== null) {
        const decoded = decodeThreadOwnershipLease(leaseCodec.decode(kvEntry.value));
        if (Option.isSome(decoded)) {
          recordThreadOwnershipInMemory({
            threadId: String(threadId),
            ownerEnvironmentId: decoded.value.ownerEnvironmentId,
            ownerEpoch: decoded.value.ownerEpoch,
          });
          return decoded.value;
        }
      }
    }
    const cached = getCachedThreadOwnership(threadId);
    if (cached !== null) {
      return { ownerEnvironmentId: cached.ownerEnvironmentId, ownerEpoch: cached.ownerEpoch };
    }
    const rows = yield* sql<{
      readonly owner_environment_id: EnvironmentId;
      readonly owner_epoch: number;
    }>`SELECT owner_environment_id, owner_epoch FROM mesh_thread_ownership_leases WHERE thread_id = ${threadId}`;
    return rows[0] === undefined
      ? null
      : { ownerEnvironmentId: rows[0].owner_environment_id, ownerEpoch: rows[0].owner_epoch };
  });

  const verifyThreadOwnership = Effect.fn("MeshContinuation.verifyThreadOwnership")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly expectedEnvironmentId: EnvironmentId;
      readonly minEpoch?: number;
    }) {
      const owner = yield* readThreadOwnership(input.threadId);
      return (
        owner !== null &&
        owner.ownerEnvironmentId === input.expectedEnvironmentId &&
        owner.ownerEpoch >= (input.minEpoch ?? 0)
      );
    },
  );

  const isThreadFencedOut = Effect.fn("MeshContinuation.isThreadFencedOut")(function* (
    threadId: ThreadId,
  ) {
    const owner = yield* readThreadOwnership(threadId);
    return owner !== null && owner.ownerEnvironmentId !== (yield* identity.getEnvironmentId);
  });
  const restoring = yield* Semaphore.make(1);

  const runGit = (cwd: string, args: ReadonlyArray<string>) =>
    git
      .execute({ operation: "mesh continuation", cwd, args, timeoutMs: 90_000 })
      .pipe(Effect.map((result) => result.stdout.trim()));
  const runGitRaw = (cwd: string, args: ReadonlyArray<string>) =>
    git
      .execute({ operation: "mesh continuation", cwd, args, timeoutMs: 90_000 })
      .pipe(Effect.map((result) => result.stdout));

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
      let nonGitWorkspace = false;
      const isGitRepo = yield* checkpoints.isGitRepository(cwd);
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
        const workspacePatch = yield* runGitRaw(cwd, ["diff", "--binary", checkpoint.ref, "--"]);
        yield* fs.writeFileString(path.join(stage, workspacePatchFile), workspacePatch);
        const untrackedFiles = (yield* runGitRaw(cwd, [
          "ls-files",
          "--others",
          "--exclude-standard",
          "-z",
        ]))
          .split("\0")
          .filter(Boolean);
        for (const relativeFile of untrackedFiles) {
          const normalized = path.normalize(relativeFile);
          if (
            normalized === ".." ||
            normalized.startsWith(`..${path.sep}`) ||
            path.isAbsolute(normalized)
          )
            return yield* fail("Git returned an untracked path outside the workspace.");
          const source = path.join(cwd, normalized);
          const realSource = yield* fs.realPath(source);
          const relativeReal = path.relative(cwd, realSource);
          if (
            relativeReal === ".." ||
            relativeReal.startsWith(`..${path.sep}`) ||
            path.isAbsolute(relativeReal)
          )
            return yield* fail("An untracked workspace file resolves outside the project.");
          const target = path.join(stage, untrackedWorkspaceDirectory, normalized);
          yield* fs.makeDirectory(path.dirname(target), { recursive: true });
          yield* fs.copyFile(realSource, target);
        }
        workspace = { ref: checkpoint.ref, commit, base };
      } else if (input.includeWorkspace === true && !isGitRepo) {
        yield* copyNonGitWorkspaceTree(cwd, path.join(stage, nonGitWorkspaceDirectory));
        nonGitWorkspace = true;
      } else if (input.includeWorkspace === true && isGitRepo) {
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
        ...(nonGitWorkspace ? { nonGitWorkspace: true } : {}),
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

      // Fence the source thread ID so the old node freezes any background writes upon reconnect,
      // and also record ownership on the local continuation thread ID.
      const ownership = yield* acquireOrBumpThreadOwnership({
        threadId: manifest.sourceThreadId,
        targetEnvironmentId: original,
      });
      yield* acquireOrBumpThreadOwnership({
        threadId,
        targetEnvironmentId: original,
      });

      let worktree: { readonly path: string; readonly branch: string } | undefined;
      let isolatedNonGitDir: string | undefined;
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
          const safeThreadId = String(threadId).replace(/[^a-zA-Z0-9._-]/g, "_");
          const branch = `mesh-recovery/${safeThreadId}-epoch-${ownership.ownerEpoch}`;
          const isolatedPath = path.join(
            path.dirname(cwd),
            "mesh-takeover",
            `${safeThreadId}-epoch-${ownership.ownerEpoch}`,
          );
          const created = yield* workflows.createWorktree({
            cwd,
            refName: snapshot.base,
            newRefName: branch,
            baseRefName: snapshot.base,
            path: isolatedPath,
          });
          worktree = { path: created.worktree.path, branch };
          const restored = yield* checkpoints.restoreCheckpoint({
            cwd: worktree.path,
            checkpointRef: CheckpointRef.make(snapshot.commit),
          });
          if (!restored) return yield* fail("Could not restore the workspace checkpoint.");
          const patchFile = path.join(input.directory, workspacePatchFile);
          if (yield* fs.exists(patchFile)) {
            yield* runGit(worktree.path, ["apply", "--binary", patchFile]);
          }
          const untrackedRoot = path.join(input.directory, untrackedWorkspaceDirectory);
          if (yield* fs.exists(untrackedRoot)) {
            const relativeFiles = yield* fs.readDirectory(untrackedRoot, { recursive: true });
            for (const relativeFile of relativeFiles) {
              const normalized = path.normalize(relativeFile);
              if (
                normalized === ".." ||
                normalized.startsWith(`..${path.sep}`) ||
                path.isAbsolute(normalized)
              )
                return yield* fail("The checkpoint contains an invalid untracked workspace path.");
              const source = path.join(untrackedRoot, normalized);
              if ((yield* fs.stat(source)).type === "Directory") continue;
              const destination = path.join(worktree.path, normalized);
              if (yield* fs.exists(destination)) {
                return yield* fail(`The recovered untracked file conflicts with ${normalized}.`);
              }
              yield* fs.makeDirectory(path.dirname(destination), { recursive: true });
              yield* fs.copyFile(source, destination);
            }
          }
        } else if (manifest.nonGitWorkspace === true) {
          const archiveRoot = path.join(input.directory, nonGitWorkspaceDirectory);
          if (yield* fs.exists(archiveRoot)) {
            const safeThreadId = String(threadId).replace(/[^a-zA-Z0-9._-]/g, "_");
            isolatedNonGitDir = path.join(
              path.dirname(cwd),
              "mesh-takeover",
              `${safeThreadId}-epoch-${ownership.ownerEpoch}`,
            );
            yield* copyNonGitWorkspaceTree(archiveRoot, isolatedNonGitDir);
            worktree = { path: isolatedNonGitDir, branch: "" };
          }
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
              : {
                  type: "existing_worktree",
                  worktreePath: worktree.path,
                  ...(worktree.branch ? { branch: worktree.branch } : {}),
                },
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
            if (isolatedNonGitDir !== undefined) {
              yield* fs
                .remove(isolatedNonGitDir, { recursive: true })
                .pipe(Effect.ignore({ log: true }));
            } else if (worktree !== undefined) {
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

  const isOriginEnvironmentOnline = Effect.fn("MeshContinuation.isOriginEnvironmentOnline")(
    function* (originEnvironmentId: EnvironmentId) {
      if (originOnlineProbeOverrideForTests !== null) {
        return yield* Effect.promise(async () =>
          Boolean(await originOnlineProbeOverrideForTests!(originEnvironmentId)),
        );
      }
      const candidateUrls = new Set<string>();
      if (Option.isSome(serverConfigOption)) {
        const announcements = listKnownClusterNodeAnnouncements(serverConfigOption.value.stateDir);
        for (const announcement of announcements) {
          if (announcement.environmentId !== originEnvironmentId) continue;
          for (const url of announcement.endpoints) {
            if (url.trim()) candidateUrls.add(url.trim().replace(/\/+$/, ""));
          }
        }
      }
      if (Option.isSome(peerLinksOption)) {
        const storedLinks = yield* peerLinksOption.value.listStored.pipe(
          Effect.orElseSucceed(() => []),
        );
        for (const link of storedLinks) {
          if (link.environmentId !== originEnvironmentId) continue;
          for (const baseUrl of link.urls) {
            if (baseUrl?.trim()) candidateUrls.add(baseUrl.trim().replace(/\/+$/, ""));
          }
        }
      }
      if (Option.isSome(httpClientOption) && candidateUrls.size > 0) {
        for (const baseUrl of candidateUrls) {
          const matched = yield* httpClientOption.value
            .get(`${baseUrl}/.well-known/t3/environment`, {
              headers: { accept: "application/json" },
            })
            .pipe(
              Effect.flatMap((res) =>
                res.status >= 200 && res.status < 300
                  ? res.text.pipe(
                      Effect.map((raw) => {
                        const decoded = decodeOriginEnvironmentDescriptor(raw);
                        return Option.isSome(decoded)
                          ? !decoded.value.environmentId ||
                              decoded.value.environmentId === originEnvironmentId
                          : true;
                      }),
                    )
                  : Effect.succeed(false),
              ),
              Effect.timeoutOption(Duration.millis(1_500)),
              Effect.map((opt) => Option.isSome(opt) && opt.value),
              Effect.orElseSucceed(() => false),
            );
          if (matched) return true;
        }
      }

      const runtime = getActiveNatsRuntime();
      if (runtime?.nc && !runtime.nc.isClosed()) {
        const sanitized = String(originEnvironmentId).replace(/[^a-zA-Z0-9._-]/g, "_");
        const probePayload = leaseCodec.encode(
          encodeNatsHealthProbeRequest({
            method: "GET",
            path: "/api/health",
            headers: { accept: "application/json" },
          }),
        );
        const natsReachable = yield* Effect.promise(async () => {
          try {
            const msg = await runtime.nc.request(`t3.gateway.http.${sanitized}`, probePayload, {
              timeout: 1_200,
            });
            const decoded = decodeNatsHealthProbeResponse(leaseCodec.decode(msg.data));
            return (
              Option.isSome(decoded) &&
              typeof decoded.value.status === "number" &&
              decoded.value.status >= 200 &&
              decoded.value.status < 500
            );
          } catch {
            return false;
          }
        });
        if (natsReachable) return true;
      }

      const natsStatus = getNatsMeshStatus();
      if (
        natsStatus.connected &&
        candidateUrls.size === 0 &&
        natsStatus.onlineNodes.some((node) => node.nodeId === originEnvironmentId)
      ) {
        return true;
      }
      return false;
    },
  );

  const forkContinueOfflineThread = Effect.fn("MeshContinuation.forkContinueOfflineThread")(
    function* (input: MeshOfflineThreadForkInput) {
      const selfId = yield* identity.getEnvironmentId;
      if (input.originEnvironmentId === selfId) {
        return yield* fail("Choose another node to take over an offline thread.");
      }
      if (input.fenceSourceThread === false) {
        return yield* fail(
          "Offline session takeover requires split-brain source thread fencing (fenceSourceThread cannot be false).",
        );
      }
      if (yield* isOriginEnvironmentOnline(input.originEnvironmentId)) {
        return yield* fail(
          `Origin environment ${input.originEnvironmentId} is currently online; offline session takeover is only allowed when the source node is unreachable.`,
        );
      }
      if (Option.isNone(replicationOption)) {
        return yield* fail("Mesh event replication is unavailable on this node.");
      }
      const cachedProjection = yield* replicationOption.value
        .readCachedThreadProjection(input.originEnvironmentId, input.sourceThreadId)
        .pipe(Effect.mapError(fromError));
      if (cachedProjection === null) {
        return yield* fail(
          `No replicated offline projection found for thread ${input.sourceThreadId} from ${input.originEnvironmentId}.`,
        );
      }
      const project = yield* projects.getById(input.projectId);
      if (Option.isNone(project)) {
        return yield* fail("Choose a valid project on this node.");
      }
      const ownership = yield* acquireOrBumpThreadOwnership({
        threadId: input.sourceThreadId,
        targetEnvironmentId: selfId,
      });
      const targetThreadId = ThreadId.make(
        `mesh-offline-fork:${input.sourceThreadId}:epoch-${Math.max(1, ownership.ownerEpoch)}`,
      );
      const existing = yield* threads.getThreadShell(targetThreadId);
      if (existing !== null) {
        return {
          threadId: targetThreadId,
          ownerEpoch: ownership.ownerEpoch,
          replicatedMessageCount: cachedProjection.messages.length,
        };
      }
      const latestRunId =
        cachedProjection.runs.at(-1)?.id ?? RunId.make(`offline-recovery:${input.sourceThreadId}`);
      const handoffPrefix = formatPortableOfflineHistory(cachedProjection);
      const followUp =
        input.prompt ??
        "Please review the replicated conversation context above and continue seamlessly from where the offline node stopped.";
      let modelSelection = input.modelSelection ?? cachedProjection.thread.modelSelection;
      const runtimeProviders = Option.isSome(providerRegistryOption)
        ? yield* providerRegistryOption.value.getProviders.pipe(Effect.orElseSucceed(() => []))
        : [];
      const requestedInstance = yield* instances
        .getInstance(modelSelection.instanceId)
        .pipe(Effect.orElseSucceed(() => undefined));
      const requestedRuntimeReady =
        runtimeProviders.length === 0
          ? Boolean(requestedInstance?.enabled)
          : isProviderLocallyReady(runtimeProviders, modelSelection.instanceId);
      if (!requestedInstance || !requestedInstance.enabled || !requestedRuntimeReady) {
        const readyRuntimeProvider =
          runtimeProviders.find(
            (entry) =>
              entry.instanceId === MESH_CODEX.instanceId &&
              isProviderLocallyReady(runtimeProviders, entry.instanceId),
          ) ??
          runtimeProviders.find((entry) =>
            isProviderLocallyReady(runtimeProviders, entry.instanceId),
          );
        const allInstances = yield* instances.listInstances.pipe(Effect.orElseSucceed(() => []));
        const fallbackInstance =
          (readyRuntimeProvider
            ? allInstances.find((entry) => entry.instanceId === readyRuntimeProvider.instanceId)
            : undefined) ??
          allInstances.find(
            (entry) => entry.enabled && entry.instanceId === MESH_CODEX.instanceId,
          ) ??
          allInstances.find((entry) => entry.enabled);
        if (fallbackInstance) {
          const matchingRuntime = runtimeProviders.find(
            (entry) => entry.instanceId === fallbackInstance.instanceId,
          );
          const preferredModel =
            matchingRuntime?.models.find((m) => m.slug === modelSelection.model)?.slug ??
            matchingRuntime?.models[0]?.slug ??
            (fallbackInstance.driverKind === "codex" ? "gpt-5.4" : modelSelection.model);
          modelSelection = {
            instanceId: fallbackInstance.instanceId,
            model: preferredModel,
          };
        }
      }
      yield* launch
        .launch({
          commandId: CommandId.make(
            `mesh-offline-fork:${input.originEnvironmentId}:${input.sourceThreadId}:${ownership.ownerEpoch}`,
          ),
          threadId: targetThreadId,
          projectId: input.projectId,
          title: `${cachedProjection.thread.title} (接管)`,
          recoveredFrom: {
            environmentId: input.originEnvironmentId,
            threadId: input.sourceThreadId,
            runId: latestRunId,
            title: cachedProjection.thread.title,
          },
          modelSelection,
          runtimeMode: cachedProjection.thread.runtimeMode,
          interactionMode: cachedProjection.thread.interactionMode,
          workspaceStrategy: { type: "root" },
          initialMessage: {
            text: `${handoffPrefix}\n---\n### Continuation Request\n${followUp}`,
            attachments: [],
          },
          createdBy: "user",
          creationSource: "server",
        })
        .pipe(Effect.mapError((cause) => fail(cause.message)));

      return {
        threadId: targetThreadId,
        ownerEpoch: ownership.ownerEpoch,
        replicatedMessageCount: cachedProjection.messages.length,
      };
    },
    restoring.withPermit,
    Effect.mapError(fromError),
  );

  const checkWriterAccessInTransaction = (input: {
    readonly threadId: ThreadId;
    readonly writeKind: WriterWriteKind;
    readonly commandType?: string;
  }) =>
    checkLocalThreadWritableInTransaction(sql, {
      ...input,
      localEnvironmentId: localEnvId,
    });

  const assertWriterAccessInTransaction = (input: {
    readonly threadId: ThreadId;
    readonly writeKind: WriterWriteKind;
    readonly commandType?: string;
  }) =>
    assertLocalThreadWritableInTransaction(sql, {
      ...input,
      localEnvironmentId: localEnvId,
    });

  const getWriterHandoffRecord = (threadId: ThreadId) =>
    readWriterHandoffInTransaction(sql, threadId);

  const getWriterSubscriptionCursorReset = (input: {
    readonly threadId: ThreadId;
    readonly clientWriterGeneration: number;
    readonly clientAfterSequence: number;
  }) => getSubscriptionCursorResetInTransaction(sql, input);

  const lookupWriterCommandReceipt = (threadId: ThreadId, commandId: CommandId) =>
    lookupCommandReceiptInTransaction(sql, { threadId, commandId });

  return {
    exportCheckpoint,
    restoreCheckpoint,
    forkContinueOfflineThread,
    acquireOrBumpThreadOwnership,
    verifyThreadOwnership,
    isThreadFencedOut,
    checkWriterAccessInTransaction,
    assertWriterAccessInTransaction,
    getWriterHandoffRecord,
    getWriterSubscriptionCursorReset,
    lookupWriterCommandReceipt,
  };
});

export class MeshContinuationService extends Context.Service<
  MeshContinuationService,
  Effect.Success<typeof make>
>()("t3/mesh/MeshContinuationService") {}

export const layer = Layer.effect(MeshContinuationService, make).pipe(
  Layer.provide(ThreadCommandExecutor.layer),
);
