import {
  CommandId,
  EnvironmentId,
  MESH_CODEX,
  MeshContinuationNativeId,
  OrchestrationV2DomainEventJson,
  type ProjectId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ApplicationEvents from "../persistence/OrchestrationEventStore.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderInstances from "../provider/ProviderInstanceRegistry.ts";
import { readKnownNodeTrustGuard } from "./MeshKnownNodeStore.ts";
import * as MeshSessionReplicaHttp from "./MeshSessionReplicaHttp.ts";
import {
  isHomeEnvironment,
  MeshSessionReplicaError,
  type NativeThreadId,
  type ReplicaAttachmentDependency,
  type ReplicaBoundary,
  type ReplicaCandidateNode,
  type ReplicaCommandReceipt,
  type ReplicaHistoryMessage,
  type ReplicaNodeRole,
  type ReplicaPendingWorkItem,
  type ReplicaT3HistoryRecord,
  type ReplicaWorkspaceBinding,
  type RolloutFileName,
} from "./MeshSessionReplicaProtocol.ts";
import {
  inspectRolloutFile,
  sha256Hex,
  type RolloutNativeSummary,
} from "./MeshSessionReplicaRollout.ts";
import * as MeshSessionReplicaService from "./MeshSessionReplicaService.ts";
import * as MeshSessionReplicaStore from "./MeshSessionReplicaStore.ts";

const matchNativeId = Schema.is(MeshContinuationNativeId);
const encodeUnknownJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const encodeApplicationEvent = Schema.encodeEffect(
  Schema.fromJsonString(OrchestrationV2DomainEventJson),
);

interface ReceiptRow {
  readonly command_id: string;
  readonly result_sequence: number;
  readonly status: string;
  readonly accepted_at: string;
}

interface ProjectWorkspaceRow {
  readonly workspace_root: string;
}

export interface MeshSessionReplicaLiveOptions {
  readonly rootDir?: string;
  readonly localRole?: ReplicaNodeRole;
  readonly isHomeNode?: boolean;
  readonly homeEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly preferredNodes?: ReadonlyArray<EnvironmentId>;
  readonly secretName?: string;
  readonly encryptionKey?: Uint8Array;
  readonly chunkSizeBytes?: number;
  readonly maxResumeRounds?: number;
  readonly requestTimeoutMs?: number;
  readonly isHomeTarget?: (environmentId: EnvironmentId) => boolean;
  readonly transportOverride?: MeshSessionReplicaService.MeshSessionReplicaTransport;
}

export interface CompletedTurnHookInput {
  readonly threadId: ThreadId;
  readonly runId?: RunId;
  readonly preferredNodes?: ReadonlyArray<EnvironmentId>;
  readonly homeEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly candidatesOverride?: ReadonlyArray<ReplicaCandidateNode>;
}

export interface CollectedCompletedTurnSnapshot {
  readonly threadId: ThreadId;
  readonly nativeThreadId: NativeThreadId;
  readonly rolloutFile: RolloutFileName;
  readonly rolloutFilePath: string;
  readonly rolloutBytes: Uint8Array;
  readonly rolloutSummary: RolloutNativeSummary;
  readonly codexHome: string;
  readonly t3History: ReplicaT3HistoryRecord;
}

export type CompletedTurnHookResult =
  | {
      readonly status: "skipped";
      readonly retryable?: boolean;
      readonly reason: string;
    }
  | MeshSessionReplicaService.ReplicateCompletedTurnResult;

export interface RecoverReplicaForContinuationInput {
  readonly threadId: ThreadId;
  readonly sourceEnvironmentId?: EnvironmentId;
  readonly targetCodexHome?: string;
}

function mapReceiptStatus(status: string): ReplicaCommandReceipt["status"] {
  if (status === "accepted") return "applied";
  if (status === "rejected") return "rejected";
  return "unknown";
}

function parseIsoMillis(raw: string, fallback: number): number {
  const parsed = DateTime.make(raw);
  return Option.isSome(parsed) ? DateTime.toEpochMillis(parsed.value) : fallback;
}

function computeProjectionDigest(input: {
  readonly threadId: ThreadId;
  readonly title: string;
  readonly boundary: ReplicaBoundary;
  readonly messages: ReadonlyArray<ReplicaHistoryMessage>;
  readonly applicationEvents: ReadonlyArray<string>;
  readonly commandReceipts: ReadonlyArray<ReplicaCommandReceipt>;
  readonly pendingWork: ReadonlyArray<ReplicaPendingWorkItem>;
  readonly workspaceBindings: ReadonlyArray<ReplicaWorkspaceBinding>;
  readonly attachmentDependencies: ReadonlyArray<ReplicaAttachmentDependency>;
}) {
  const serialized = encodeUnknownJson(input);
  return sha256Hex(new TextEncoder().encode(serialized));
}

export const layerMeshSessionReplicaServiceLive = (options?: MeshSessionReplicaLiveOptions) =>
  Layer.effect(
    MeshSessionReplicaService.MeshSessionReplicaService,
    Effect.gen(function* () {
      const serverConfig = yield* ServerConfig.ServerConfig;
      const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;
      const path = yield* Path.Path;
      const localEnvironmentId = yield* identity.getEnvironmentId;
      const transport =
        options?.transportOverride ??
        (yield* MeshSessionReplicaHttp.makePeerLinksReplicaTransport({
          stateDir: serverConfig.stateDir,
          ...(options?.homeEnvironmentIds === undefined
            ? {}
            : { homeEnvironmentIds: options.homeEnvironmentIds }),
          ...(options?.isHomeTarget === undefined ? {} : { isHomeTarget: options.isHomeTarget }),
          ...(options?.requestTimeoutMs === undefined
            ? {}
            : { timeoutMs: options.requestTimeoutMs }),
        }));
      return yield* MeshSessionReplicaService.makeMeshSessionReplicaService({
        rootDir:
          options?.rootDir ??
          path.join(serverConfig.stateDir, MeshSessionReplicaStore.MESH_SESSION_REPLICA_DIR_NAME),
        localEnvironmentId,
        ...(options?.homeEnvironmentIds === undefined
          ? {}
          : { homeEnvironmentIds: options.homeEnvironmentIds }),
        transport,
        ...(options?.chunkSizeBytes === undefined
          ? {}
          : { chunkSizeBytes: options.chunkSizeBytes }),
        ...(options?.maxResumeRounds === undefined
          ? {}
          : { maxResumeRounds: options.maxResumeRounds }),
      });
    }),
  );

export const makeMeshSessionReplicaCoordinator = Effect.fn("MeshSessionReplicaCoordinator.make")(
  function* (options?: MeshSessionReplicaLiveOptions) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const serverConfig = yield* ServerConfig.ServerConfig;
    const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const instances = yield* ProviderInstances.ProviderInstanceRegistry;
    const peerLinks = yield* PeerLinks.PeerLinks;
    const store = yield* MeshSessionReplicaStore.MeshSessionReplicaStore;
    const service = yield* MeshSessionReplicaService.MeshSessionReplicaService;
    const sqlOpt = yield* Effect.serviceOption(SqlClient.SqlClient);
    const eventStoreOpt = yield* Effect.serviceOption(ApplicationEvents.OrchestrationEventStore);
    const projectServiceOpt = yield* Effect.serviceOption(ProjectService.ProjectService);
    const localEnvironmentId = yield* identity.getEnvironmentId;
    const threadLocks = yield* KeyedLock.make<ThreadId>();

    const configuredHomes = new Set<EnvironmentId>(options?.homeEnvironmentIds ?? []);

    const isSameOrInsidePath = (candidatePath: string, forbiddenRoot: string): boolean => {
      const resolvedCandidate = path.resolve(candidatePath);
      const resolvedRoot = path.resolve(forbiddenRoot);
      const relative = path.relative(resolvedRoot, resolvedCandidate);
      return (
        relative === "" ||
        (relative !== ".." && !relative.startsWith(".." + path.sep) && !path.isAbsolute(relative))
      );
    };

    const sanitizeWorkspaceCwd = (
      candidate: string | null | undefined,
      forbiddenRoots: ReadonlyArray<string>,
    ): string | null => {
      const trimmed = candidate?.trim() ?? "";
      if (trimmed.length === 0) return null;
      if (forbiddenRoots.some((root) => isSameOrInsidePath(trimmed, root))) {
        return null;
      }
      return trimmed;
    };

    const resolveProjectWorkspaceRoot = Effect.fnUntraced(function* (projectId: ProjectId) {
      if (Option.isSome(projectServiceOpt)) {
        const found = yield* projectServiceOpt.value
          .getById(projectId)
          .pipe(Effect.orElseSucceed(() => Option.none()));
        if (Option.isSome(found) && found.value.workspaceRoot.trim().length > 0) {
          return found.value.workspaceRoot;
        }
      }
      if (Option.isSome(sqlOpt)) {
        const rows = yield* sqlOpt.value<ProjectWorkspaceRow>`
          SELECT workspace_root
          FROM projection_projects
          WHERE project_id = ${projectId} AND deleted_at IS NULL
          LIMIT 1
        `.pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<ProjectWorkspaceRow>));
        const root = rows[0]?.workspace_root?.trim() ?? "";
        if (root.length > 0) return root;
      }
      return null;
    });

    const loadApplicationEvents = Effect.fnUntraced(function* (
      threadId: ThreadId,
      throughSequence: number,
    ): Effect.fn.Return<ReadonlyArray<string>, MeshSessionReplicaError> {
      const readRows = Option.isSome(eventStoreOpt)
        ? eventStoreOpt.value.readAgentEvents({ threadId, throughSequence }).pipe(Stream.runCollect)
        : Option.isSome(sqlOpt)
          ? Effect.gen(function* () {
              const events = yield* ApplicationEvents.OrchestrationEventStore;
              return yield* events
                .readAgentEvents({ threadId, throughSequence })
                .pipe(Stream.runCollect);
            }).pipe(
              Effect.provide(ApplicationEvents.layer),
              Effect.provideService(SqlClient.SqlClient, sqlOpt.value),
            )
          : null;
      if (readRows === null) {
        return yield* new MeshSessionReplicaError({
          stage: "inspect",
          threadId,
          reason: "Application event storage is unavailable.",
        });
      }
      const rows = yield* readRows.pipe(
        Effect.mapError(
          (cause) =>
            new MeshSessionReplicaError({
              stage: "inspect",
              threadId,
              reason: "Could not load application events.",
              cause,
            }),
        ),
      );
      if (
        rows.length === 0 ||
        rows[0]?.event.type !== "thread.created" ||
        rows.some((row) => row.event.threadId !== threadId)
      ) {
        return yield* new MeshSessionReplicaError({
          stage: "inspect",
          threadId,
          reason: "Application event history is missing or incomplete.",
        });
      }
      return yield* Effect.forEach(rows, (row) => encodeApplicationEvent(row.event)).pipe(
        Effect.mapError(
          (cause) =>
            new MeshSessionReplicaError({
              stage: "inspect",
              threadId,
              reason: "Could not encode application events.",
              cause,
            }),
        ),
      );
    });

    const loadCommandReceipts = Effect.fnUntraced(function* (
      threadId: ThreadId,
      fallbackTimestamp: number,
    ): Effect.fn.Return<ReadonlyArray<ReplicaCommandReceipt>, MeshSessionReplicaError> {
      if (Option.isNone(sqlOpt))
        return yield* new MeshSessionReplicaError({
          stage: "inspect",
          threadId,
          reason: "Command receipt storage is unavailable.",
        });
      const sql = sqlOpt.value;
      const rows = yield* sql<ReceiptRow>`
      SELECT command_id, result_sequence, status, accepted_at
      FROM orchestration_command_receipts
      WHERE aggregate_kind = 'thread' AND aggregate_id = ${threadId}
      ORDER BY result_sequence ASC
    `.pipe(
        Effect.mapError(
          (cause) =>
            new MeshSessionReplicaError({
              stage: "inspect",
              threadId,
              reason: "Could not load command receipts.",
              cause,
            }),
        ),
      );
      return rows.map((row) => ({
        commandId: CommandId.make(row.command_id),
        resultSequence: Math.max(0, Math.trunc(row.result_sequence)),
        status: mapReceiptStatus(row.status),
        recordedAt: parseIsoMillis(row.accepted_at, fallbackTimestamp),
      }));
    });

    const resolveLocalCodexTools = Effect.fnUntraced(function* (threadId: ThreadId) {
      const instance = yield* instances.getInstance(MESH_CODEX.instanceId).pipe(
        Effect.mapError(
          (cause) =>
            new MeshSessionReplicaError({
              stage: "inspect",
              reason: "Could not query managed Codex provider instance.",
              threadId,
              cause,
            }),
        ),
      );
      if (instance?.workspaceTools === undefined || !instance.enabled) {
        return null;
      }
      return instance.workspaceTools;
    });

    const captureCompletedTurnSnapshot = Effect.fnUntraced(function* (input: {
      readonly threadId: ThreadId;
      readonly runId?: RunId;
    }): Effect.fn.Return<
      | { readonly ok: true; readonly snapshot: CollectedCompletedTurnSnapshot }
      | { readonly ok: false; readonly retryable?: boolean; readonly reason: string },
      MeshSessionReplicaError
    > {
      const records = yield* threads
        .getThreadRecords(input.threadId, [
          "providerThreads",
          "runs",
          "messages",
          "runtimeRequests",
          "subagents",
          "checkpointScopes",
        ])
        .pipe(
          Effect.mapError(
            (cause) =>
              new MeshSessionReplicaError({
                stage: "inspect",
                reason: "Could not read thread records for session replication.",
                threadId: input.threadId,
                cause,
              }),
          ),
        );
      if (records.thread.deletedAt !== null) {
        return { ok: false, reason: "Thread is deleted." };
      }

      const sortedRuns = records.runs.toSorted((a, b) => b.ordinal - a.ordinal);
      const targetRun =
        input.runId !== undefined
          ? sortedRuns.find((run) => run.id === input.runId)
          : sortedRuns[0];
      if (targetRun === undefined) {
        return { ok: false, reason: "No runs found for thread." };
      }
      if (targetRun !== sortedRuns[0] || targetRun.status !== "completed") {
        return { ok: false, reason: `Run ${targetRun.id} is not completed (${targetRun.status}).` };
      }
      if (
        targetRun.providerInstanceId !== MESH_CODEX.instanceId ||
        targetRun.modelSelection.instanceId !== MESH_CODEX.instanceId
      ) {
        return { ok: false, reason: "Completed run is not a managed Codex turn." };
      }

      const providerThread = records.providerThreads.find(
        (item) => item.id === targetRun.providerThreadId,
      );
      const nativeIdRaw = providerThread?.nativeThreadRef?.nativeId;
      if (
        providerThread?.providerInstanceId !== MESH_CODEX.instanceId ||
        !matchNativeId(nativeIdRaw)
      ) {
        return { ok: false, reason: "Completed run has no valid Codex native thread id." };
      }
      const nativeThreadId: NativeThreadId = nativeIdRaw;

      const tools = yield* resolveLocalCodexTools(input.threadId);
      if (tools === null) {
        return {
          ok: false,
          retryable: true,
          reason: "Managed Codex workspace tools are unavailable.",
        };
      }
      const rolloutPathRaw = yield* tools.nativeThreadPath(nativeThreadId).pipe(
        Effect.mapError(
          (cause) =>
            new MeshSessionReplicaError({
              stage: "inspect",
              reason: "Could not locate Codex rollout file for native thread.",
              threadId: input.threadId,
              cause,
            }),
        ),
      );
      if (!rolloutPathRaw) {
        return {
          ok: false,
          retryable: true,
          reason: "Codex rollout file does not exist for native thread.",
        };
      }
      const [sessionsRoot, sourcePath] = yield* Effect.all([
        fs.realPath(path.join(tools.codexHome, "sessions")),
        fs.realPath(rolloutPathRaw),
      ]).pipe(
        Effect.mapError(
          (cause) =>
            new MeshSessionReplicaError({
              stage: "inspect",
              reason: "Could not resolve Codex sessions directory or rollout file path.",
              threadId: input.threadId,
              cause,
            }),
        ),
      );
      const resolvedCodexHome = yield* fs
        .realPath(tools.codexHome)
        .pipe(Effect.orElseSucceed(() => path.resolve(tools.codexHome)));
      const forbiddenCodexRoots = [tools.codexHome, resolvedCodexHome];
      const relative = path.relative(sessionsRoot, sourcePath);
      if (
        relative === "" ||
        relative === ".." ||
        relative.startsWith(".." + path.sep) ||
        path.isAbsolute(relative)
      ) {
        return yield* new MeshSessionReplicaError({
          stage: "inspect",
          reason: "Rollout path lies outside managed CODEX_HOME/sessions.",
          threadId: input.threadId,
        });
      }

      const completedAt = DateTime.toEpochMillis(targetRun.completedAt ?? targetRun.requestedAt);
      const snapshotMeta = yield* threads.getThreadSnapshot(input.threadId).pipe(
        Effect.mapError(
          (cause) =>
            new MeshSessionReplicaError({
              stage: "inspect",
              threadId: input.threadId,
              reason: "Could not read thread snapshot.",
              cause,
            }),
        ),
      );
      const commandReceipts = yield* loadCommandReceipts(input.threadId, completedAt);
      if (
        !snapshotMeta ||
        !Number.isSafeInteger(snapshotMeta.snapshotSequence) ||
        snapshotMeta.snapshotSequence < 0 ||
        commandReceipts.some((receipt) => receipt.resultSequence > snapshotMeta.snapshotSequence)
      )
        return yield* new MeshSessionReplicaError({
          stage: "inspect",
          threadId: input.threadId,
          reason: "Thread snapshot does not cover the command receipts.",
        });
      const eventSequence = snapshotMeta.snapshotSequence;
      const applicationEvents = yield* loadApplicationEvents(input.threadId, eventSequence);

      const statBefore = yield* fs.stat(sourcePath).pipe(
        Effect.mapError(
          (cause) =>
            new MeshSessionReplicaError({
              stage: "inspect",
              threadId: input.threadId,
              reason: "Could not stat Codex rollout file before reading.",
              cause,
            }),
        ),
      );
      const inspected = yield* inspectRolloutFile({
        filePath: sourcePath,
        expectedNativeThreadId: nativeThreadId,
      }).pipe(
        Effect.provideService(FileSystem.FileSystem, fs),
        Effect.provideService(Path.Path, path),
      );
      const statAfter = yield* fs.stat(sourcePath).pipe(
        Effect.mapError(
          (cause) =>
            new MeshSessionReplicaError({
              stage: "inspect",
              threadId: input.threadId,
              reason: "Could not stat Codex rollout file after reading.",
              cause,
            }),
        ),
      );
      if (
        statBefore.size !== BigInt(inspected.bytes.byteLength) ||
        statAfter.size !== BigInt(inspected.bytes.byteLength)
      ) {
        return {
          ok: false,
          retryable: true,
          reason: "Rollout file changed while capturing completed turn boundary.",
        };
      }
      const snapshotAfter = yield* threads.getThreadSnapshot(input.threadId).pipe(
        Effect.mapError(
          (cause) =>
            new MeshSessionReplicaError({
              stage: "inspect",
              threadId: input.threadId,
              reason: "Could not verify thread snapshot stability.",
              cause,
            }),
        ),
      );
      if (!snapshotAfter || snapshotAfter.snapshotSequence !== eventSequence) {
        return {
          ok: false,
          retryable: true,
          reason: "Thread state advanced while capturing completed turn boundary.",
        };
      }

      const boundary: ReplicaBoundary = {
        runId: targetRun.id,
        runOrdinal: targetRun.ordinal,
        eventSequence,
        completedAt,
      };

      const attachmentDependenciesMap = new Map<string, ReplicaAttachmentDependency>();
      const messages: Array<ReplicaHistoryMessage> = records.messages
        .toSorted(
          (a, b) => DateTime.toEpochMillis(a.createdAt) - DateTime.toEpochMillis(b.createdAt),
        )
        .map((message) => {
          const attachmentMediaIds: Array<string> = [];
          for (const attachment of message.attachments ?? []) {
            attachmentMediaIds.push(attachment.id);
            if (!attachmentDependenciesMap.has(attachment.id)) {
              attachmentDependenciesMap.set(attachment.id, {
                mediaId: attachment.id,
                ownerEnvironmentId: localEnvironmentId,
                mimeType: attachment.mimeType,
                byteSize: Math.max(0, Math.trunc(attachment.sizeBytes)),
              });
            }
          }
          return {
            id: message.id,
            role: message.role,
            text: message.text,
            createdAt: DateTime.toEpochMillis(message.createdAt),
            ...(attachmentMediaIds.length > 0 ? { attachmentMediaIds } : {}),
          };
        });

      const pendingWork: Array<ReplicaPendingWorkItem> = [];
      for (const req of records.runtimeRequests) {
        if (req.status !== "pending") continue;
        pendingWork.push({
          id: req.id,
          kind: req.kind === "user_input" ? "input" : "approval",
          summary: `Pending runtime request (${req.kind})`,
        });
      }
      for (const subagent of records.subagents) {
        if (subagent.status !== "pending" && subagent.status !== "running") continue;
        pendingWork.push({
          id: subagent.id,
          kind: "subagent",
          summary: subagent.title ?? subagent.prompt.slice(0, 120),
        });
      }
      for (const run of records.runs) {
        if (run.status !== "queued") continue;
        pendingWork.push({
          id: run.id,
          kind: "effect",
          summary: `Queued run #${run.ordinal}`,
        });
      }

      const workspaceBindings: Array<ReplicaWorkspaceBinding> = [];
      const seenBindings = new Set<string>();
      const checkpointCwd =
        records.checkpointScopes.find((scope) => scope.runId === targetRun.id)?.cwd ??
        records.checkpointScopes[0]?.cwd ??
        null;

      const resolveBindingCwd = Effect.fnUntraced(function* (binding: {
        readonly environmentId: EnvironmentId;
        readonly projectId: ProjectId;
        readonly isThreadProject: boolean;
      }) {
        if (binding.environmentId !== localEnvironmentId) {
          return null;
        }
        if (binding.isThreadProject) {
          const fromWorktree = sanitizeWorkspaceCwd(
            records.thread.worktreePath,
            forbiddenCodexRoots,
          );
          if (fromWorktree !== null) return fromWorktree;
          const fromCheckpoint = sanitizeWorkspaceCwd(checkpointCwd, forbiddenCodexRoots);
          if (fromCheckpoint !== null) return fromCheckpoint;
        }
        const fromProject = sanitizeWorkspaceCwd(
          yield* resolveProjectWorkspaceRoot(binding.projectId),
          forbiddenCodexRoots,
        );
        if (fromProject !== null) return fromProject;
        if (binding.isThreadProject) {
          return sanitizeWorkspaceCwd(inspected.summary.cwd, forbiddenCodexRoots);
        }
        return null;
      });

      const addBinding = (binding: ReplicaWorkspaceBinding) => {
        const key = `${binding.environmentId}:${binding.projectId}:${binding.cwd}`;
        if (seenBindings.has(key)) return;
        seenBindings.add(key);
        workspaceBindings.push(binding);
      };

      const primaryTarget =
        records.thread.primaryWorkspace != null
          ? {
              environmentId: records.thread.primaryWorkspace.environmentId,
              projectId: records.thread.primaryWorkspace.projectId,
              isThreadProject:
                records.thread.primaryWorkspace.environmentId === localEnvironmentId &&
                records.thread.primaryWorkspace.projectId === records.thread.projectId,
            }
          : {
              environmentId: localEnvironmentId,
              projectId: records.thread.projectId,
              isThreadProject: true,
            };
      const primaryCwd = yield* resolveBindingCwd(primaryTarget);
      if (primaryCwd !== null) {
        addBinding({
          environmentId: primaryTarget.environmentId,
          projectId: primaryTarget.projectId,
          cwd: primaryCwd,
          isPrimary: true,
        });
      }

      for (const extra of records.thread.additionalWorkspaces ?? []) {
        const extraCwd = yield* resolveBindingCwd({
          environmentId: extra.environmentId,
          projectId: extra.projectId,
          isThreadProject:
            extra.environmentId === localEnvironmentId &&
            extra.projectId === records.thread.projectId,
        });
        if (extraCwd !== null) {
          addBinding({
            environmentId: extra.environmentId,
            projectId: extra.projectId,
            cwd: extraCwd,
            isPrimary: false,
          });
        }
      }

      const attachmentDependencies = [...attachmentDependenciesMap.values()];
      const projectionDigest = computeProjectionDigest({
        threadId: records.thread.id,
        title: records.thread.title,
        boundary,
        messages,
        applicationEvents,
        commandReceipts,
        pendingWork,
        workspaceBindings,
        attachmentDependencies,
      });

      const t3History: ReplicaT3HistoryRecord = {
        version: 1,
        sourceEnvironmentId: localEnvironmentId,
        threadId: records.thread.id,
        title: records.thread.title,
        modelSelection: targetRun.modelSelection,
        boundary,
        messages,
        applicationEvents,
        projectionDigest,
        commandReceipts,
        pendingWork,
        workspaceBindings,
        attachmentDependencies,
      };

      return {
        ok: true,
        snapshot: {
          threadId: records.thread.id,
          nativeThreadId,
          rolloutFile: inspected.rolloutFile,
          rolloutFilePath: sourcePath,
          rolloutBytes: inspected.bytes,
          rolloutSummary: inspected.summary,
          codexHome: tools.codexHome,
          t3History,
        },
      };
    });

    const collectCompletedTurnSnapshot = Effect.fn(
      "MeshSessionReplicaCoordinator.collectCompletedTurnSnapshot",
    )(function* (input: {
      readonly threadId: ThreadId;
      readonly runId?: RunId;
    }): Effect.fn.Return<
      | { readonly ok: true; readonly snapshot: CollectedCompletedTurnSnapshot }
      | { readonly ok: false; readonly retryable?: boolean; readonly reason: string },
      MeshSessionReplicaError
    > {
      return yield* threadLocks.withLock(input.threadId, captureCompletedTurnSnapshot(input));
    });

    const discoverComputeCandidates = Effect.fnUntraced(function* (
      extraHomes?: ReadonlyArray<EnvironmentId>,
    ): Effect.fn.Return<ReadonlyArray<ReplicaCandidateNode>> {
      const enabled = yield* peerLinks.enabled;
      if (!enabled) return [];
      const [storedLinks, now] = yield* Effect.all([
        peerLinks.listStored.pipe(Effect.orElseSucceed(() => [])),
        DateTime.now,
      ]);
      const revoked = readKnownNodeTrustGuard(serverConfig.stateDir).revokedEnvironmentIds;
      const combinedHomes = new Set<EnvironmentId>([...configuredHomes, ...(extraHomes ?? [])]);

      const candidates: Array<ReplicaCandidateNode> = [];
      for (let index = 0; index < storedLinks.length; index += 1) {
        const peer = storedLinks[index]!;
        if (peer.environmentId === localEnvironmentId) continue;
        if (peer.access !== "full-access") continue;
        if (peer.expiresAt !== null && peer.expiresAt !== undefined) {
          const peerExpiry = DateTime.isDateTime(peer.expiresAt)
            ? peer.expiresAt
            : DateTime.makeUnsafe(peer.expiresAt);
          if (!DateTime.isGreaterThan(peerExpiry, now)) continue;
        }
        if (revoked.has(peer.environmentId)) continue;
        const peerIsHome =
          options?.isHomeTarget?.(peer.environmentId) === true ||
          isHomeEnvironment({
            environmentId: peer.environmentId,
            homeEnvironmentIds: combinedHomes,
          });
        if (peerIsHome) continue;
        candidates.push({
          environmentId: peer.environmentId,
          role: "compute",
          online: peer.lastError === null,
          fullAccess: true,
          hasNativeProvider: true,
          priority: Math.max(1, 100 - index),
          isHome: false,
        });
      }
      return candidates;
    });

    const onCompletedTurn = Effect.fn("MeshSessionReplicaCoordinator.onCompletedTurn")(function* (
      input: CompletedTurnHookInput,
    ): Effect.fn.Return<CompletedTurnHookResult, MeshSessionReplicaError> {
      if (store.isHomeRejected) {
        return {
          status: "skipped",
          reason: "Local node is a Home node and does not replicate raw native rollouts.",
        };
      }
      const combinedHomes = [
        ...new Set<EnvironmentId>([...configuredHomes, ...(input.homeEnvironmentIds ?? [])]),
      ];
      const candidates =
        input.candidatesOverride ?? (yield* discoverComputeCandidates(combinedHomes));
      if (
        !candidates.some(
          (candidate) => candidate.online && candidate.fullAccess && candidate.hasNativeProvider,
        )
      ) {
        return {
          status: "skipped",
          retryable: true,
          reason: "No eligible replica peer.",
        } satisfies CompletedTurnHookResult;
      }
      const captured = yield* threadLocks.withLock(
        input.threadId,
        captureCompletedTurnSnapshot({
          threadId: input.threadId,
          ...(input.runId === undefined ? {} : { runId: input.runId }),
        }),
      );
      if (!captured.ok) {
        return {
          status: "skipped",
          reason: captured.reason,
          ...(captured.retryable ? { retryable: true } : {}),
        } satisfies CompletedTurnHookResult;
      }
      const preferredNodes = input.preferredNodes ?? options?.preferredNodes;
      return yield* service.replicateCompletedTurn({
        threadId: captured.snapshot.threadId,
        nativeThreadId: captured.snapshot.nativeThreadId,
        rolloutFilePath: captured.snapshot.rolloutFilePath,
        rolloutSnapshot: {
          rolloutFile: captured.snapshot.rolloutFile,
          bytes: captured.snapshot.rolloutBytes,
          summary: captured.snapshot.rolloutSummary,
        },
        runStatus: "completed",
        t3History: captured.snapshot.t3History,
        candidates,
        ...(preferredNodes === undefined ? {} : { preferredNodes }),
        ...(combinedHomes.length === 0 ? {} : { homeEnvironmentIds: combinedHomes }),
      });
    });

    const recoverReplicaForContinuation = Effect.fn(
      "MeshSessionReplicaCoordinator.recoverReplicaForContinuation",
    )(function* (
      input: RecoverReplicaForContinuationInput,
    ): Effect.fn.Return<MeshSessionReplicaStore.RecoveredReplicaResult, MeshSessionReplicaError> {
      let sourceEnvironmentId = input.sourceEnvironmentId;
      if (sourceEnvironmentId === undefined) {
        const latest = yield* store.findLatestSnapshotForThread(input.threadId);
        if (latest === null) {
          return yield* new MeshSessionReplicaError({
            stage: "recover",
            reason: "No committed dual-history replica found for thread.",
            threadId: input.threadId,
          });
        }
        sourceEnvironmentId = latest.sourceEnvironmentId;
      }
      let targetCodexHome = input.targetCodexHome;
      if (targetCodexHome === undefined) {
        const tools = yield* resolveLocalCodexTools(input.threadId);
        if (tools === null) {
          return yield* new MeshSessionReplicaError({
            stage: "recover",
            reason: "Managed Codex is unavailable to provide target CODEX_HOME.",
            threadId: input.threadId,
          });
        }
        targetCodexHome = tools.codexHome;
      }
      return yield* store.recoverReplica({
        sourceEnvironmentId,
        threadId: input.threadId,
        targetCodexHome,
      });
    });

    return {
      onCompletedTurn,
      collectCompletedTurnSnapshot,
      recoverReplicaForContinuation,
      getLagStatus: service.getLagStatus,
      listLagStatuses: service.listLagStatuses,
      getSnapshot: store.getSnapshot,
      listSnapshots: store.listSnapshots,
      findLatestSnapshotForThread: store.findLatestSnapshotForThread,
      isHomeRejected: store.isHomeRejected,
    };
  },
);

export class MeshSessionReplicaCoordinator extends Context.Service<
  MeshSessionReplicaCoordinator,
  Effect.Success<ReturnType<typeof makeMeshSessionReplicaCoordinator>>
>()("t3/mesh/MeshSessionReplicaRuntime/MeshSessionReplicaCoordinator") {}

export const layerMeshSessionReplicaCoordinatorLive = (options?: MeshSessionReplicaLiveOptions) =>
  Layer.effect(MeshSessionReplicaCoordinator, makeMeshSessionReplicaCoordinator(options));

export const layerMeshSessionReplicaLive = (options?: MeshSessionReplicaLiveOptions) => {
  const storeAndService = Layer.merge(
    MeshSessionReplicaStore.layerMeshSessionReplicaStoreLive(options),
    layerMeshSessionReplicaServiceLive(options),
  );
  return layerMeshSessionReplicaCoordinatorLive(options).pipe(Layer.provideMerge(storeAndService));
};
