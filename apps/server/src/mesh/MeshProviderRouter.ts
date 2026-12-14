import {
  EnvironmentId,
  MeshControlPlaneError,
  type MeshProviderRoute,
  type MeshProviderRouteLease,
  type ModelSelection,
  OrchestrationV2ConversationMessage,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  OrchestrationV2ProviderThread as OrchestrationV2ProviderThreadSchema,
  OrchestrationV2ProviderTurn,
  OrchestrationV2RuntimeRequest,
  type ProjectId,
  ProviderInstanceId,
  type ProviderSessionId,
  ProviderThreadId,
  type ScopedProjectRef,
  type ServerProvider,
  type ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { buildProviderRoutes } from "./MeshNodeRegistry.ts";
import { fetchMeshPeerProviderCatalogs } from "./MeshPeerTransport.ts";
import * as MeshProviderRemoteClient from "./MeshProviderRemoteClient.ts";
import {
  normalizeMeshWorkspaceKey,
  resolveWorkerProjectId,
  selectMeshProviderRoute,
} from "./MeshProviderWorker.ts";

export function isProviderLocallyReady(
  providers: ReadonlyArray<ServerProvider>,
  instanceId: ProviderInstanceId,
): boolean {
  return providers.some(
    (provider) =>
      provider.instanceId === instanceId &&
      provider.enabled &&
      provider.installed &&
      provider.auth.status === "authenticated" &&
      provider.status === "ready",
  );
}

export interface MeshRemoteSessionOpenInput {
  readonly threadId: ThreadId;
  readonly providerSessionId: ProviderSessionId;
  readonly modelSelection: ModelSelection;
  readonly runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy;
  readonly resumeFromSession?: OrchestrationV2ProviderSession;
  readonly initialNativeThreadId?: string;
  readonly initialProviderItemIdentityVersion?: 2;
}

export interface MeshProviderRouterShape {
  readonly isLocallyReady: (instanceId: ProviderInstanceId) => Effect.Effect<boolean>;
  readonly listClusterRoutes: (input?: {
    readonly project?: ScopedProjectRef;
  }) => Effect.Effect<
    {
      readonly routes: ReadonlyArray<MeshProviderRoute>;
      readonly unavailableEnvironments: ReadonlyArray<EnvironmentId>;
    },
    MeshControlPlaneError
  >;
  readonly openRemoteSession: (input: {
    readonly projectId: ProjectId;
    readonly openInput: MeshRemoteSessionOpenInput;
  }) => Effect.Effect<
    ProviderAdapter.ProviderAdapterV2SessionRuntime,
    MeshControlPlaneError,
    Scope.Scope
  >;
}

export class MeshProviderRouter extends Context.Service<
  MeshProviderRouter,
  MeshProviderRouterShape
>()("t3/mesh/MeshProviderRouter") {}

export const RemoteProviderCapabilities: OrchestrationV2ProviderCapabilities = {
  sessions: {
    supportsMultipleProviderThreadsPerSession: false,
    supportsModelSwitchInSession: false,
    supportsProviderSwitchingViaHandoff: true,
    supportsRuntimeModeSwitchInSession: false,
    pendingRequestsSurviveRestart: false,
  },
  threads: {
    canCreateEmptyThread: true,
    canReadThreadSnapshot: true,
    canRollbackThread: true,
    canForkThread: true,
    canForkFromTurn: false,
    canForkWhileSourceRunning: false,
    canForkFromSubagentThread: false,
    exposesNativeThreadId: true,
  },
  turns: {
    exposesNativeTurnId: true,
    emitsTurnStarted: true,
    emitsTurnCompleted: true,
    supportsInterrupt: true,
    supportsNativeResume: false,
    supportsActiveSteering: true,
    activeSteeringDuringCompaction: false,
    supportsSteeringByInterruptRestart: true,
    supportsQueuedMessages: true,
    terminalStatusQuality: "strong",
  },
  streaming: {
    streamsAssistantText: true,
    streamsReasoning: true,
    streamsToolOutput: true,
    streamsPlanText: true,
    emitsMessageCompleted: true,
  },
  tools: {
    exposesToolItemIds: true,
    emitsToolStarted: true,
    emitsToolCompleted: true,
    emitsToolOutput: true,
    supportsMcpTools: true,
    supportsDynamicToolCallbacks: false,
  },
  approvals: {
    supportsCommandApproval: true,
    supportsFileReadApproval: true,
    supportsFileChangeApproval: true,
    supportsApplyPatchApproval: true,
    approvalsHaveNativeRequestIds: true,
    approvalCallbacksAreLiveOnly: true,
    approvalsCanOriginateFromSubagents: false,
  },
  planning: {
    emitsPlanUpdated: true,
    emitsTodoList: true,
    emitsProposedPlan: true,
    supportsStructuredQuestions: true,
    planDeltasHaveItemIds: true,
  },
  subagents: {
    supportsSubagents: false,
    exposesSubagentThreadIds: false,
    emitsSubagentLifecycle: false,
    canWaitForSubagents: false,
    canCloseSubagents: false,
    canForkSubagentThread: false,
  },
  context: {
    acceptsSystemContext: true,
    acceptsDeveloperContext: true,
    acceptsSyntheticUserContext: true,
    canGenerateSummaries: false,
    canConsumeHandoffSummaries: true,
    supportsDeltaHandoff: false,
    supportsFullThreadHandoff: true,
    maxRecommendedHandoffChars: null,
  },
  checkpointing: {
    appCanCheckpointFilesystem: false,
    supportsNestedCheckpointScopes: false,
    providerCanRollbackConversation: true,
    providerRollbackReturnsSnapshot: true,
    providerCanReadConversationSnapshot: true,
  },
  identity: {
    nativeThreadIds: "strong",
    nativeTurnIds: "strong",
    nativeItemIds: "strong",
    nativeRequestIds: "strong",
  },
  runtimePolicy: {
    enforcement: "client-boundary",
  },
};

const encodeProviderThread = Schema.encodeUnknownSync(
  Schema.toCodecJson(OrchestrationV2ProviderThreadSchema),
);
const decodeProviderThread = Schema.decodeUnknownSync(
  Schema.toCodecJson(OrchestrationV2ProviderThreadSchema),
);
const ProviderThreadSnapshotWire = Schema.Struct({
  providerThread: OrchestrationV2ProviderThreadSchema,
  providerTurns: Schema.Array(OrchestrationV2ProviderTurn),
  messages: Schema.Array(OrchestrationV2ConversationMessage),
  reasoningMessageIds: Schema.optional(Schema.Array(OrchestrationV2ConversationMessage.fields.id)),
  runtimeRequests: Schema.Array(OrchestrationV2RuntimeRequest),
  providerPayload: Schema.optional(Schema.Unknown),
});
const decodeThreadSnapshot = Schema.decodeUnknownSync(
  Schema.toCodecJson(ProviderThreadSnapshotWire),
);

function parseServerExecutionNodeId(executionNodeId: string): EnvironmentId | undefined {
  if (!executionNodeId.startsWith("server:")) return undefined;
  const raw = executionNodeId.slice("server:".length).trim();
  return raw.length > 0 ? EnvironmentId.make(raw) : undefined;
}

export function createRemoteSessionRuntime(input: {
  readonly ownerEnvironmentId: EnvironmentId;
  readonly workerEnvironmentId: EnvironmentId;
  readonly route: MeshProviderRoute;
  readonly projectId: ProjectId;
  readonly openInput: MeshRemoteSessionOpenInput;
  readonly remoteClient: MeshProviderRemoteClient.MeshProviderRemoteClient["Service"];
  readonly cancelRemoteOnClose?: boolean;
}): Effect.Effect<ProviderAdapter.ProviderAdapterV2SessionRuntime, never, Scope.Scope> {
  return Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const now = yield* DateTime.now;
    const eventQueue = yield* Queue.unbounded<
      ProviderAdapter.ProviderAdapterV2Event,
      ProviderAdapter.ProviderAdapterV2Error | Cause.Done
    >();
    const lastKnownLeaseIdRef = yield* Ref.make<string | undefined>(undefined);
    const activeTurnRef = yield* Ref.make<{
      readonly lease: MeshProviderRouteLease | undefined;
      readonly leaseReady: Deferred.Deferred<MeshProviderRouteLease, MeshControlPlaneError> | undefined;
      readonly fiber: Fiber.Fiber<void, never> | undefined;
    }>({ lease: undefined, leaseReady: undefined, fiber: undefined });
    const emptyTurnState = {
      lease: undefined,
      leaseReady: undefined,
      fiber: undefined,
    } as const;
    const runSync = Effect.runSyncWith(yield* Effect.context<never>());

    const detachOrCancelActiveLease = Effect.gen(function* () {
      const current = yield* Ref.getAndSet(activeTurnRef, emptyTurnState);
      if (input.cancelRemoteOnClose === true && current.lease !== undefined) {
        yield* input.remoteClient
          .cancel({
            environmentId: input.workerEnvironmentId,
            leaseId: current.lease.leaseId,
          })
          .pipe(Effect.ignoreCause);
      }
      if (current.fiber !== undefined) {
        yield* Fiber.interrupt(current.fiber).pipe(Effect.ignoreCause);
      }
    });

    yield* Scope.addFinalizer(
      scope,
      detachOrCancelActiveLease.pipe(Effect.andThen(Queue.end(eventQueue))),
    );

    const providerSession: OrchestrationV2ProviderSession = {
      id: input.openInput.providerSessionId,
      driver: input.route.provider,
      providerInstanceId: input.openInput.modelSelection.instanceId,
      status: "ready",
      cwd: TrimmedNonEmptyString.make(input.openInput.runtimePolicy.cwd ?? "/"),
      model: TrimmedNonEmptyString.make(input.openInput.modelSelection.model),
      capabilities: RemoteProviderCapabilities,
      extensionStatuses: [],
      createdAt: now,
      updatedAt: now,
      lastError: null,
    };

    const awaitActiveLease = Effect.gen(function* () {
      const current = yield* Ref.get(activeTurnRef);
      if (current.lease !== undefined) return current.lease;
      if (current.leaseReady !== undefined) {
        const awaited = yield* Deferred.await(current.leaseReady).pipe(
          Effect.timeoutOption(Duration.seconds(2)),
          Effect.result,
        );
        if (awaited._tag === "Success" && awaited.success._tag === "Some") {
          return awaited.success.value;
        }
      }
      return undefined;
    });

    return {
      instanceId: input.openInput.modelSelection.instanceId,
      driver: input.route.provider,
      providerSessionId: input.openInput.providerSessionId,
      providerSession,
      canResumeAfterRestart: true,
      events: Stream.fromQueue(eventQueue),
      ensureThread: (ensureInput) =>
        DateTime.now.pipe(
          Effect.map(
            (timestamp): OrchestrationV2ProviderThread => ({
              id:
                ensureInput.existingProviderThread?.id ??
                ProviderThreadId.make(
                  `mesh-remote-thread:${input.openInput.providerSessionId}:${ensureInput.threadId}`,
                ),
              driver: input.route.provider,
              providerInstanceId: input.openInput.modelSelection.instanceId,
              providerSessionId: input.openInput.providerSessionId,
              appThreadId: ensureInput.threadId,
              ownerNodeId: null,
              nativeThreadRef: ensureInput.existingProviderThread?.nativeThreadRef ?? {
                driver: input.route.provider,
                nativeId: TrimmedNonEmptyString.make(
                  input.openInput.initialNativeThreadId ??
                    `mesh-remote:${input.workerEnvironmentId}:${ensureInput.threadId}`,
                ),
                strength: "strong",
              },
              nativeConversationHeadRef: null,
              status: "active",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: null,
              createdAt: timestamp,
              updatedAt: timestamp,
            }),
          ),
        ),
      resumeThread: (resumeInput) => Effect.succeed(resumeInput.providerThread),
      forkThread: Effect.fn("MeshProviderRouter.forkThread")(function* (forkInput) {
        const leaseId = yield* Ref.get(lastKnownLeaseIdRef);
        const result = yield* input.remoteClient
          .control<{ readonly ok: true; readonly providerThread: unknown }>({
            environmentId: input.workerEnvironmentId,
            operation: "provider.thread.fork",
            payload: {
              projectId: input.projectId,
              session: input.openInput,
              providerThread: encodeProviderThread(forkInput.sourceProviderThread),
              fork: {
                ...forkInput,
                sourceProviderThread: encodeProviderThread(forkInput.sourceProviderThread),
              },
              ...(leaseId === undefined ? {} : { leaseId }),
            },
          })
          .pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterForkThreadError({
                  driver: input.route.provider,
                  providerThreadId: forkInput.sourceProviderThread.id,
                  cause,
                }),
            ),
          );
        return yield* Effect.try({
          try: () => decodeProviderThread(result.providerThread),
          catch: (cause) =>
            new ProviderAdapter.ProviderAdapterForkThreadError({
              driver: input.route.provider,
              providerThreadId: forkInput.sourceProviderThread.id,
              cause,
            }),
        });
      }),
      rollbackThread: Effect.fn("MeshProviderRouter.rollbackThread")(function* (rollbackInput) {
        const leaseId = yield* Ref.get(lastKnownLeaseIdRef);
        const result = yield* input.remoteClient
          .control<{ readonly ok: true; readonly snapshot: unknown }>({
            environmentId: input.workerEnvironmentId,
            operation: "provider.thread.rollback",
            payload: {
              projectId: input.projectId,
              session: input.openInput,
              providerThread: encodeProviderThread(rollbackInput.providerThread),
              rollback: {
                ...rollbackInput,
                providerThread: encodeProviderThread(rollbackInput.providerThread),
              },
              ...(leaseId === undefined ? {} : { leaseId }),
            },
          })
          .pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterRollbackThreadError({
                  driver: input.route.provider,
                  providerThreadId: rollbackInput.providerThread.id,
                  checkpointId: rollbackInput.target.checkpointId,
                  cause,
                }),
            ),
          );
        return yield* Effect.try({
          try: () =>
            decodeThreadSnapshot(
              result.snapshot,
            ) as ProviderAdapter.ProviderAdapterV2ThreadSnapshot,
          catch: (cause) =>
            new ProviderAdapter.ProviderAdapterRollbackThreadError({
              driver: input.route.provider,
              providerThreadId: rollbackInput.providerThread.id,
              checkpointId: rollbackInput.target.checkpointId,
              cause,
            }),
        });
      }),
      startTurn: Effect.fn("MeshProviderRouter.startTurn")(function* (turnInput) {
        const leaseReady = yield* Deferred.make<MeshProviderRouteLease, MeshControlPlaneError>();
        const stream = input.remoteClient.execute({
          environmentId: input.workerEnvironmentId,
          ownerEnvironmentId: input.ownerEnvironmentId,
          route: input.route,
          projectId: input.projectId,
          operation: "provider.turn.start",
          payload: {
            session: input.openInput,
            turn: { ...turnInput, meshEnvironments: undefined },
          },
          onLease: (lease) => {
            runSync(
              Ref.set(lastKnownLeaseIdRef, lease.leaseId).pipe(
                Effect.andThen(Ref.update(activeTurnRef, (current) => ({ ...current, lease }))),
                Effect.andThen(Deferred.succeed(leaseReady, lease)),
                Effect.ignoreCause,
              ),
            );
          },
        });

        const fiber = yield* Stream.runForEach(stream, (event) =>
          Queue.offer(eventQueue, event).pipe(
            Effect.andThen(
              event.type === "turn.terminal"
                ? Ref.update(activeTurnRef, (current) => ({
                    ...current,
                    lease: undefined,
                  }))
                : Effect.void,
            ),
          ),
        ).pipe(
          Effect.catch((error) =>
            Deferred.fail(leaseReady, error).pipe(
              Effect.ignoreCause,
              Effect.andThen(
                Queue.fail(
                  eventQueue,
                  new ProviderAdapter.ProviderAdapterEventStreamError({
                    driver: input.route.provider,
                    providerSessionId: input.openInput.providerSessionId,
                    raisedByT3: true,
                    cause: error,
                  }),
                ),
              ),
            ),
          ),
          Effect.asVoid,
          Effect.ensuring(Ref.set(activeTurnRef, emptyTurnState)),
          Effect.forkIn(scope),
        );

        yield* Ref.set(activeTurnRef, { lease: undefined, leaseReady, fiber });
      }),
      steerTurn: Effect.fn("MeshProviderRouter.steerTurn")(function* (steerInput) {
        const lease = yield* awaitActiveLease;
        if (lease === undefined) {
          return yield* new ProviderAdapter.ProviderAdapterSteerRunError({
            driver: input.route.provider,
            providerThreadId: steerInput.providerThread.id,
            providerTurnId: steerInput.providerTurnId,
            cause: "No active remote provider lease is running for this turn.",
          });
        }
        yield* input.remoteClient
          .control({
            environmentId: input.workerEnvironmentId,
            operation: "provider.turn.steer",
            payload: {
              leaseId: lease.leaseId,
              steer: {
                ...steerInput,
                providerThread: encodeProviderThread(steerInput.providerThread),
              },
            },
          })
          .pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterSteerRunError({
                  driver: input.route.provider,
                  providerThreadId: steerInput.providerThread.id,
                  providerTurnId: steerInput.providerTurnId,
                  cause,
                }),
            ),
          );
      }),
      interruptTurn: Effect.fn("MeshProviderRouter.interruptTurn")(function* () {
        const lease = yield* awaitActiveLease;
        if (lease === undefined) return;
        yield* input.remoteClient
          .cancel({
            environmentId: input.workerEnvironmentId,
            leaseId: lease.leaseId,
          })
          .pipe(
            Effect.catch((error) =>
              error.reason === "route_lost"
                ? Effect.void
                : Effect.fail(
                    new ProviderAdapter.ProviderAdapterProtocolError({
                      driver: input.route.provider,
                      detail: error.message,
                      cause: error,
                    }),
                  ),
            ),
          );
      }),
      respondToRuntimeRequest: Effect.fn("MeshProviderRouter.respondToRuntimeRequest")(function* (
        responseInput,
      ) {
        const lease = yield* awaitActiveLease;
        const leaseId = lease?.leaseId ?? (yield* Ref.get(lastKnownLeaseIdRef));
        yield* input.remoteClient
          .control({
            environmentId: input.workerEnvironmentId,
            operation: "provider.runtime_request.respond",
            payload: {
              ...(leaseId === undefined ? {} : { leaseId }),
              ownerSessionId: input.openInput.providerSessionId,
              response: responseInput,
            },
          })
          .pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
                  driver: input.route.provider,
                  requestId: responseInput.requestId,
                  cause,
                }),
            ),
          );
      }),
      readThreadSnapshot: Effect.fn("MeshProviderRouter.readThreadSnapshot")(function* (
        snapshotInput,
      ) {
        const leaseId = yield* Ref.get(lastKnownLeaseIdRef);
        const result = yield* input.remoteClient
          .control<{ readonly ok: true; readonly snapshot: unknown }>({
            environmentId: input.workerEnvironmentId,
            operation: "provider.thread.snapshot",
            payload: {
              projectId: input.projectId,
              session: input.openInput,
              providerThread: encodeProviderThread(snapshotInput.providerThread),
              ...(leaseId === undefined ? {} : { leaseId }),
            },
          })
          .pipe(
            Effect.orElseSucceed(() => ({
              ok: true as const,
              snapshot: null,
            })),
          );
        if (result.snapshot === null) {
          return {
            providerThread: snapshotInput.providerThread,
            providerTurns: [],
            messages: [],
            runtimeRequests: [],
          };
        }
        return yield* Effect.try({
          try: () =>
            decodeThreadSnapshot(
              result.snapshot,
            ) as ProviderAdapter.ProviderAdapterV2ThreadSnapshot,
          catch: (cause) =>
            new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
              driver: input.route.provider,
              providerThreadId: snapshotInput.providerThread.id,
              cause,
            }),
        });
      }),
    } satisfies ProviderAdapter.ProviderAdapterV2SessionRuntime;
  });
}

export const layer = Layer.effect(
  MeshProviderRouter,
  Effect.gen(function* () {
    const serverEnvironment = yield* ServerEnvironment.ServerEnvironmentIdentity;
    const providerRegistry = yield* ProviderRegistry.ProviderRegistry;
    const projectService = yield* ProjectService.ProjectService;
    const peerLinks = yield* PeerLinks.PeerLinks;
    const peerMcp = yield* PeerMcpClient.PeerMcpClient;
    const remoteClient = yield* MeshProviderRemoteClient.MeshProviderRemoteClient;

    const isLocallyReady: MeshProviderRouterShape["isLocallyReady"] = (instanceId) =>
      providerRegistry.getProviders.pipe(
        Effect.map((providers) => isProviderLocallyReady(providers, instanceId)),
        Effect.orElseSucceed(() => false),
      );

    const listClusterRoutes: MeshProviderRouterShape["listClusterRoutes"] = Effect.fn(
      "MeshProviderRouter.listClusterRoutes",
    )(function* (input) {
      const now = yield* Clock.currentTimeMillis;
      const selfEnvironmentId = yield* serverEnvironment.getEnvironmentId;
      const [providers, projects] = yield* Effect.all([
        providerRegistry.getProviders,
        projectService.listShells(),
      ]).pipe(
        Effect.mapError(
          (cause) =>
            new MeshControlPlaneError({
              reason: "unavailable",
              message: String(cause),
              environmentId: selfEnvironmentId,
            }),
        ),
      );
      const localProjects = projects.map((item) => ({
        environmentId: selfEnvironmentId,
        projectId: item.id,
      }));
      const localProjectIdentities = projects.map((item) => ({
        environmentId: selfEnvironmentId,
        projectId: item.id,
        name: item.title,
        workspaceKey: normalizeMeshWorkspaceKey({
          repositoryKey: item.repositoryIdentity?.canonicalKey ?? null,
          workspaceRoot: item.workspaceRoot,
          title: item.title,
        }),
      }));
      const localRoutes = buildProviderRoutes({
        providers,
        executionNodeId: `server:${selfEnvironmentId}`,
        observedAt: now,
      }).map((route) => ({
        ...route,
        reachableProjects: localProjects,
        projectIdentities: localProjectIdentities,
      }));
      const links = yield* peerLinks.list.pipe(
        Effect.mapError(
          (cause) =>
            new MeshControlPlaneError({
              reason: "unavailable",
              message: cause.message,
              environmentId: selfEnvironmentId,
            }),
        ),
      );
      const remoteCatalog = yield* fetchMeshPeerProviderCatalogs({
        links,
        peer: peerMcp,
        selfEnvironmentId,
      });
      const remoteRoutes = remoteCatalog.routes;
      const unavailableEnvironments = remoteCatalog.unavailableEnvironments;
      const project = input?.project;
      const routes = [...localRoutes, ...remoteRoutes].filter((route) =>
        project === undefined
          ? true
          : route.reachableProjects.some(
              (candidate) =>
                candidate.environmentId === project.environmentId &&
                candidate.projectId === project.projectId,
            ),
      );
      return { routes, unavailableEnvironments };
    });

    const openRemoteSession: MeshProviderRouterShape["openRemoteSession"] = Effect.fn(
      "MeshProviderRouter.openRemoteSession",
    )(function* ({ projectId, openInput }) {
      const selfEnvironmentId = yield* serverEnvironment.getEnvironmentId;
      const { routes } = yield* listClusterRoutes();
      const ownerProject = yield* projectService.getById(projectId).pipe(
        Effect.orElseSucceed(() => Option.none()),
      );
      const projectIdentity = Option.isSome(ownerProject)
        ? {
            name: ownerProject.value.title,
            workspaceKey: normalizeMeshWorkspaceKey({
              repositoryKey: ownerProject.value.repositoryIdentity?.canonicalKey ?? null,
              workspaceRoot: ownerProject.value.workspaceRoot,
              title: ownerProject.value.title,
            }),
          }
        : undefined;
      const route = selectMeshProviderRoute({
        routes,
        project: { environmentId: selfEnvironmentId, projectId },
        providerInstanceId: openInput.modelSelection.instanceId,
        model: openInput.modelSelection.model,
        excludeExecutionNodeId: `server:${selfEnvironmentId}`,
        allowCrossNodeProjectIdMatch: true,
        ...(projectIdentity === undefined ? {} : { projectIdentity }),
      });
      if (route === undefined) {
        return yield* new MeshControlPlaneError({
          reason: "unavailable",
          message: `No ready mesh worker node can execute provider ${openInput.modelSelection.instanceId} for project ${projectId}.`,
          environmentId: selfEnvironmentId,
        });
      }
      const workerProjectId =
        resolveWorkerProjectId(route, {
          projectId,
          environmentId: selfEnvironmentId,
          allowCrossNodeProjectIdMatch: true,
          ...(projectIdentity === undefined ? {} : { projectIdentity }),
        }) ?? projectId;
      const workerEnvironmentId = parseServerExecutionNodeId(route.executionNodeId);
      if (workerEnvironmentId === undefined) {
        return yield* new MeshControlPlaneError({
          reason: "unavailable",
          message: `Invalid provider execution node id: ${route.executionNodeId}.`,
          environmentId: selfEnvironmentId,
        });
      }
      return yield* createRemoteSessionRuntime({
        ownerEnvironmentId: selfEnvironmentId,
        workerEnvironmentId,
        route,
        projectId: workerProjectId,
        openInput,
        remoteClient,
      });
    });

    return MeshProviderRouter.of({
      isLocallyReady,
      listClusterRoutes,
      openRemoteSession,
    });
  }),
);
