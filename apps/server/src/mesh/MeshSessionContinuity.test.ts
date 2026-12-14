import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import { describe, expect, it } from "@effect/vitest";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as EventStore from "../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as AgentSessionImporter from "../project/AgentSessionImporter.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderInstances from "../provider/ProviderInstanceRegistry.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import {
  mergeClusterServiceConfig,
  selectDefaultSessionReplicas,
  type ClusterServiceConfigSnapshot,
} from "./ClusterConfigSync.ts";
import * as MeshContinuationService from "./MeshContinuationService.ts";
import {
  nextThreadOwnershipEpoch,
  setOriginOnlineProbeOverrideForTests,
} from "./MeshContinuationService.ts";
import * as MeshEventReplication from "./MeshEventReplication.ts";
import {
  checkFencedOutThreadOwner,
  clearThreadOwnershipInMemory,
  clearThreadOwnershipFenceCacheForTests,
  getFencedOutThreadOwner,
  isCommandAllowedWhenThreadFenced,
  LEASE_LOOKUP_FAILED,
  recordThreadOwnershipInMemory,
  setLocalThreadFenceEnvironment,
  setNatsLeaseLookupOverrideForTests,
} from "./MeshThreadOwnershipFence.ts";

describe("ClusterConfigSync & Session-Only Failover (Step 4)", () => {
  it("increments thread ownership beyond both replicated and persisted epochs", () => {
    expect(nextThreadOwnershipEpoch({ replicatedEpoch: 12, persistedEpoch: 9 })).toBe(13);
    expect(nextThreadOwnershipEpoch({ replicatedEpoch: undefined, persistedEpoch: 4 })).toBe(5);
    expect(
      nextThreadOwnershipEpoch({ replicatedEpoch: undefined, persistedEpoch: undefined }),
    ).toBe(1);
  });

  it("selects K=2 healthy full-access standby peers prioritizing high-availability nodes", () => {
    const selfId = EnvironmentId.make("env-g20");
    const gwId = EnvironmentId.make("env-gw");
    const desktopId = EnvironmentId.make("env-desktop");
    const s1Id = EnvironmentId.make("env-s1");
    const roId = EnvironmentId.make("env-ro");
    const offId = EnvironmentId.make("env-off");

    const replicas = selectDefaultSessionReplicas({
      selfEnvironmentId: selfId,
      preferredNodes: [gwId, desktopId],
      replicaCount: 2,
      candidates: [
        { environmentId: selfId, online: true, fullAccess: true, priority: 100 },
        { environmentId: s1Id, online: true, fullAccess: true, priority: 90 },
        { environmentId: desktopId, online: true, fullAccess: true, priority: 80 },
        { environmentId: gwId, online: true, fullAccess: true, priority: 70 },
        { environmentId: roId, online: true, fullAccess: false, priority: 99 },
        { environmentId: offId, online: false, fullAccess: true, priority: 99 },
      ],
    });
    expect(replicas).toEqual([desktopId, gwId]);
  });

  it("merges global systemPrompt and sealed Codex credentials deterministically via Lamport clock", () => {
    const gwId = EnvironmentId.make("env-gw");
    const desktopId = EnvironmentId.make("env-desktop");
    const v1: ClusterServiceConfigSnapshot = {
      version: 1,
      clusterId: "cluster-home",
      clock: { rev: 1, nodeId: gwId },
      globalSystemPrompt: "Always respond concisely in Chinese.",
      defaultReplicaCount: 2,
      preferredReplicaNodes: [gwId, desktopId],
      modelPreferencesJson: null,
      sealedCodexEnvelopes: { [gwId]: "t3mesh-jwe:gw-cipher" },
    };
    const v2: ClusterServiceConfigSnapshot = {
      ...v1,
      clock: { rev: 2, nodeId: desktopId },
      globalSystemPrompt: "Prefer TypeScript strict mode and concise Chinese replies.",
      sealedCodexEnvelopes: {
        [gwId]: "t3mesh-jwe:gw-cipher",
        [desktopId]: "t3mesh-jwe:desktop-cipher",
      },
    };
    const r1 = mergeClusterServiceConfig(null, v1);
    expect(r1.updated).toBe(true);
    const r2 = mergeClusterServiceConfig(r1.next, v2);
    expect(r2.updated).toBe(true);
    expect(r2.next.globalSystemPrompt).toContain("TypeScript strict mode");
    // Older revision is ignored
    const r3 = mergeClusterServiceConfig(r2.next, v1);
    expect(r3.updated).toBe(false);
    expect(r3.next.clock.rev).toBe(2);
  });

  it("fences old owner deterministically on monotonic epoch advance while allowing local stop/cleanup", () => {
    clearThreadOwnershipFenceCacheForTests();
    const nodeA = EnvironmentId.make("env-node-a");
    const nodeB = EnvironmentId.make("env-node-b");
    setLocalThreadFenceEnvironment(nodeA);

    recordThreadOwnershipInMemory({
      threadId: "thread:shared-1",
      ownerEnvironmentId: nodeA,
      ownerEpoch: 1,
    });
    expect(getFencedOutThreadOwner("thread:shared-1")).toBeNull();

    // Node B takes over at epoch 2
    recordThreadOwnershipInMemory({
      threadId: "thread:shared-1",
      ownerEnvironmentId: nodeB,
      ownerEpoch: 2,
    });
    const fenced = getFencedOutThreadOwner("thread:shared-1");
    expect(fenced?.ownerEnvironmentId).toBe(nodeB);
    expect(fenced?.ownerEpoch).toBe(2);

    // Stale epoch 1 replay cannot un-fence Node A
    const acceptedStale = recordThreadOwnershipInMemory({
      threadId: "thread:shared-1",
      ownerEnvironmentId: nodeA,
      ownerEpoch: 1,
    });
    expect(acceptedStale).toBe(false);
    expect(getFencedOutThreadOwner("thread:shared-1")?.ownerEnvironmentId).toBe(nodeB);

    expect(isCommandAllowedWhenThreadFenced("message.dispatch")).toBe(false);
    expect(isCommandAllowedWhenThreadFenced("queued-run.start")).toBe(false);
    expect(isCommandAllowedWhenThreadFenced("thread.archive")).toBe(false);
    expect(isCommandAllowedWhenThreadFenced("thread.unarchive")).toBe(false);
    expect(isCommandAllowedWhenThreadFenced("thread.delete")).toBe(false);
    expect(isCommandAllowedWhenThreadFenced("thread.visit")).toBe(false);
    expect(isCommandAllowedWhenThreadFenced("thread.stop")).toBe(true);
    expect(isCommandAllowedWhenThreadFenced("provider-session.detach")).toBe(true);
    clearThreadOwnershipFenceCacheForTests();
  });

  it("keeps the observed owner when a stale lookup completes after handoff", async () => {
    clearThreadOwnershipFenceCacheForTests();
    const newer = { threadId: "handoff", ownerEnvironmentId: "target", ownerEpoch: 2 };
    try {
      for (const result of [null, { ...newer, ownerEnvironmentId: "source", ownerEpoch: 1 }]) {
        clearThreadOwnershipFenceCacheForTests();
        setNatsLeaseLookupOverrideForTests(async () => {
          recordThreadOwnershipInMemory(newer);
          return result;
        });
        expect(await checkFencedOutThreadOwner(newer.threadId, "source")).toEqual(newer);
        expect(recordThreadOwnershipInMemory({ ...newer, ownerEnvironmentId: "source" })).toBe(
          false,
        );
        expect(await checkFencedOutThreadOwner(newer.threadId, "target")).toBeNull();
      }
    } finally {
      clearThreadOwnershipFenceCacheForTests();
    }
  });

  it("fails closed on cold-start or NATS lease lookup timeout and clears on DEL/PURGE", async () => {
    clearThreadOwnershipFenceCacheForTests();
    const selfEnv = EnvironmentId.make("env-old-owner");
    setLocalThreadFenceEnvironment(selfEnv);

    // 1. Cold-start / NATS timeout before lease verification must fail closed (never allow stale writes).
    setNatsLeaseLookupOverrideForTests(async () => LEASE_LOOKUP_FAILED);
    const unverified = await checkFencedOutThreadOwner("thread-cold-1", selfEnv);
    expect(unverified?.ownerEnvironmentId).toBe("fenced-nats-lease-unverified");

    // 2. Authoritative null from NATS KV permits local writes and caches verified unfenced status.
    setNatsLeaseLookupOverrideForTests(async () => null);
    expect(await checkFencedOutThreadOwner("thread-unfenced-1", selfEnv)).toBeNull();

    // 3. Authoritative remote lease blocks writes, and DEL/PURGE clears the cached fence.
    setNatsLeaseLookupOverrideForTests(async (tid) => ({
      threadId: tid,
      ownerEnvironmentId: "env-new-owner",
      ownerEpoch: 4,
    }));
    const fenced = await checkFencedOutThreadOwner("thread-moved-1", selfEnv);
    expect(fenced?.ownerEnvironmentId).toBe("env-new-owner");
    expect(fenced?.ownerEpoch).toBe(4);

    clearThreadOwnershipInMemory("thread-moved-1");
    setNatsLeaseLookupOverrideForTests(async () => null);
    expect(await checkFencedOutThreadOwner("thread-moved-1", selfEnv)).toBeNull();

    clearThreadOwnershipFenceCacheForTests();
  });

  it.effect(
    "rejects fork-offline when origin node is still online or when fenceSourceThread is false",
    () =>
      Effect.gen(function* () {
        clearThreadOwnershipFenceCacheForTests();
        const localEnv = EnvironmentId.make("env-local-takeover");
        const onlineOrigin = EnvironmentId.make("env-origin-online");
        const offlineOrigin = EnvironmentId.make("env-origin-offline");
        const sourceThreadId = ThreadId.make("thread:offline-source-1");
        const targetProjectId = ProjectId.make("proj:local-1");
        let launchedCount = 0;

        const testLayer = MeshContinuationService.layer.pipe(
          Layer.provideMerge(
            Layer.mergeAll(
              NodeServices.layer,
              EventStore.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
              Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
                getEnvironmentId: Effect.succeed(localEnv),
              }),
              Layer.succeed(ThreadManagement.ThreadManagementService, {
                getThreadShell: () => Effect.succeed(null),
              } as never),
              Layer.succeed(ThreadLaunch.ThreadLaunchService, {
                launch: () =>
                  Effect.sync(() => {
                    launchedCount += 1;
                  }),
              } as never),
              Layer.succeed(AgentSessionImporter.AgentSessionImporter, {} as never),
              Layer.succeed(ProjectService.ProjectService, {
                getById: (id: ProjectId) =>
                  Effect.succeed(
                    id === targetProjectId
                      ? Option.some({ id: targetProjectId, workspaceRoot: "/tmp/proj" } as never)
                      : Option.none(),
                  ),
              } as never),
              Layer.succeed(ProviderInstances.ProviderInstanceRegistry, {
                getInstance: () =>
                  Effect.succeed({
                    instanceId: "codex",
                    enabled: true,
                    driverKind: "codex",
                  } as never),
                listInstances: Effect.succeed([]),
              } as never),
              Layer.succeed(GitVcsDriver.GitVcsDriver, {} as never),
              Layer.succeed(GitWorkflow.GitWorkflowService, {} as never),
              Layer.succeed(CheckpointStore.CheckpointStore, {} as never),
              Layer.succeed(MeshEventReplication.MeshEventReplication, {
                readCachedThreadProjection: (_env: EnvironmentId, tid: ThreadId) =>
                  Effect.succeed({
                    thread: {
                      id: tid,
                      title: "Source Conversation",
                      modelSelection: { instanceId: "codex", model: "gpt-5.4" },
                      runtimeMode: "full-access",
                      interactionMode: "default",
                    },
                    messages: [
                      { role: "user", text: "Hello" },
                      { role: "assistant", text: "Hi there" },
                    ],
                    runs: [],
                  } as never),
              } as never),
            ),
          ),
        );

        setOriginOnlineProbeOverrideForTests((envId) => envId === onlineOrigin);
        try {
          const onlineAttempt = yield* Effect.gen(function* () {
            const svc = yield* MeshContinuationService.MeshContinuationService;
            return yield* svc
              .forkContinueOfflineThread({
                originEnvironmentId: onlineOrigin,
                sourceThreadId,
                projectId: ProjectId.make("proj:invalid-should-not-even-be-checked"),
              })
              .pipe(Effect.flip);
          }).pipe(Effect.provide(testLayer));
          expect(onlineAttempt.message).toContain("currently online");

          const unfencedAttempt = yield* Effect.gen(function* () {
            const svc = yield* MeshContinuationService.MeshContinuationService;
            return yield* svc
              .forkContinueOfflineThread({
                originEnvironmentId: offlineOrigin,
                sourceThreadId,
                projectId: targetProjectId,
                fenceSourceThread: false,
              })
              .pipe(Effect.flip);
          }).pipe(Effect.provide(testLayer));
          expect(unfencedAttempt.message).toContain("fenceSourceThread cannot be false");

          const validTakeover = yield* Effect.gen(function* () {
            const svc = yield* MeshContinuationService.MeshContinuationService;
            return yield* svc.forkContinueOfflineThread({
              originEnvironmentId: offlineOrigin,
              sourceThreadId,
              projectId: targetProjectId,
            });
          }).pipe(Effect.provide(testLayer));
          expect(validTakeover.ownerEpoch).toBe(1);
          expect(validTakeover.replicatedMessageCount).toBe(2);
          expect(launchedCount).toBe(1);
        } finally {
          setOriginOnlineProbeOverrideForTests(null);
          clearThreadOwnershipFenceCacheForTests();
        }
      }),
  );
});
