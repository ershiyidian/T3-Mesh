// @effect-diagnostics nodeBuiltinImport:off
import { describe, expect, it, vi } from "@effect/vitest";
import * as NodeFs from "node:fs/promises";
import * as NodeOs from "node:os";
import * as NodePath from "node:path";
import {
  CheckpointId,
  EnvironmentId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Context from "effect/Context";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as MeshProviderRemoteClient from "./MeshProviderRemoteClient.ts";
import * as MeshProviderRemoteHost from "./MeshProviderRemoteHost.ts";
import {
  createRemoteSessionRuntime,
  isProviderLocallyReady,
  RemoteProviderCapabilities,
} from "./MeshProviderRouter.ts";
import {
  MeshProviderWorker,
  normalizeMeshWorkspaceKey,
  resolveWorkerProjectId,
  selectMeshProviderRoute,
} from "./MeshProviderWorker.ts";

const ownerEnvironmentId = EnvironmentId.make("owner-node");
const workerEnvironmentId = EnvironmentId.make("worker-node");
const projectId = ProjectId.make("worker-project");
const threadId = ThreadId.make("owner-thread");
const providerSessionId = ProviderSessionId.make("remote-provider-session");
const providerThreadId = ProviderThreadId.make("owner-provider-thread");
const workerProviderThreadId = ProviderThreadId.make("worker-provider-thread");
const providerTurnId = ProviderTurnId.make("owner-provider-turn");
const driver = ProviderDriverKind.make("codex");
const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-test",
};
const startedAt = DateTime.makeUnsafe("2026-12-02T00:00:00.000Z");

const runningTurnEvent: ProviderAdapter.ProviderAdapterV2Event = {
  type: "provider_turn.updated",
  driver,
  threadId,
  providerTurn: {
    id: providerTurnId,
    providerThreadId: workerProviderThreadId,
    nodeId: NodeId.make("owner-root-node"),
    runAttemptId: RunAttemptId.make("owner-attempt"),
    nativeTurnRef: null,
    ordinal: 1,
    status: "running",
    startedAt,
    completedAt: null,
  },
};

const expectedOwnerRunningTurnEvent: ProviderAdapter.ProviderAdapterV2Event = {
  ...runningTurnEvent,
  providerTurn: {
    ...runningTurnEvent.providerTurn,
    providerThreadId,
  },
};

const completedTurnEvent: ProviderAdapter.ProviderAdapterV2Event = {
  type: "turn.terminal",
  driver,
  providerThreadId: workerProviderThreadId,
  providerTurnId,
  runOrdinal: 1,
  status: "completed",
  failure: null,
  threadDisposition: "reusable",
};

const expectedOwnerCompletedTurnEvent: ProviderAdapter.ProviderAdapterV2Event = {
  ...completedTurnEvent,
  providerThreadId,
};

const interruptedTurnEvent: ProviderAdapter.ProviderAdapterV2Event = {
  ...completedTurnEvent,
  status: "interrupted",
};

const expectedOwnerInterruptedTurnEvent: ProviderAdapter.ProviderAdapterV2Event = {
  ...expectedOwnerCompletedTurnEvent,
  status: "interrupted",
};

function route() {
  return {
    executionNodeId: `server:${workerEnvironmentId}`,
    providerInstanceId: modelSelection.instanceId,
    provider: driver,
    installed: true,
    authenticated: "yes" as const,
    status: "ready",
    models: [],
    reachableProjects: [{ environmentId: workerEnvironmentId, projectId }],
    observedAt: 0,
  };
}

const fakeServices = (input: { readonly workspaceExists?: boolean } = {}) =>
  Effect.gen(function* () {
    const terminalGate = yield* Deferred.make<void>();
    const releaseSignal = yield* Deferred.make<void>();
    const executionQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event, Cause.Done>();
    let interruptCount = 0;
    let ensureThreadCount = 0;
    let receivedLocalTargets = false;
    let startTurnNativeThreadId: string | null = null;
    let interruptTurnNativeThreadId: string | null = null;
    let openedSession: Parameters<ProviderSessionManager.ProviderSessionManagerV2["Service"]["open"]>[0] | undefined;
    const steeredMessages: string[] = [];
    const runtimeRequestResponses: Array<ProviderAdapter.ProviderAdapterV2RuntimeRequestResponseInput> = [];
    let rollbackCount = 0;
    let forkCount = 0;

    const workerThread = {
      id: workerProviderThreadId,
      driver,
      providerInstanceId: modelSelection.instanceId,
      providerSessionId,
      appThreadId: threadId,
      ownerNodeId: null,
      nativeThreadRef: {
        driver,
        nativeId: TrimmedNonEmptyString.make("native-codex-thread-1"),
        strength: "strong" as const,
      },
      nativeConversationHeadRef: null,
      status: "active" as const,
      firstRunOrdinal: null,
      lastRunOrdinal: null,
      handoffIds: [],
      forkedFrom: null,
      pendingBackgroundTasks: [],
      contextUsage: null,
      nativeMetadata: null,
      createdAt: startedAt,
      updatedAt: startedAt,
    };

    const runtime = {
      instanceId: modelSelection.instanceId,
      driver,
      providerSessionId,
      providerSession: {} as ProviderAdapter.ProviderAdapterV2SessionRuntime["providerSession"],
      events: Stream.fromQueue(executionQueue),
      subscribeEvents: Effect.succeed({
        events: Stream.fromQueue(executionQueue),
        close: Effect.void,
      }),
      ensureThread: Effect.fn("remoteRoutingTest.ensureThread")(function* () {
        ensureThreadCount += 1;
        return workerThread;
      }),
      startTurn: Effect.fn("remoteRoutingTest.startTurn")(function* (
        turnInput: ProviderAdapter.ProviderAdapterV2TurnInput,
      ) {
        if (turnInput.providerThread.nativeThreadRef === null) {
          return yield* Effect.die("worker startTurn requires a real nativeThreadRef");
        }
        receivedLocalTargets = turnInput.meshEnvironments !== undefined;
        startTurnNativeThreadId = turnInput.providerThread.nativeThreadRef.nativeId;
        yield* Queue.offer(executionQueue, runningTurnEvent);
        yield* Effect.forkDetach(
          Effect.gen(function* () {
            yield* Deferred.await(terminalGate);
            yield* Queue.offer(executionQueue, completedTurnEvent);
            yield* Queue.end(executionQueue);
          }),
        );
      }),
      interruptTurn: Effect.fn("remoteRoutingTest.interruptTurn")(function* (
        interruptInput: ProviderAdapter.ProviderAdapterV2InterruptInput,
      ) {
        interruptTurnNativeThreadId = interruptInput.providerThread.nativeThreadRef?.nativeId ?? null;
        interruptCount += 1;
        yield* Queue.offer(executionQueue, interruptedTurnEvent);
        yield* Queue.end(executionQueue);
      }),
      steerTurn: Effect.fn("remoteRoutingTest.steerTurn")(function* (
        steerInput: ProviderAdapter.ProviderAdapterV2SteerInput,
      ) {
        steeredMessages.push(steerInput.message.text);
      }),
      respondToRuntimeRequest: Effect.fn("remoteRoutingTest.respondToRuntimeRequest")(function* (
        responseInput: ProviderAdapter.ProviderAdapterV2RuntimeRequestResponseInput,
      ) {
        runtimeRequestResponses.push(responseInput);
      }),
      readThreadSnapshot: Effect.fn("remoteRoutingTest.readThreadSnapshot")(function* (
        snapshotInput: ProviderAdapter.ProviderAdapterV2ReadThreadSnapshotInput,
      ) {
        return {
          providerThread: snapshotInput.providerThread,
          providerTurns: [],
          messages: [],
          runtimeRequests: [],
        };
      }),
      rollbackThread: Effect.fn("remoteRoutingTest.rollbackThread")(function* (
        rollbackInput: ProviderAdapter.ProviderAdapterV2RollbackThreadInput,
      ) {
        rollbackCount += 1;
        return {
          providerThread: rollbackInput.providerThread,
          providerTurns: [],
          messages: [],
          runtimeRequests: [],
        };
      }),
      forkThread: Effect.fn("remoteRoutingTest.forkThread")(function* (
        forkInput: ProviderAdapter.ProviderAdapterV2ForkThreadInput,
      ) {
        forkCount += 1;
        return {
          ...workerThread,
          id: ProviderThreadId.make(`forked-${forkCount}`),
          appThreadId: forkInput.targetThreadId,
        };
      }),
    } as unknown as ProviderAdapter.ProviderAdapterV2SessionRuntime;

    let activeWorkerSessionId: ProviderSessionId = providerSessionId;

    const sessionManager = ProviderSessionManager.ProviderSessionManagerV2.of({
      open: (
        openInput: Parameters<ProviderSessionManager.ProviderSessionManagerV2["Service"]["open"]>[0],
      ) => {
        openedSession = openInput;
        activeWorkerSessionId = openInput.providerSessionId;
        return Effect.succeed(runtime);
      },
      release: () => Deferred.succeed(releaseSignal, undefined).pipe(Effect.asVoid),
    } as unknown as ProviderSessionManager.ProviderSessionManagerV2["Service"]);

    const projects = ProjectService.ProjectService.of({
      getById: () =>
        Effect.succeed(
          input.workspaceExists === false
            ? Option.none()
            : Option.some({ workspaceRoot: process.cwd() }),
        ),
    } as unknown as ProjectService.ProjectService["Service"]);

    return {
      terminalGate,
      releaseSignal,
      sessionManager,
      projects,
      runtime,
      get interruptCount() {
        return interruptCount;
      },
      get ensureThreadCount() {
        return ensureThreadCount;
      },
      get receivedLocalTargets() {
        return receivedLocalTargets;
      },
      get startTurnNativeThreadId() {
        return startTurnNativeThreadId;
      },
      get interruptTurnNativeThreadId() {
        return interruptTurnNativeThreadId;
      },
      get openedSession() {
        return openedSession;
      },
      get steeredMessages() {
        return steeredMessages;
      },
      get runtimeRequestResponses() {
        return runtimeRequestResponses;
      },
      get rollbackCount() {
        return rollbackCount;
      },
      get forkCount() {
        return forkCount;
      },
      emitWorkerSessionAndThreadUpdates: () =>
        Effect.gen(function* () {
          yield* Queue.offer(executionQueue, {
            type: "provider_session.updated",
            driver,
            providerSession: {
              id: activeWorkerSessionId,
              driver,
              providerInstanceId: modelSelection.instanceId,
              status: "running",
              cwd: process.cwd(),
              model: modelSelection.model,
              capabilities: RemoteProviderCapabilities,
              extensionStatuses: [],
              createdAt: startedAt,
              updatedAt: startedAt,
              lastError: null,
            } as never,
          });
          yield* Queue.offer(executionQueue, {
            type: "provider_thread.updated",
            driver,
            providerThread: {
              ...workerThread,
              providerSessionId: activeWorkerSessionId,
            },
          });
        }),
    };
  });

async function makeHarness(
  options: {
    workspaceExists?: boolean;
    detachedLeaseGraceMs?: number;
    completedLeaseRetentionMs?: number;
    leaseStoreDir?: string;
    reattachBaseDelayMs?: number;
  } = {},
) {
  const fake = await Effect.runPromise(fakeServices(options));
  const environmentIdentity = ServerEnvironment.ServerEnvironmentIdentity.of({
    getEnvironmentId: Effect.succeed(workerEnvironmentId),
  });
  const auth = EnvironmentAuth.EnvironmentAuth.of({
    authenticateMcpClient: () =>
      Effect.succeed({
        sessionId: "peer-session",
        label: "linked-test-peer",
        access: "full-access",
        peerLink: true,
      }),
  } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]);
  const deps = Layer.mergeAll(
    NodeServices.layer,
    Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, environmentIdentity),
    Layer.succeed(ProjectService.ProjectService, fake.projects),
    Layer.succeed(ProviderSessionManager.ProviderSessionManagerV2, fake.sessionManager),
    Layer.succeed(EnvironmentAuth.EnvironmentAuth, auth),
  );
  const app = MeshProviderRemoteHost.makeLayer({
    ...(options.detachedLeaseGraceMs === undefined
      ? {}
      : { detachedLeaseGraceMs: options.detachedLeaseGraceMs }),
    ...(options.completedLeaseRetentionMs === undefined
      ? {}
      : { completedLeaseRetentionMs: options.completedLeaseRetentionMs }),
    ...(options.leaseStoreDir === undefined ? {} : { leaseStoreDir: options.leaseStoreDir }),
  }).pipe(Layer.provide(deps));
  const { handler, dispose } = HttpRouter.toWebHandler(app, { disableLogger: true });
  const fetchPeer = vi.fn((request: string | URL | Request, init?: RequestInit) =>
    handler(request instanceof Request ? request : new Request(request, init)),
  );
  vi.stubGlobal("fetch", fetchPeer);
  const link = {
    link: { environmentId: workerEnvironmentId },
    url: "http://worker.test",
    token: "peer-token",
  } as PeerLinks.ResolvedPeerLink;
  const links = PeerLinks.PeerLinks.of({
    resolve: () => Effect.succeed(link),
  } as unknown as PeerLinks.PeerLinks["Service"]);
  const services = await Effect.runPromise(
    Layer.build(
      MeshProviderRemoteClient.makeLayer({
        reattachBaseDelayMs: options.reattachBaseDelayMs ?? 15,
      }).pipe(
        Layer.provide(Layer.succeed(PeerLinks.PeerLinks, links)),
      ),
    ).pipe(Effect.scoped),
  );
  return {
    client: Context.get(services, MeshProviderRemoteClient.MeshProviderRemoteClient),
    handler,
    dispose: async () => {
      vi.unstubAllGlobals();
      await dispose();
    },
    fake,
    fetchPeer,
  };
}

const executeInput = (onLease: (lease: { leaseId: string }) => void) => ({
  environmentId: workerEnvironmentId,
  ownerEnvironmentId,
  route: route(),
  projectId,
  operation: "provider.turn.start",
  payload: {
    session: {
      threadId,
      providerSessionId,
      modelSelection,
      runtimePolicy: { runtimeMode: "auto", interactionMode: "default", cwd: process.cwd() },
    },
    turn: {
      threadId,
      providerThread: { id: providerThreadId },
    },
  },
  onLease,
});

describe("MeshProviderRemoteRouting", () => {
  it.live("streams SSE provider events incrementally and completes the turn", () =>
    Effect.gen(function* () {
      const harness = yield* Effect.promise(() => makeHarness());
      const leases = yield* Queue.unbounded<{ leaseId: string }>();
      const received = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
      const streamFiber = yield* Stream.runForEach(
        harness.client.execute(executeInput((lease) => Queue.offerUnsafe(leases, lease))),
        (event) => Queue.offer(received, event),
      ).pipe(Effect.forkChild);

      const lease = yield* Queue.take(leases);
      expect(lease.leaseId.length).toBeGreaterThan(0);
      expect(yield* Queue.take(received)).toEqual(expectedOwnerRunningTurnEvent);
      expect(harness.fake.ensureThreadCount).toBe(1);
      expect(harness.fake.startTurnNativeThreadId).toBe("native-codex-thread-1");
      // Verify worker-side provider_session.updated and provider_thread.updated remap BOTH
      // workerSessionId (mesh-lease:*) and workerThreadId back to owner IDs.
      yield* harness.fake.emitWorkerSessionAndThreadUpdates();
      const sessionEvent = yield* Queue.take(received);
      expect(sessionEvent.type).toBe("provider_session.updated");
      if (sessionEvent.type === "provider_session.updated") {
        expect(sessionEvent.providerSession.id).toBe(providerSessionId);
      }
      const threadEvent = yield* Queue.take(received);
      expect(threadEvent.type).toBe("provider_thread.updated");
      if (threadEvent.type === "provider_thread.updated") {
        expect(threadEvent.providerThread.id).toBe(providerThreadId);
        expect(threadEvent.providerThread.providerSessionId).toBe(providerSessionId);
      }
      yield* Deferred.succeed(harness.fake.terminalGate, undefined);
      expect(yield* Queue.take(received)).toEqual(expectedOwnerCompletedTurnEvent);
      yield* Fiber.join(streamFiber);
      expect(harness.fetchPeer).toHaveBeenCalledTimes(1);
      yield* Deferred.await(harness.fake.releaseSignal);
      yield* Effect.promise(() => harness.dispose());
    }),
  );

  it.live("posts cancel to the worker and interrupts the live provider turn", () =>
    Effect.gen(function* () {
      const harness = yield* Effect.promise(() => makeHarness());
      const leases = yield* Queue.unbounded<{ leaseId: string }>();
      const received = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
      const streamFiber = yield* Stream.runForEach(
        harness.client.execute(executeInput((lease) => Queue.offerUnsafe(leases, lease))),
        (event) => Queue.offer(received, event),
      ).pipe(Effect.forkChild);
      const lease = yield* Queue.take(leases);
      expect(yield* Queue.take(received)).toEqual(expectedOwnerRunningTurnEvent);
      yield* harness.client.cancel({ environmentId: workerEnvironmentId, leaseId: lease.leaseId });
      expect(harness.fetchPeer).toHaveBeenCalledTimes(2);
      yield* Fiber.join(streamFiber);
      expect(yield* Queue.take(received)).toEqual(expectedOwnerInterruptedTurnEvent);
      expect(harness.fake.interruptCount).toBe(1);
      expect(harness.fake.interruptTurnNativeThreadId).toBe("native-codex-thread-1");
      yield* Deferred.await(harness.fake.releaseSignal);
      yield* Effect.promise(() => harness.dispose());
    }),
  );

  it.live("reports an unavailable workspace before acquiring a lease", () =>
    Effect.gen(function* () {
      const harness = yield* Effect.promise(() => makeHarness({ workspaceExists: false }));
      const result = yield* Effect.result(
        Stream.runCollect(harness.client.execute(executeInput(() => undefined))),
      );
      expect(result._tag).toBe("Failure");
      if (result._tag === "Failure")
        expect(result.failure).toMatchObject({ _tag: "MeshControlPlaneError", reason: "unavailable" });
      expect(harness.fetchPeer).toHaveBeenCalledTimes(1);
      yield* Effect.promise(() => harness.dispose());
    }),
  );

  it.live("releases the worker session when the owner disconnects mid-stream", () =>
    Effect.gen(function* () {
      const harness = yield* Effect.promise(() => makeHarness({ detachedLeaseGraceMs: 40 }));
      const lease = yield* Queue.unbounded<{ leaseId: string }>();
      const event = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
      const streamFiber = yield* Stream.runForEach(
        harness.client.execute(executeInput((value) => Queue.offerUnsafe(lease, value))),
        (next) => Queue.offer(event, next),
      ).pipe(Effect.forkChild);
      yield* Queue.take(lease);
      expect(yield* Queue.take(event)).toEqual(expectedOwnerRunningTurnEvent);
      yield* Fiber.interrupt(streamFiber);
      yield* Deferred.await(harness.fake.releaseSignal);
      yield* Effect.promise(() => harness.dispose());
    }),
  );

  it.live("keeps worker execution alive across transient SSE drops and replays missed events via reattach", () =>
    Effect.gen(function* () {
      const tempDir = yield* Effect.promise(() =>
        NodeFs.mkdtemp(NodePath.join(NodeOs.tmpdir(), "t3-mesh-remote-leases-")),
      );
      const harness = yield* Effect.promise(() =>
        makeHarness({ leaseStoreDir: tempDir, reattachBaseDelayMs: 10 }),
      );
      let executeCut = false;
      harness.fetchPeer.mockImplementation(async (request: string | URL | Request, init?: RequestInit) => {
        const req = request instanceof Request ? request : new Request(request, init);
        const response = await harness.handler(req);
        if (req.url.endsWith("/api/mesh/provider/execute") && !executeCut && response.body !== null) {
          executeCut = true;
          const reader = response.body.getReader();
          const decoder = new TextDecoder();
          let seenProviderFrame = false;
          const truncated = new ReadableStream<Uint8Array>({
            async pull(controller) {
              const next = await reader.read();
              if (next.done) {
                controller.close();
                return;
              }
              controller.enqueue(next.value);
              const text = decoder.decode(next.value, { stream: true });
              if (text.includes("event: provider")) {
                seenProviderFrame = true;
              }
              if (seenProviderFrame) {
                await reader.cancel().catch(() => undefined);
                controller.close();
              }
            },
          });
          return new Response(truncated, {
            status: response.status,
            headers: response.headers,
          });
        }
        return response;
      });

      const leases = yield* Queue.unbounded<{ leaseId: string }>();
      const received = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
      const streamFiber = yield* Stream.runForEach(
        harness.client.execute(executeInput((lease) => Queue.offerUnsafe(leases, lease))),
        (event) => Queue.offer(received, event),
      ).pipe(Effect.forkChild);

      const lease = yield* Queue.take(leases);
      expect(yield* Queue.take(received)).toEqual(expectedOwnerRunningTurnEvent);
      // Emit updates while the execute SSE stream was dropped and client is reattaching!
      yield* harness.fake.emitWorkerSessionAndThreadUpdates();
      yield* Deferred.succeed(harness.fake.terminalGate, undefined);

      const e1 = yield* Queue.take(received);
      const e2 = yield* Queue.take(received);
      const e3 = yield* Queue.take(received);
      expect([e1.type, e2.type, e3.type]).toEqual([
        "provider_session.updated",
        "provider_thread.updated",
        "turn.terminal",
      ]);
      yield* Fiber.join(streamFiber);
      expect(harness.fake.interruptCount).toBe(0);
      expect(
        harness.fetchPeer.mock.calls.some(([req]) =>
          (req instanceof Request ? req.url : String(req)).endsWith("/api/mesh/provider/reattach"),
        ),
      ).toBe(true);
      expect(lease.leaseId.length).toBeGreaterThan(0);
      yield* Deferred.await(harness.fake.releaseSignal);
      yield* Effect.promise(() => harness.dispose());
      yield* Effect.promise(() => NodeFs.rm(tempDir, { recursive: true, force: true, maxRetries: 10, retryDelay: 50 }));
    }),
  );

  it.live("forwards steerTurn, respondToRuntimeRequest, rollbackThread, forkThread, and readThreadSnapshot to worker", () =>
    Effect.gen(function* () {
      const harness = yield* Effect.promise(() => makeHarness());
      const received = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
      yield* Effect.scoped(
        Effect.gen(function* () {
          const remoteRuntime = yield* createRemoteSessionRuntime({
            ownerEnvironmentId,
            workerEnvironmentId,
            route: route(),
            projectId,
            openInput: {
              threadId,
              providerSessionId,
              modelSelection,
              runtimePolicy: { runtimeMode: "auto", interactionMode: "default", cwd: "/owner" },
            },
            remoteClient: harness.client,
          });
          const providerThread = yield* remoteRuntime.ensureThread({
            threadId,
            modelSelection,
            runtimePolicy: { runtimeMode: "auto", interactionMode: "default", cwd: "/owner" },
          } as unknown as ProviderAdapter.ProviderAdapterV2EnsureThreadInput);
          expect(providerThread.nativeThreadRef?.strength).toBe("strong");

          const pump = yield* Stream.runForEach(remoteRuntime.events, (event) =>
            Queue.offer(received, event),
          ).pipe(Effect.forkChild);

          yield* remoteRuntime.startTurn({
            threadId,
            runId: RunId.make("run-1"),
            runOrdinal: 1,
            attemptId: RunAttemptId.make("owner-attempt"),
            rootNodeId: NodeId.make("owner-root-node"),
            providerThread,
          } as unknown as ProviderAdapter.ProviderAdapterV2TurnInput);
          expect((yield* Queue.take(received)).type).toBe("provider_turn.updated");

          yield* remoteRuntime.steerTurn({
            threadId,
            runId: RunId.make("run-1"),
            providerThread,
            providerTurnId,
            message: {
              messageId: MessageId.make("steer-msg-1"),
              text: "Focus on edge cases",
              attachments: [],
              createdBy: "user",
              creationSource: "web",
            },
          });
          expect(harness.fake.steeredMessages).toEqual(["Focus on edge cases"]);

          yield* remoteRuntime.respondToRuntimeRequest({
            requestId: RuntimeRequestId.make("req-approval-1"),
            decision: "accept",
          });
          expect(harness.fake.runtimeRequestResponses).toEqual([
            { requestId: RuntimeRequestId.make("req-approval-1"), decision: "accept" },
          ]);

          yield* Deferred.succeed(harness.fake.terminalGate, undefined);
          expect((yield* Queue.take(received)).type).toBe("turn.terminal");

          const snapshot = yield* remoteRuntime.readThreadSnapshot({ providerThread });
          expect(snapshot.providerThread.id).toBe(providerThread.id);

          const rolledBack = yield* remoteRuntime.rollbackThread({
            providerThread,
            target: {
              type: "thread_start",
              checkpointId: CheckpointId.make("ckpt-1"),
              appRunOrdinal: 0,
            },
            providerThreadTurns: [],
          });
          expect(rolledBack.providerThread.id).toBe(providerThread.id);
          expect(harness.fake.rollbackCount).toBe(1);

          const forked = yield* remoteRuntime.forkThread({
            sourceProviderThread: providerThread,
            targetThreadId: ThreadId.make("forked-owner-thread"),
          });
          expect(forked.appThreadId).toBe("forked-owner-thread");
          expect(forked.providerSessionId).toBe(providerSessionId);
          expect(harness.fake.forkCount).toBe(1);

          yield* Fiber.interrupt(pump);
        }),
      );
      yield* Deferred.await(harness.fake.releaseSignal);
      yield* Effect.promise(() => harness.dispose());
    }),
  );

  it.live("routes owner session runtime startTurn and interruptTurn transparently to worker", () =>
    Effect.gen(function* () {
      const harness = yield* Effect.promise(() => makeHarness());
      const received = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
      yield* Effect.scoped(
        Effect.gen(function* () {
          const remoteRuntime = yield* createRemoteSessionRuntime({
            ownerEnvironmentId,
            workerEnvironmentId,
            route: route(),
            projectId,
            openInput: {
              threadId,
              providerSessionId,
              modelSelection,
              runtimePolicy: {
                runtimeMode: "auto",
                interactionMode: "default",
                cwd: "/owner-only-path",
              },
            },
            remoteClient: harness.client,
          });
          const providerThread = yield* remoteRuntime.ensureThread({
            threadId,
            modelSelection,
            runtimePolicy: {
              runtimeMode: "auto",
              interactionMode: "default",
              cwd: "/owner-only-path",
            },
          } as unknown as ProviderAdapter.ProviderAdapterV2EnsureThreadInput);
          const pump = yield* Stream.runForEach(remoteRuntime.events, (event) =>
            Queue.offer(received, event),
          ).pipe(Effect.forkChild);
          yield* remoteRuntime.startTurn({
            threadId,
            meshEnvironments: [{ environmentId: "s1", cwd: "/owner-only-path" }],
            providerThread,
          } as unknown as ProviderAdapter.ProviderAdapterV2TurnInput);
          expect(yield* Queue.take(received)).toEqual({
            ...expectedOwnerRunningTurnEvent,
            providerTurn: {
              ...expectedOwnerRunningTurnEvent.providerTurn,
              providerThreadId: providerThread.id,
            },
          });
          // Worker isolates lease-scoped session ID and overrides cwd to its local workspaceRoot.
          expect(harness.fake.openedSession?.providerSessionId).toMatch(/^mesh-lease:/);
          expect(harness.fake.openedSession?.runtimePolicy.cwd).not.toBe("/owner-only-path");
          expect(harness.fake.receivedLocalTargets).toBe(false);
          expect(harness.fake.ensureThreadCount).toBe(1);
          expect(harness.fake.startTurnNativeThreadId).toBe("native-codex-thread-1");
          yield* remoteRuntime.interruptTurn({
            providerThread,
            providerTurnId,
          });
          expect(yield* Queue.take(received)).toEqual({
            ...expectedOwnerInterruptedTurnEvent,
            providerThreadId: providerThread.id,
          });
          expect(harness.fake.interruptCount).toBe(1);
          expect(harness.fake.interruptTurnNativeThreadId).toBe("native-codex-thread-1");
          yield* Fiber.interrupt(pump);
        }),
      );
      yield* Deferred.await(harness.fake.releaseSignal);
      yield* Effect.promise(() => harness.dispose());
    }),
  );

  it("resolves cross-node worker route and projectId by repository/workspace identity when ProjectIds differ", () => {
    const ownerProjectId = ProjectId.make("owner-proj-1");
    const workerProjectId = ProjectId.make("worker-proj-99");
    const workspaceKey = normalizeMeshWorkspaceKey({
      repositoryKey: "github.com/t3tools/t3-mesh",
      workspaceRoot: "/srv/t3-mesh",
      title: "T3-Mesh",
    });
    const workerRoute = {
      ...route(),
      reachableProjects: [{ environmentId: workerEnvironmentId, projectId: workerProjectId }],
      projectIdentities: [
        {
          environmentId: workerEnvironmentId,
          projectId: workerProjectId,
          name: "T3-Mesh",
          workspaceKey,
        },
      ],
    };
    const selected = selectMeshProviderRoute({
      routes: [workerRoute],
      project: { environmentId: ownerEnvironmentId, projectId: ownerProjectId },
      providerInstanceId: modelSelection.instanceId,
      excludeExecutionNodeId: `server:${ownerEnvironmentId}`,
      allowCrossNodeProjectIdMatch: true,
      projectIdentity: { name: "T3-Mesh", workspaceKey },
    });
    expect(selected?.executionNodeId).toBe(`server:${workerEnvironmentId}`);
    expect(
      resolveWorkerProjectId(selected!, {
        projectId: ownerProjectId,
        environmentId: ownerEnvironmentId,
        allowCrossNodeProjectIdMatch: true,
        projectIdentity: { name: "T3-Mesh", workspaceKey },
      }),
    ).toBe(workerProjectId);
  });

  it("rejects ambiguous cross-node project identity matches when multiple worker projects share a key or name", () => {
    const ownerProjectId = ProjectId.make("owner-proj-ambiguous");
    const workerProjA = ProjectId.make("worker-proj-a");
    const workerProjB = ProjectId.make("worker-proj-b");
    const duplicateKey = normalizeMeshWorkspaceKey({ workspaceRoot: "/work/a/app", title: "App" });
    const ambiguousRoute = {
      ...route(),
      reachableProjects: [
        { environmentId: workerEnvironmentId, projectId: workerProjA },
        { environmentId: workerEnvironmentId, projectId: workerProjB },
      ],
      projectIdentities: [
        {
          environmentId: workerEnvironmentId,
          projectId: workerProjA,
          name: "App",
          workspaceKey: duplicateKey,
        },
        {
          environmentId: workerEnvironmentId,
          projectId: workerProjB,
          name: "App",
          workspaceKey: duplicateKey,
        },
      ],
    };
    expect(
      resolveWorkerProjectId(ambiguousRoute, {
        projectId: ownerProjectId,
        environmentId: ownerEnvironmentId,
        allowCrossNodeProjectIdMatch: true,
        projectIdentity: { name: "App", workspaceKey: duplicateKey },
      }),
    ).toBeUndefined();
    expect(
      selectMeshProviderRoute({
        routes: [ambiguousRoute],
        project: { environmentId: ownerEnvironmentId, projectId: ownerProjectId },
        providerInstanceId: modelSelection.instanceId,
        excludeExecutionNodeId: `server:${ownerEnvironmentId}`,
        allowCrossNodeProjectIdMatch: true,
        projectIdentity: { name: "App", workspaceKey: duplicateKey },
      }),
    ).toBeUndefined();
  });

  it("falls back to remote routing when local provider is installed but unauthenticated or disabled", () => {
    expect(
      isProviderLocallyReady(
        [
          {
            instanceId: modelSelection.instanceId,
            driver,
            enabled: true,
            installed: true,
            status: "ready",
            auth: { status: "unauthenticated" },
          } as never,
        ],
        modelSelection.instanceId,
      ),
    ).toBe(false);
    expect(
      isProviderLocallyReady(
        [
          {
            instanceId: modelSelection.instanceId,
            driver,
            enabled: false,
            installed: true,
            status: "ready",
            auth: { status: "authenticated" },
          } as never,
        ],
        modelSelection.instanceId,
      ),
    ).toBe(false);
    expect(
      isProviderLocallyReady(
        [
          {
            instanceId: modelSelection.instanceId,
            driver,
            enabled: true,
            installed: true,
            status: "ready",
            auth: { status: "authenticated" },
          } as never,
        ],
        modelSelection.instanceId,
      ),
    ).toBe(true);
  });

  it("cancels a long-running remote turn cleanly even after the initial 30s lease TTL has elapsed", async () => {
    const cancelled: string[] = [];
    const worker = new MeshProviderWorker(
      workerEnvironmentId,
      {
        execute: async () => undefined,
        cancel: async (leaseId) => {
          cancelled.push(leaseId);
        },
      },
      30_000,
    );
    const lease = worker.acquire({
      ownerEnvironmentId,
      route: route(),
      projectId,
      nowMs: 1_000,
    });
    // 90 seconds later (past the 30s initial lease TTL), owner cancels the running turn.
    await worker.cancel(lease, 91_000);
    expect(cancelled).toEqual([lease.leaseId]);
  });

  it.live("fails the remote session event stream cleanly with route_lost when worker drops", () =>
    Effect.gen(function* () {
      const harness = yield* Effect.promise(() => makeHarness({ workspaceExists: false }));
      const streamResult = yield* Effect.scoped(
        Effect.gen(function* () {
          const remoteRuntime = yield* createRemoteSessionRuntime({
            ownerEnvironmentId,
            workerEnvironmentId,
            route: route(),
            projectId,
            openInput: {
              threadId,
              providerSessionId,
              modelSelection,
              runtimePolicy: { runtimeMode: "auto", interactionMode: "default", cwd: "/owner" },
            },
            remoteClient: harness.client,
          });
          const providerThread = yield* remoteRuntime.ensureThread({
            threadId,
            modelSelection,
            runtimePolicy: { runtimeMode: "auto", interactionMode: "default", cwd: "/owner" },
          } as unknown as ProviderAdapter.ProviderAdapterV2EnsureThreadInput);
          yield* remoteRuntime.startTurn({
            threadId,
            providerThread,
          } as unknown as ProviderAdapter.ProviderAdapterV2TurnInput);
          return yield* Effect.result(Stream.runCollect(remoteRuntime.events));
        }),
      );
      expect(streamResult._tag).toBe("Failure");
      if (streamResult._tag === "Failure") {
        expect(streamResult.failure).toMatchObject({
          _tag: "ProviderAdapterEventStreamError",
          cause: { _tag: "MeshControlPlaneError", reason: "unavailable" },
        });
      }
      yield* Effect.promise(() => harness.dispose());
    }),
  );
});
