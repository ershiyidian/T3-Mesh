// @effect-diagnostics nodeBuiltinImport:off globalDate:off globalDateInEffect:off globalRandomInEffect:off globalTimers:off globalJsonInEffect:off effectFnOpportunity:off
import * as NodeFs from "node:fs/promises";
import * as NodePath from "node:path";
import {
  EnvironmentId,
  MeshControlPlaneError,
  MeshProviderRoute,
  MeshProviderRouteLease,
  NodeId,
  OrchestrationV2ConversationMessage,
  type OrchestrationV2ProviderThread,
  OrchestrationV2ProviderThread as OrchestrationV2ProviderThreadSchema,
  OrchestrationV2ProviderTurn,
  OrchestrationV2RuntimeRequest,
  ProjectId,
  ProviderSessionId,
  type ProviderThreadId,
  RunAttemptId,
  RunId,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import { MeshProviderWorker } from "./MeshProviderWorker.ts";

type SessionOpenInput = Parameters<
  ProviderSessionManager.ProviderSessionManagerV2["Service"]["open"]
>[0];

interface ExecutePayload {
  readonly session: SessionOpenInput;
  readonly turn: ProviderAdapter.ProviderAdapterV2TurnInput;
}

interface OwnerEventMapping {
  workerThreadId: ProviderThreadId;
  ownerThreadId: ProviderThreadId;
  workerSessionId: ProviderSessionId;
  ownerSessionId: ProviderSessionId;
  sourceRunId: RunId;
  targetRunId: RunId;
  sourceAttemptId: RunAttemptId;
  targetAttemptId: RunAttemptId;
  sourceRootNodeId: NodeId;
  targetRootNodeId: NodeId;
  sourceRunOrdinal: number;
  targetRunOrdinal: number;
}

interface SequencedFrame {
  readonly seq: number;
  readonly event: "provider" | "error";
  readonly rawEvent?: ProviderAdapter.ProviderAdapterV2Event;
  readonly data: unknown;
}

interface PersistedLeaseMeta {
  readonly lease: MeshProviderRouteLease;
  readonly ownerEnvironmentId: EnvironmentId;
  readonly threadId: string;
  readonly sourceRunId: string;
  readonly settled: boolean;
  readonly terminal: boolean;
  readonly cancelled: boolean;
  readonly updatedAtMs: number;
}

interface ActiveExecution {
  lease: MeshProviderRouteLease;
  readonly payload: ExecutePayload;
  readonly workspaceRoot: string;
  readonly workerSessionId: ProviderSessionId;
  mapping: OwnerEventMapping;
  cancelled: boolean;
  runtime?: ProviderAdapter.ProviderAdapterV2SessionRuntime;
  workerProviderThread?: OrchestrationV2ProviderThread;
  closeSubscription?: Effect.Effect<void>;
  providerTurnId?: string;
  terminal: boolean;
  settled: boolean;
  nextSeq: number;
  readonly frames: Array<SequencedFrame>;
  readonly subscribers: Set<Queue.Queue<Uint8Array, Cause.Done>>;
  detachedTimer?: ReturnType<typeof setTimeout> | undefined;
  retentionTimer?: ReturnType<typeof setTimeout> | undefined;
  persistChain: Promise<void>;
}

export interface MeshProviderRemoteHostLayerOptions {
  readonly detachedLeaseGraceMs?: number;
  readonly completedLeaseRetentionMs?: number;
  readonly leaseStoreDir?: string;
}

const DEFAULT_DETACHED_LEASE_GRACE_MS = 30 * 60_000;
const DEFAULT_COMPLETED_LEASE_RETENTION_MS = 10 * 60_000;

const ExecuteRequest = Schema.Struct({
  ownerEnvironmentId: EnvironmentId,
  route: MeshProviderRoute,
  projectId: ProjectId,
  operation: Schema.String,
  payload: Schema.Unknown,
});

const CancelRequest = Schema.Struct({ leaseId: Schema.String });

const ReattachRequest = Schema.Struct({
  leaseId: Schema.optional(Schema.String),
  ownerEnvironmentId: Schema.optional(EnvironmentId),
  threadId: Schema.optional(Schema.String),
  afterSeq: Schema.optional(Schema.Number),
});

const ControlRequest = Schema.Struct({
  operation: Schema.String,
  payload: Schema.Unknown,
});

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const json = (value: unknown, status = 200) =>
  HttpServerResponse.jsonUnsafe(value, { status });
const isMeshControlPlaneError = Schema.is(MeshControlPlaneError);

const failureResponse = (error: unknown) => {
  const reason =
    isMeshControlPlaneError(error)
      ? error.reason
      : error instanceof Error && error.message.includes("workspace")
        ? "unavailable"
        : "route_lost";
  const status = reason === "unauthorized" ? 403 : reason === "unavailable" ? 409 : 502;
  const message = error instanceof Error ? error.message : String(error);
  return json({ ok: false, reason, message }, status);
};

const encodeFrame = (event: string, data: unknown, seq?: number) =>
  new TextEncoder().encode(
    `${seq === undefined ? "" : `id: ${seq}\n`}event: ${event}\ndata: ${JSON.stringify(data)}\n\n`,
  );
const encodeProviderEvent = Schema.encodeUnknownSync(
  Schema.toCodecJson(ProviderAdapter.ProviderAdapterV2Event),
);
const decodeProviderEvent = Schema.decodeUnknownSync(
  Schema.toCodecJson(ProviderAdapter.ProviderAdapterV2Event),
);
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
const encodeThreadSnapshot = Schema.encodeUnknownSync(
  Schema.toCodecJson(ProviderThreadSnapshotWire),
);

function remapRemoteProviderEvent(
  event: ProviderAdapter.ProviderAdapterV2Event,
  mapping: OwnerEventMapping,
): ProviderAdapter.ProviderAdapterV2Event {
  const {
    workerThreadId,
    ownerThreadId,
    workerSessionId,
    ownerSessionId,
    sourceRunId,
    targetRunId,
    sourceAttemptId,
    targetAttemptId,
    sourceRootNodeId,
    targetRootNodeId,
    sourceRunOrdinal,
    targetRunOrdinal,
  } = mapping;
  const remapRun = (runId: RunId | null | undefined): RunId | null | undefined =>
    runId === sourceRunId ? targetRunId : runId;
  const remapNode = (nodeId: NodeId | null | undefined): NodeId | null | undefined =>
    nodeId === sourceRootNodeId ? targetRootNodeId : nodeId;

  switch (event.type) {
    case "provider_session.updated":
      return event.providerSession.id === workerSessionId
        ? {
            ...event,
            providerSession: {
              ...event.providerSession,
              id: ownerSessionId,
            },
          }
        : event;
    case "provider_thread.updated":
      return event.providerThread.id === workerThreadId ||
        event.providerThread.providerSessionId === workerSessionId
        ? {
            ...event,
            providerThread: {
              ...event.providerThread,
              ...(event.providerThread.id === workerThreadId ? { id: ownerThreadId } : {}),
              ...(event.providerThread.providerSessionId === workerSessionId
                ? { providerSessionId: ownerSessionId }
                : {}),
            },
          }
        : event;
    case "provider_turn.updated":
      return {
        ...event,
        providerTurn: {
          ...event.providerTurn,
          ...(event.providerTurn.providerThreadId === workerThreadId
            ? { providerThreadId: ownerThreadId }
            : {}),
          ...(event.providerTurn.nodeId === sourceRootNodeId
            ? { nodeId: targetRootNodeId }
            : {}),
          ...(event.providerTurn.runAttemptId === sourceAttemptId
            ? { runAttemptId: targetAttemptId }
            : {}),
          ...(event.providerTurn.ordinal === sourceRunOrdinal
            ? { ordinal: targetRunOrdinal }
            : {}),
        },
      };
    case "turn.terminal":
      return {
        ...event,
        ...(event.providerThreadId === workerThreadId ? { providerThreadId: ownerThreadId } : {}),
        ...(event.runOrdinal === sourceRunOrdinal ? { runOrdinal: targetRunOrdinal } : {}),
      };
    case "node.updated":
      return {
        ...event,
        node: {
          ...event.node,
          ...(event.node.providerThreadId === workerThreadId
            ? { providerThreadId: ownerThreadId }
            : {}),
          runId: remapRun(event.node.runId) ?? null,
          parentNodeId: remapNode(event.node.parentNodeId) ?? null,
          rootNodeId: remapNode(event.node.rootNodeId) ?? event.node.rootNodeId,
        },
      };
    case "subagent.updated":
      return {
        ...event,
        subagent: {
          ...event.subagent,
          runId: remapRun(event.subagent.runId) ?? null,
          parentNodeId: remapNode(event.subagent.parentNodeId) ?? event.subagent.parentNodeId,
        },
      };
    case "message.updated":
      return {
        ...event,
        message: {
          ...event.message,
          runId: remapRun(event.message.runId) ?? null,
          nodeId: remapNode(event.message.nodeId) ?? null,
        },
      };
    case "turn_item.updated":
      return {
        ...event,
        turnItem: {
          ...event.turnItem,
          ...(event.turnItem.providerThreadId === workerThreadId
            ? { providerThreadId: ownerThreadId }
            : {}),
          runId: remapRun(event.turnItem.runId) ?? null,
          nodeId: remapNode(event.turnItem.nodeId) ?? null,
        },
      };
    case "plan.updated":
      return {
        ...event,
        plan: {
          ...event.plan,
          runId: remapRun(event.plan.runId) ?? event.plan.runId,
          nodeId: remapNode(event.plan.nodeId) ?? event.plan.nodeId,
        },
      };
    case "steer.updated":
      return event.runId === sourceRunId ? { ...event, runId: targetRunId } : event;
    case "prompt_suggestion.updated":
      return event.runId === sourceRunId ? { ...event, runId: targetRunId } : event;
    case "runtime_request.updated":
      return event.runtimeRequest.responseCapability.type === "live" &&
        event.runtimeRequest.responseCapability.providerSessionId === workerSessionId
        ? {
            ...event,
            runtimeRequest: {
              ...event.runtimeRequest,
              responseCapability: {
                ...event.runtimeRequest.responseCapability,
                providerSessionId: ownerSessionId,
              },
            },
          }
        : event;
    default:
      return event;
  }
}

function parsePayload(payload: unknown): ExecutePayload | undefined {
  if (!isRecord(payload) || !isRecord(payload.session) || !isRecord(payload.turn)) return;
  if (
    typeof payload.session.threadId !== "string" ||
    typeof payload.session.providerSessionId !== "string" ||
    typeof payload.turn.providerThread !== "object" ||
    payload.turn.providerThread === null ||
    typeof payload.turn.threadId !== "string"
  )
    return;
  return payload as unknown as ExecutePayload;
}

function safeLeaseFileStem(leaseId: string): string {
  return encodeURIComponent(leaseId);
}

export const makeLayer = (options: MeshProviderRemoteHostLayerOptions = {}) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const hostScope = yield* Effect.scope;
      const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;
      const selfEnvironmentId = yield* identity.getEnvironmentId;
      const environmentAuth = yield* EnvironmentAuth.EnvironmentAuth;
      const projects = yield* ProjectService.ProjectService;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const serverConfig = yield* Effect.serviceOption(ServerConfig.ServerConfig);
      const runFork = Effect.runForkWith(yield* Effect.context<never>());

      const detachedLeaseGraceMs = Math.max(
        10,
        options.detachedLeaseGraceMs ?? DEFAULT_DETACHED_LEASE_GRACE_MS,
      );
      const completedLeaseRetentionMs = Math.max(
        100,
        options.completedLeaseRetentionMs ?? DEFAULT_COMPLETED_LEASE_RETENTION_MS,
      );
      const leaseStoreDir =
        options.leaseStoreDir ??
        (Option.isSome(serverConfig)
          ? path.join(serverConfig.value.stateDir, "mesh-provider-leases")
          : undefined);

      const active = new Map<string, ActiveExecution>();
      const retainedDiskLeases = new Map<
        string,
        { readonly meta: PersistedLeaseMeta; readonly frames: ReadonlyArray<SequencedFrame> }
      >();

      if (leaseStoreDir !== undefined) {
        yield* Effect.promise(async () => {
          await NodeFs.mkdir(leaseStoreDir, { recursive: true }).catch(() => undefined);
          const entries = await NodeFs.readdir(leaseStoreDir).catch(() => [] as string[]);
          const nowMs = Date.now();
          const maxAgeMs = Math.max(detachedLeaseGraceMs, completedLeaseRetentionMs);
          for (const entry of entries) {
            if (!entry.endsWith(".json")) continue;
            const metaPath = NodePath.join(leaseStoreDir, entry);
            const stem = entry.slice(0, -".json".length);
            const eventsPath = NodePath.join(leaseStoreDir, `${stem}.events.ndjson`);
            try {
              const rawMeta = JSON.parse(
                await NodeFs.readFile(metaPath, "utf8"),
              ) as PersistedLeaseMeta;
              if (nowMs - rawMeta.updatedAtMs > maxAgeMs || !rawMeta.settled) {
                await NodeFs.rm(metaPath, { force: true }).catch(() => undefined);
                await NodeFs.rm(eventsPath, { force: true }).catch(() => undefined);
                continue;
              }
              const rawLines = (await NodeFs.readFile(eventsPath, "utf8").catch(() => ""))
                .split(/\r?\n/)
                .filter((line) => line.trim().length > 0);
              const frames = rawLines.map((line) => JSON.parse(line) as SequencedFrame);
              retainedDiskLeases.set(rawMeta.lease.leaseId, { meta: rawMeta, frames });
            } catch {
              await NodeFs.rm(metaPath, { force: true }).catch(() => undefined);
              await NodeFs.rm(eventsPath, { force: true }).catch(() => undefined);
            }
          }
        });
      }

      const persistMeta = (execution: ActiveExecution) => {
        if (leaseStoreDir === undefined) return;
        const stem = safeLeaseFileStem(execution.lease.leaseId);
        const metaPath = NodePath.join(leaseStoreDir, `${stem}.json`);
        const meta: PersistedLeaseMeta = {
          lease: execution.lease,
          ownerEnvironmentId: execution.lease.ownerEnvironmentId,
          threadId: execution.payload.session.threadId,
          sourceRunId: String(execution.mapping.sourceRunId),
          settled: execution.settled,
          terminal: execution.terminal,
          cancelled: execution.cancelled,
          updatedAtMs: Date.now(),
        };
        execution.persistChain = execution.persistChain
          .then(async () => {
            await NodeFs.mkdir(leaseStoreDir, { recursive: true });
            await NodeFs.writeFile(metaPath, JSON.stringify(meta), "utf8");
          })
          .catch(() => undefined);
      };

      const persistFrame = (execution: ActiveExecution, frame: SequencedFrame) => {
        if (leaseStoreDir === undefined) return;
        const stem = safeLeaseFileStem(execution.lease.leaseId);
        const eventsPath = NodePath.join(leaseStoreDir, `${stem}.events.ndjson`);
        const serialized = `${JSON.stringify({
          seq: frame.seq,
          event: frame.event,
          data: frame.data,
        })}\n`;
        execution.persistChain = execution.persistChain
          .then(async () => {
            await NodeFs.mkdir(leaseStoreDir, { recursive: true });
            await NodeFs.appendFile(eventsPath, serialized, "utf8");
          })
          .catch(() => undefined);
      };

      const removePersistedLease = (leaseId: string) => {
        retainedDiskLeases.delete(leaseId);
        if (leaseStoreDir === undefined) return;
        const stem = safeLeaseFileStem(leaseId);
        void NodeFs.rm(NodePath.join(leaseStoreDir, `${stem}.json`), { force: true }).catch(
          () => undefined,
        );
        void NodeFs.rm(NodePath.join(leaseStoreDir, `${stem}.events.ndjson`), { force: true }).catch(
          () => undefined,
        );
      };

      const clearDetachedTimer = (execution: ActiveExecution) => {
        if (execution.detachedTimer !== undefined) {
          clearTimeout(execution.detachedTimer);
          execution.detachedTimer = undefined;
        }
      };

      const clearRetentionTimer = (execution: ActiveExecution) => {
        if (execution.retentionTimer !== undefined) {
          clearTimeout(execution.retentionTimer);
          execution.retentionTimer = undefined;
        }
      };

      const worker = new MeshProviderWorker(selfEnvironmentId, {
        execute: async () => undefined,
        cancel: async (leaseId) => {
          const execution = active.get(leaseId);
          if (execution === undefined) return;
          execution.cancelled = true;
        },
      });

      const evictExecution = (execution: ActiveExecution) => {
        clearDetachedTimer(execution);
        clearRetentionTimer(execution);
        active.delete(execution.lease.leaseId);
        removePersistedLease(execution.lease.leaseId);
      };

      yield* Scope.addFinalizer(
        hostScope,
        Effect.sync(() => {
          for (const execution of active.values()) {
            clearDetachedTimer(execution);
            clearRetentionTimer(execution);
          }
        }),
      );

      const scheduleCompletedRetention = (execution: ActiveExecution) => {
        clearDetachedTimer(execution);
        clearRetentionTimer(execution);
        execution.retentionTimer = setTimeout(() => {
          evictExecution(execution);
        }, completedLeaseRetentionMs);
        execution.retentionTimer.unref?.();
      };

      const terminateDetachedExecution = (execution: ActiveExecution) =>
        Effect.gen(function* () {
          if (execution.settled || execution.subscribers.size > 0) return;
          execution.cancelled = true;
          const nowMs = yield* Clock.currentTimeMillis;
          yield* Effect.tryPromise({
            try: () => worker.cancel(execution.lease, nowMs),
            catch: () => undefined,
          }).pipe(Effect.ignore);
          if (execution.runtime !== undefined && execution.providerTurnId !== undefined) {
            yield* execution.runtime
              .interruptTurn({
                providerThread:
                  execution.workerProviderThread ?? execution.payload.turn.providerThread,
                providerTurnId:
                  execution.providerTurnId as ProviderAdapter.ProviderAdapterV2InterruptInput["providerTurnId"],
                requestRuntimeRestart: true,
              })
              .pipe(Effect.ignoreCause);
          }
          yield* execution.closeSubscription ?? Effect.void;
          yield* sessions
            .release({
              providerSessionId: execution.workerSessionId,
              reason: "manual_shutdown",
            })
            .pipe(Effect.ignoreCause);
          worker.release(execution.lease);
          execution.settled = true;
          evictExecution(execution);
        });

      const scheduleDetachedTimerIfIdle = (execution: ActiveExecution) => {
        if (execution.settled || execution.cancelled || execution.subscribers.size > 0) return;
        clearDetachedTimer(execution);
        execution.detachedTimer = setTimeout(() => {
          execution.detachedTimer = undefined;
          runFork(terminateDetachedExecution(execution));
        }, detachedLeaseGraceMs);
        execution.detachedTimer.unref?.();
      };

      const publishFrame = Effect.fnUntraced(function* (
        execution: ActiveExecution,
        event: "provider" | "error",
        data: unknown,
        rawEvent?: ProviderAdapter.ProviderAdapterV2Event,
      ) {
        const seq = execution.nextSeq++;
        const frame: SequencedFrame = {
          seq,
          event,
          ...(rawEvent === undefined ? {} : { rawEvent }),
          data,
        };
        execution.frames.push(frame);
        persistFrame(execution, frame);
        const bytes = encodeFrame(event, data, seq);
        for (const subscriber of execution.subscribers) {
          yield* Queue.offer(subscriber, bytes).pipe(Effect.ignoreCause);
        }
      });

      const settleSubscribers = Effect.fnUntraced(function* (execution: ActiveExecution) {
        execution.settled = true;
        persistMeta(execution);
        const subscribers = [...execution.subscribers];
        execution.subscribers.clear();
        for (const subscriber of subscribers) {
          yield* Queue.end(subscriber).pipe(Effect.ignoreCause);
        }
        scheduleCompletedRetention(execution);
      });

      const makeSubscriberStream = (input: {
        readonly execution: ActiveExecution;
        readonly afterSeq: number;
        readonly reattached: boolean;
      }): Stream.Stream<Uint8Array> =>
        Stream.unwrap(
          Effect.gen(function* () {
            const { execution, afterSeq, reattached } = input;
            clearDetachedTimer(execution);
            const leaseFrame = encodeFrame("lease", {
              lease: execution.lease,
              ...(reattached ? { reattached: true } : {}),
            });
            const missedFrames = execution.frames
              .filter((frame) => frame.seq > afterSeq)
              .map((frame) => {
                const payloadData =
                  frame.event === "provider" && frame.rawEvent !== undefined
                    ? encodeProviderEvent(remapRemoteProviderEvent(frame.rawEvent, execution.mapping))
                    : frame.data;
                return encodeFrame(frame.event, payloadData, frame.seq);
              });

            if (execution.settled) {
              return Stream.fromIterable([leaseFrame, ...missedFrames]);
            }

            const liveQueue = yield* Queue.unbounded<Uint8Array, Cause.Done>();
            execution.subscribers.add(liveQueue);
            return Stream.concat(
              Stream.fromIterable([leaseFrame, ...missedFrames]),
              Stream.fromQueue(liveQueue),
            ).pipe(
              Stream.ensuring(
                Effect.sync(() => {
                  execution.subscribers.delete(liveQueue);
                  scheduleDetachedTimerIfIdle(execution);
                }),
              ),
            );
          }),
        );

      const startWorkerExecution = (execution: ActiveExecution) =>
        Effect.gen(function* () {
          const { payload, workerSessionId, workspaceRoot } = execution;
          if (execution.cancelled) return;
          const turnNativeRef = payload.turn.providerThread.nativeThreadRef;
          const turnNativeId = turnNativeRef?.nativeId ?? null;
          const workerSession: SessionOpenInput = {
            ...payload.session,
            providerSessionId: workerSessionId,
            ...(turnNativeId !== null &&
            turnNativeRef?.strength === "strong" &&
            !turnNativeId.startsWith("mesh-remote:")
              ? { initialNativeThreadId: turnNativeId }
              : {}),
            runtimePolicy: {
              ...payload.session.runtimePolicy,
              cwd: workspaceRoot,
            },
          };
          const runtime = yield* sessions.open(workerSession);
          execution.runtime = runtime;
          const workerProviderThread = yield* runtime.ensureThread({
            threadId: payload.session.threadId,
            modelSelection: payload.session.modelSelection,
            runtimePolicy: workerSession.runtimePolicy,
          });
          execution.workerProviderThread = workerProviderThread;
          execution.mapping = {
            ...execution.mapping,
            workerThreadId: workerProviderThread.id,
          };
          const subscription =
            runtime.subscribeEvents === undefined
              ? { events: runtime.events, close: Effect.void }
              : yield* runtime.subscribeEvents;
          execution.closeSubscription = subscription.close;
          yield* runtime.startTurn({
            ...payload.turn,
            providerThread: workerProviderThread,
          });
          yield* subscription.events.pipe(
            Stream.runForEach((rawEvent) =>
              Effect.gen(function* () {
                const nowMs = yield* Clock.currentTimeMillis;
                const renewed = yield* Effect.try({
                  try: () => worker.resume(execution.lease, nowMs),
                  catch: () => undefined,
                }).pipe(Effect.option);
                if (Option.isSome(renewed)) {
                  execution.lease = renewed.value;
                }
                if (
                  rawEvent.type === "provider_turn.updated" &&
                  rawEvent.providerTurn.status === "running"
                ) {
                  execution.providerTurnId = rawEvent.providerTurn.id;
                  if (execution.cancelled) {
                    yield* runtime
                      .interruptTurn({
                        providerThread: workerProviderThread,
                        providerTurnId: rawEvent.providerTurn.id,
                        requestRuntimeRestart: true,
                      })
                      .pipe(Effect.ignoreCause);
                  }
                }
                if (rawEvent.type === "turn.terminal") {
                  execution.terminal = true;
                }
                const remapped = remapRemoteProviderEvent(rawEvent, execution.mapping);
                yield* publishFrame(
                  execution,
                  "provider",
                  encodeProviderEvent(remapped),
                  rawEvent,
                );
              }),
            ),
          );
        }).pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.void
              : publishFrame(execution, "error", {
                  reason: "route_lost",
                  message: `Provider execution failed: ${String(cause)}`,
                }),
          ),
          Effect.ensuring(
            Effect.gen(function* () {
              yield* execution.closeSubscription ?? Effect.void;
              if (
                execution.runtime !== undefined &&
                !execution.terminal &&
                !execution.cancelled &&
                execution.providerTurnId !== undefined
              ) {
                yield* execution.runtime
                  .interruptTurn({
                    providerThread:
                      execution.workerProviderThread ?? execution.payload.turn.providerThread,
                    providerTurnId:
                      execution.providerTurnId as ProviderAdapter.ProviderAdapterV2InterruptInput["providerTurnId"],
                    requestRuntimeRestart: true,
                  })
                  .pipe(Effect.ignoreCause);
              }
              yield* sessions
                .release({
                  providerSessionId: execution.workerSessionId,
                  reason: "manual_shutdown",
                })
                .pipe(Effect.ignoreCause);
              worker.release(execution.lease);
              if (!execution.settled) {
                yield* settleSubscribers(execution);
              }
            }),
          ),
          Effect.forkIn(hostScope),
        );

      const authenticatePeerWrite = Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const client = yield* environmentAuth.authenticateMcpClient(request).pipe(Effect.result);
        if (client._tag === "Failure") {
          return Option.some(HttpServerResponse.empty({ status: 401 }));
        }
        if (!client.success.peerLink || client.success.access === "read-only") {
          return Option.some(HttpServerResponse.empty({ status: 403 }));
        }
        return Option.none<HttpServerResponse.HttpServerResponse>();
      });

      const execute = Effect.fn("MeshProviderRemoteHost.execute")(function* () {
        const rejected = yield* authenticatePeerWrite;
        if (Option.isSome(rejected)) return rejected.value;
        const request = yield* HttpServerRequest.HttpServerRequest;
        const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
        const decoded = yield* Schema.decodeUnknownEffect(ExecuteRequest)(body).pipe(
          Effect.mapError(
            () =>
              new MeshControlPlaneError({
                reason: "unavailable",
                message: "Invalid provider execution request.",
                environmentId: selfEnvironmentId,
              }),
          ),
          Effect.result,
        );
        if (decoded._tag === "Failure") return failureResponse(decoded.failure);
        const input = decoded.success;
        if (input.operation !== "provider.turn.start")
          return failureResponse(
            new MeshControlPlaneError({
              reason: "unavailable",
              message: `Unsupported provider operation ${input.operation}.`,
              environmentId: selfEnvironmentId,
            }),
          );
        const payload = parsePayload(input.payload);
        if (payload === undefined)
          return failureResponse(
            new MeshControlPlaneError({
              reason: "unavailable",
              message: "The provider execution payload is incomplete.",
              environmentId: selfEnvironmentId,
            }),
          );

        if (payload.turn.restartContinuationOfRunId !== undefined) {
          const adoptable = [...active.values()].find(
            (candidate) =>
              candidate.lease.ownerEnvironmentId === input.ownerEnvironmentId &&
              candidate.payload.session.threadId === payload.session.threadId &&
              !candidate.cancelled &&
              candidate.mapping.targetRunId === payload.turn.restartContinuationOfRunId,
          );
          if (adoptable !== undefined) {
            adoptable.mapping = {
              ...adoptable.mapping,
              ownerThreadId: payload.turn.providerThread.id,
              ownerSessionId: payload.session.providerSessionId,
              targetRunId: payload.turn.runId,
              targetAttemptId: payload.turn.attemptId,
              targetRootNodeId: payload.turn.rootNodeId,
              targetRunOrdinal: payload.turn.runOrdinal,
            };
            persistMeta(adoptable);
            return HttpServerResponse.stream(
              makeSubscriberStream({
                execution: adoptable,
                afterSeq: 0,
                reattached: true,
              }),
              {
                contentType: "text/event-stream",
                headers: { "cache-control": "no-cache", connection: "keep-alive" },
              },
            );
          }
        }

        const project = yield* projects.getById(input.projectId).pipe(
          Effect.flatMap(
            Option.match({
              onNone: () =>
                Effect.fail(
                  new MeshControlPlaneError({
                    reason: "unavailable",
                    message: "The provider worker cannot reach the requested project workspace.",
                    environmentId: selfEnvironmentId,
                  }),
                ),
              onSome: Effect.succeed,
            }),
          ),
          Effect.result,
        );
        if (project._tag === "Failure") return failureResponse(project.failure);
        const workspaceRoot = yield* fileSystem
          .realPath(path.resolve(project.success.workspaceRoot))
          .pipe(Effect.result);
        if (workspaceRoot._tag === "Failure")
          return failureResponse(
            new MeshControlPlaneError({
              reason: "unavailable",
              message: "The provider worker cannot reach the requested project workspace.",
              environmentId: selfEnvironmentId,
            }),
          );
        if (
          input.route.executionNodeId !== `server:${selfEnvironmentId}` ||
          !input.route.reachableProjects.some(
            (ref) => ref.environmentId === selfEnvironmentId && ref.projectId === input.projectId,
          )
        )
          return failureResponse(
            new MeshControlPlaneError({
              reason: "unavailable",
              message:
                "The selected provider route cannot reach the requested project workspace.",
              environmentId: selfEnvironmentId,
            }),
          );

        const lease = worker.acquire({
          ownerEnvironmentId: input.ownerEnvironmentId,
          route: input.route,
          projectId: input.projectId,
          nowMs: yield* Clock.currentTimeMillis,
        });
        const workerSessionId = ProviderSessionId.make(`mesh-lease:${lease.leaseId}`);
        const fallbackRunId = (payload.turn.runId ?? RunId.make("mesh-run")) as RunId;
        const fallbackAttemptId = (payload.turn.attemptId ??
          RunAttemptId.make("mesh-attempt")) as RunAttemptId;
        const fallbackRootNodeId = (payload.turn.rootNodeId ??
          NodeId.make("mesh-root-node")) as NodeId;
        const fallbackRunOrdinal =
          typeof payload.turn.runOrdinal === "number" ? payload.turn.runOrdinal : 1;
        const execution: ActiveExecution = {
          lease,
          payload,
          workspaceRoot: workspaceRoot.success,
          workerSessionId,
          mapping: {
            workerThreadId: payload.turn.providerThread.id,
            ownerThreadId: payload.turn.providerThread.id,
            workerSessionId,
            ownerSessionId: payload.session.providerSessionId,
            sourceRunId: fallbackRunId,
            targetRunId: fallbackRunId,
            sourceAttemptId: fallbackAttemptId,
            targetAttemptId: fallbackAttemptId,
            sourceRootNodeId: fallbackRootNodeId,
            targetRootNodeId: fallbackRootNodeId,
            sourceRunOrdinal: fallbackRunOrdinal,
            targetRunOrdinal: fallbackRunOrdinal,
          },
          cancelled: false,
          terminal: false,
          settled: false,
          nextSeq: 1,
          frames: [],
          subscribers: new Set(),
          persistChain: Promise.resolve(),
        };
        active.set(lease.leaseId, execution);
        persistMeta(execution);

        const bodyStream = makeSubscriberStream({
          execution,
          afterSeq: 0,
          reattached: false,
        });
        yield* startWorkerExecution(execution);

        return HttpServerResponse.stream(bodyStream, {
          contentType: "text/event-stream",
          headers: { "cache-control": "no-cache", connection: "keep-alive" },
        });
      });

      const reattach = Effect.fn("MeshProviderRemoteHost.reattach")(function* () {
        const rejected = yield* authenticatePeerWrite;
        if (Option.isSome(rejected)) return rejected.value;
        const request = yield* HttpServerRequest.HttpServerRequest;
        const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
        const decoded = yield* Schema.decodeUnknownEffect(ReattachRequest)(body).pipe(
          Effect.mapError(
            () =>
              new MeshControlPlaneError({
                reason: "unavailable",
                message: "Invalid provider reattach request.",
                environmentId: selfEnvironmentId,
              }),
          ),
          Effect.result,
        );
        if (decoded._tag === "Failure") return failureResponse(decoded.failure);
        const input = decoded.success;
        const afterSeq = Math.max(0, Math.floor(input.afterSeq ?? 0));

        let execution =
          input.leaseId !== undefined ? active.get(input.leaseId) : undefined;
        if (
          execution === undefined &&
          input.ownerEnvironmentId !== undefined &&
          input.threadId !== undefined
        ) {
          for (const candidate of active.values()) {
            if (
              candidate.lease.ownerEnvironmentId === input.ownerEnvironmentId &&
              candidate.payload.session.threadId === input.threadId &&
              !candidate.cancelled
            ) {
              execution = candidate;
            }
          }
        }

        if (execution !== undefined) {
          const nowMs = yield* Clock.currentTimeMillis;
          const renewed = yield* Effect.try({
            try: () => worker.resume(execution.lease, nowMs),
            catch: () => undefined,
          }).pipe(Effect.option);
          if (Option.isSome(renewed)) {
            execution.lease = renewed.value;
          }
          return HttpServerResponse.stream(
            makeSubscriberStream({
              execution,
              afterSeq,
              reattached: true,
            }),
            {
              contentType: "text/event-stream",
              headers: { "cache-control": "no-cache", connection: "keep-alive" },
            },
          );
        }

        const retained =
          input.leaseId !== undefined
            ? retainedDiskLeases.get(input.leaseId)
            : [...retainedDiskLeases.values()].find(
                (entry) =>
                  entry.meta.ownerEnvironmentId === input.ownerEnvironmentId &&
                  entry.meta.threadId === input.threadId,
              );
        if (retained !== undefined) {
          const chunks = [
            encodeFrame("lease", { lease: retained.meta.lease, reattached: true }),
            ...retained.frames
              .filter((frame) => frame.seq > afterSeq)
              .map((frame) => encodeFrame(frame.event, frame.data, frame.seq)),
          ];
          return HttpServerResponse.stream(Stream.fromIterable(chunks), {
            contentType: "text/event-stream",
            headers: { "cache-control": "no-cache", connection: "keep-alive" },
          });
        }

        return failureResponse(
          new MeshControlPlaneError({
            reason: "route_lost",
            message: "The provider execution lease is no longer active.",
            environmentId: selfEnvironmentId,
          }),
        );
      });

      const cancel = Effect.fn("MeshProviderRemoteHost.cancel")(function* () {
        const rejected = yield* authenticatePeerWrite;
        if (Option.isSome(rejected)) return rejected.value;
        const request = yield* HttpServerRequest.HttpServerRequest;
        const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
        const input = yield* Schema.decodeUnknownEffect(CancelRequest)(body).pipe(
          Effect.mapError(
            () =>
              new MeshControlPlaneError({
                reason: "unavailable",
                message: "leaseId is required.",
                environmentId: selfEnvironmentId,
              }),
          ),
          Effect.result,
        );
        if (input._tag === "Failure") return failureResponse(input.failure);
        const execution = active.get(input.success.leaseId);
        if (execution === undefined || execution.settled)
          return failureResponse(
            new MeshControlPlaneError({
              reason: "route_lost",
              message: "The provider execution lease is no longer active.",
              environmentId: selfEnvironmentId,
            }),
          );
        clearDetachedTimer(execution);
        const nowMs = yield* Clock.currentTimeMillis;
        yield* Effect.tryPromise({
          try: () => worker.cancel(execution.lease, nowMs),
          catch: (cause) =>
            new MeshControlPlaneError({
              reason: "route_lost",
              message: String(cause),
              environmentId: selfEnvironmentId,
            }),
        }).pipe(Effect.result);
        if (execution.runtime !== undefined && execution.providerTurnId !== undefined) {
          yield* execution.runtime
            .interruptTurn({
              providerThread:
                execution.workerProviderThread ?? execution.payload.turn.providerThread,
              providerTurnId:
                execution.providerTurnId as ProviderAdapter.ProviderAdapterV2InterruptInput["providerTurnId"],
              requestRuntimeRestart: true,
            })
            .pipe(Effect.ignoreCause);
        }
        return json({ ok: true, leaseId: input.success.leaseId });
      });

      const withTransientWorkerRuntime = <A, E = never>(input: {
        readonly projectId: ProjectId;
        readonly session: SessionOpenInput;
        readonly providerThread: OrchestrationV2ProviderThread;
        readonly leaseId?: string;
        readonly use: (ctx: {
          readonly runtime: ProviderAdapter.ProviderAdapterV2SessionRuntime;
          readonly workerProviderThread: OrchestrationV2ProviderThread;
        }) => Effect.Effect<A, E>;
      }): Effect.Effect<A, MeshControlPlaneError> =>
        Effect.gen(function* () {
          const existing =
            input.leaseId !== undefined ? active.get(input.leaseId) : undefined;
          if (
            existing?.runtime !== undefined &&
            existing.workerProviderThread !== undefined &&
            !existing.settled
          ) {
            return yield* input
              .use({
                runtime: existing.runtime,
                workerProviderThread: existing.workerProviderThread,
              })
              .pipe(
                Effect.mapError(
                  (cause) =>
                    new MeshControlPlaneError({
                      reason: "route_lost",
                      message: cause instanceof Error ? cause.message : String(cause),
                      environmentId: selfEnvironmentId,
                    }),
                ),
              );
          }

          const project = yield* projects.getById(input.projectId).pipe(
            Effect.mapError(
              (cause) =>
                new MeshControlPlaneError({
                  reason: "unavailable",
                  message: String(cause),
                  environmentId: selfEnvironmentId,
                }),
            ),
            Effect.flatMap(
              Option.match({
                onNone: () =>
                  Effect.fail(
                    new MeshControlPlaneError({
                      reason: "unavailable",
                      message: "The provider worker cannot reach the requested project workspace.",
                      environmentId: selfEnvironmentId,
                    }),
                  ),
                onSome: Effect.succeed,
              }),
            ),
          );
          const workspaceRoot = yield* fileSystem
            .realPath(path.resolve(project.workspaceRoot))
            .pipe(
              Effect.mapError(
                () =>
                  new MeshControlPlaneError({
                    reason: "unavailable",
                    message: "The provider worker cannot reach the requested project workspace.",
                    environmentId: selfEnvironmentId,
                  }),
              ),
            );
          const controlSessionId = ProviderSessionId.make(
            `mesh-control:${Date.now()}:${Math.random().toString(36).slice(2, 8)}`,
          );
          const nativeId = input.providerThread.nativeThreadRef?.nativeId ?? null;
          const workerSession: SessionOpenInput = {
            ...input.session,
            providerSessionId: controlSessionId,
            ...(nativeId !== null &&
            input.providerThread.nativeThreadRef?.strength === "strong" &&
            !nativeId.startsWith("mesh-remote:")
              ? { initialNativeThreadId: nativeId }
              : {}),
            runtimePolicy: {
              ...input.session.runtimePolicy,
              cwd: workspaceRoot,
            },
          };
          return yield* Effect.acquireUseRelease(
            sessions.open(workerSession).pipe(
              Effect.mapError(
                (cause) =>
                  new MeshControlPlaneError({
                    reason: "unavailable",
                    message: cause.message,
                    environmentId: selfEnvironmentId,
                  }),
              ),
            ),
            (runtime) =>
              runtime
                .ensureThread({
                  threadId: input.session.threadId,
                  modelSelection: input.session.modelSelection,
                  runtimePolicy: workerSession.runtimePolicy,
                })
                .pipe(
                  Effect.flatMap((workerProviderThread) =>
                    input.use({ runtime, workerProviderThread }),
                  ),
                  Effect.mapError(
                    (cause) =>
                      new MeshControlPlaneError({
                        reason: "route_lost",
                        message: cause instanceof Error ? cause.message : String(cause),
                        environmentId: selfEnvironmentId,
                      }),
                  ),
                ),
            () =>
              sessions
                .release({
                  providerSessionId: controlSessionId,
                  reason: "manual_shutdown",
                })
                .pipe(Effect.ignoreCause),
          );
        });

      const control = Effect.fn("MeshProviderRemoteHost.control")(function* () {
        const rejected = yield* authenticatePeerWrite;
        if (Option.isSome(rejected)) return rejected.value;
        const request = yield* HttpServerRequest.HttpServerRequest;
        const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
        const decoded = yield* Schema.decodeUnknownEffect(ControlRequest)(body).pipe(
          Effect.mapError(
            () =>
              new MeshControlPlaneError({
                reason: "unavailable",
                message: "Invalid provider control request.",
                environmentId: selfEnvironmentId,
              }),
          ),
          Effect.result,
        );
        if (decoded._tag === "Failure") return failureResponse(decoded.failure);
        const { operation, payload } = decoded.success;
        if (!isRecord(payload)) {
          return failureResponse(
            new MeshControlPlaneError({
              reason: "unavailable",
              message: "Control payload must be an object.",
              environmentId: selfEnvironmentId,
            }),
          );
        }

        if (operation === "provider.turn.steer") {
          const leaseId = typeof payload.leaseId === "string" ? payload.leaseId : undefined;
          const execution = leaseId !== undefined ? active.get(leaseId) : undefined;
          if (
            execution === undefined ||
            execution.settled ||
            execution.runtime === undefined ||
            execution.workerProviderThread === undefined ||
            !isRecord(payload.steer)
          ) {
            return failureResponse(
              new MeshControlPlaneError({
                reason: "route_lost",
                message: "No active remote provider turn is available to steer.",
                environmentId: selfEnvironmentId,
              }),
            );
          }
          const steerInput =
            payload.steer as unknown as ProviderAdapter.ProviderAdapterV2SteerInput;
          const outcome = yield* execution.runtime
            .steerTurn({
              ...steerInput,
              providerThread: execution.workerProviderThread,
              providerTurnId: (execution.providerTurnId ??
                steerInput.providerTurnId) as ProviderAdapter.ProviderAdapterV2SteerInput["providerTurnId"],
            })
            .pipe(Effect.result);
          if (outcome._tag === "Failure") {
            return failureResponse(
              new MeshControlPlaneError({
                reason: "unavailable",
                message:
                  outcome.failure instanceof Error
                    ? outcome.failure.message
                    : String(outcome.failure),
                environmentId: selfEnvironmentId,
              }),
            );
          }
          return json({ ok: true });
        }

        if (operation === "provider.runtime_request.respond") {
          const leaseId = typeof payload.leaseId === "string" ? payload.leaseId : undefined;
          const ownerSessionId =
            typeof payload.ownerSessionId === "string" ? payload.ownerSessionId : undefined;
          const execution =
            (leaseId !== undefined ? active.get(leaseId) : undefined) ??
            [...active.values()].find(
              (candidate) =>
                !candidate.settled &&
                candidate.mapping.ownerSessionId === ownerSessionId &&
                candidate.runtime !== undefined,
            );
          if (
            execution === undefined ||
            execution.runtime === undefined ||
            !isRecord(payload.response)
          ) {
            return failureResponse(
              new MeshControlPlaneError({
                reason: "route_lost",
                message: "No active remote provider session owns this runtime request.",
                environmentId: selfEnvironmentId,
              }),
            );
          }
          const responseInput =
            payload.response as unknown as ProviderAdapter.ProviderAdapterV2RuntimeRequestResponseInput;
          const outcome = yield* execution.runtime
            .respondToRuntimeRequest(responseInput)
            .pipe(Effect.result);
          if (outcome._tag === "Failure") {
            return failureResponse(
              new MeshControlPlaneError({
                reason: "route_lost",
                message:
                  outcome.failure instanceof Error
                    ? outcome.failure.message
                    : String(outcome.failure),
                environmentId: selfEnvironmentId,
              }),
            );
          }
          return json({ ok: true });
        }

        if (
          operation === "provider.thread.rollback" ||
          operation === "provider.thread.fork" ||
          operation === "provider.thread.snapshot"
        ) {
          if (
            typeof payload.projectId !== "string" ||
            !isRecord(payload.session) ||
            !isRecord(payload.providerThread)
          ) {
            return failureResponse(
              new MeshControlPlaneError({
                reason: "unavailable",
                message: "Incomplete remote thread control payload.",
                environmentId: selfEnvironmentId,
              }),
            );
          }
          const projectId = ProjectId.make(payload.projectId);
          const session = payload.session as unknown as SessionOpenInput;
          const ownerProviderThread = decodeProviderThread(payload.providerThread);
          const leaseId = typeof payload.leaseId === "string" ? payload.leaseId : undefined;

          if (operation === "provider.thread.snapshot") {
            const snapshotResult = yield* withTransientWorkerRuntime({
              projectId,
              session,
              providerThread: ownerProviderThread,
              ...(leaseId === undefined ? {} : { leaseId }),
              use: ({ runtime, workerProviderThread }) =>
                runtime
                  .readThreadSnapshot({ providerThread: workerProviderThread })
                  .pipe(
                    Effect.map((snapshot) => ({
                      ...snapshot,
                      providerThread: {
                        ...snapshot.providerThread,
                        id: ownerProviderThread.id,
                        providerSessionId: session.providerSessionId,
                      },
                    })),
                  ),
            }).pipe(Effect.result);
            if (snapshotResult._tag === "Failure") return failureResponse(snapshotResult.failure);
            return json({
              ok: true,
              snapshot: encodeThreadSnapshot(snapshotResult.success),
            });
          }

          if (operation === "provider.thread.rollback") {
            const rollback =
              payload.rollback as unknown as ProviderAdapter.ProviderAdapterV2RollbackThreadInput;
            const rollbackResult = yield* withTransientWorkerRuntime({
              projectId,
              session,
              providerThread: ownerProviderThread,
              ...(leaseId === undefined ? {} : { leaseId }),
              use: ({ runtime, workerProviderThread }) =>
                runtime
                  .rollbackThread({
                    ...rollback,
                    providerThread: workerProviderThread,
                  })
                  .pipe(
                    Effect.map((snapshot) => ({
                      ...snapshot,
                      providerThread: {
                        ...snapshot.providerThread,
                        id: ownerProviderThread.id,
                        providerSessionId: session.providerSessionId,
                      },
                    })),
                  ),
            }).pipe(Effect.result);
            if (rollbackResult._tag === "Failure") return failureResponse(rollbackResult.failure);
            return json({
              ok: true,
              snapshot: encodeThreadSnapshot(rollbackResult.success),
            });
          }

          const fork =
            payload.fork as unknown as ProviderAdapter.ProviderAdapterV2ForkThreadInput;
          const forkResult = yield* withTransientWorkerRuntime({
            projectId,
            session,
            providerThread: ownerProviderThread,
            ...(leaseId === undefined ? {} : { leaseId }),
            use: ({ runtime, workerProviderThread }) =>
              runtime
                .forkThread({
                  ...fork,
                  sourceProviderThread: workerProviderThread,
                })
                .pipe(
                  Effect.map((forked) => ({
                    ...forked,
                    providerSessionId: session.providerSessionId,
                  })),
                ),
          }).pipe(Effect.result);
          if (forkResult._tag === "Failure") return failureResponse(forkResult.failure);
          return json({
            ok: true,
            providerThread: encodeProviderThread(forkResult.success),
          });
        }

        return failureResponse(
          new MeshControlPlaneError({
            reason: "unavailable",
            message: `Unsupported provider control operation ${operation}.`,
            environmentId: selfEnvironmentId,
          }),
        );
      });

      void decodeProviderEvent;

      return Layer.mergeAll(
        HttpRouter.add("POST", "/api/mesh/provider/execute", execute()),
        HttpRouter.add("POST", "/api/mesh/provider/reattach", reattach()),
        HttpRouter.add("POST", "/api/mesh/provider/cancel", cancel()),
        HttpRouter.add("POST", "/api/mesh/provider/control", control()),
      );
    }),
  );

export const layer = makeLayer();
