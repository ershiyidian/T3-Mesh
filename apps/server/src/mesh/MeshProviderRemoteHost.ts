import {
  EnvironmentId,
  MeshControlPlaneError,
  MeshProviderRoute,
  MeshProviderRouteLease,
  type OrchestrationV2ProviderThread,
  ProjectId,
  ProviderSessionId,
  type ProviderThreadId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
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

interface ActiveExecution {
  lease: MeshProviderRouteLease;
  readonly payload: ExecutePayload;
  cancelled: boolean;
  runtime?: ProviderAdapter.ProviderAdapterV2SessionRuntime;
  workerProviderThread?: OrchestrationV2ProviderThread;
  closeSubscription?: Effect.Effect<void>;
  providerTurnId?: string;
  terminal: boolean;
}

const ExecuteRequest = Schema.Struct({
  ownerEnvironmentId: EnvironmentId,
  route: MeshProviderRoute,
  projectId: ProjectId,
  operation: Schema.String,
  payload: Schema.Unknown,
});

const CancelRequest = Schema.Struct({ leaseId: Schema.String });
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

const encodeFrame = (event: string, data: unknown) =>
  new TextEncoder().encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
const encodeProviderEvent = Schema.encodeUnknownSync(
  Schema.toCodecJson(ProviderAdapter.ProviderAdapterV2Event),
);

function remapRemoteProviderEvent(
  event: ProviderAdapter.ProviderAdapterV2Event,
  mapping: {
    readonly workerThreadId: ProviderThreadId;
    readonly ownerThreadId: ProviderThreadId;
    readonly workerSessionId: ProviderSessionId;
    readonly ownerSessionId: ProviderSessionId;
  },
): ProviderAdapter.ProviderAdapterV2Event {
  const { workerThreadId, ownerThreadId, workerSessionId, ownerSessionId } = mapping;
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
      return event.providerTurn.providerThreadId === workerThreadId
        ? {
            ...event,
            providerTurn: { ...event.providerTurn, providerThreadId: ownerThreadId },
          }
        : event;
    case "turn.terminal":
      return event.providerThreadId === workerThreadId
        ? { ...event, providerThreadId: ownerThreadId }
        : event;
    case "turn_item.updated":
      return event.turnItem.providerThreadId === workerThreadId
        ? {
            ...event,
            turnItem: { ...event.turnItem, providerThreadId: ownerThreadId },
          }
        : event;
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

export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;
    const selfEnvironmentId = yield* identity.getEnvironmentId;
    const environmentAuth = yield* EnvironmentAuth.EnvironmentAuth;
    const projects = yield* ProjectService.ProjectService;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
    const active = new Map<string, ActiveExecution>();
    const worker = new MeshProviderWorker(selfEnvironmentId, {
      execute: async () => undefined,
      cancel: async (leaseId) => {
        const execution = active.get(leaseId);
        if (execution === undefined) return;
        execution.cancelled = true;
      },
    });

    const execute = Effect.fn("MeshProviderRemoteHost.execute")(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const client = yield* environmentAuth.authenticateMcpClient(request).pipe(Effect.result);
      if (client._tag === "Failure") return HttpServerResponse.empty({ status: 401 });
      if (!client.success.peerLink || client.success.access === "read-only")
        return HttpServerResponse.empty({ status: 403 });
      const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
      const decoded = yield* Schema.decodeUnknownEffect(ExecuteRequest)(body).pipe(
        Effect.mapError(() => new MeshControlPlaneError({
          reason: "unavailable",
          message: "Invalid provider execution request.",
          environmentId: selfEnvironmentId,
        })),
        Effect.result,
      );
      if (decoded._tag === "Failure") return failureResponse(decoded.failure);
      const input = decoded.success;
      if (input.operation !== "provider.turn.start")
        return failureResponse(new MeshControlPlaneError({
          reason: "unavailable",
          message: `Unsupported provider operation ${input.operation}.`,
          environmentId: selfEnvironmentId,
        }));
      const payload = parsePayload(input.payload);
      if (payload === undefined)
        return failureResponse(new MeshControlPlaneError({
          reason: "unavailable",
          message: "The provider execution payload is incomplete.",
          environmentId: selfEnvironmentId,
        }));
      const project = yield* projects.getById(input.projectId).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () =>
              Effect.fail(new MeshControlPlaneError({
                reason: "unavailable",
                message: "The provider worker cannot reach the requested project workspace.",
                environmentId: selfEnvironmentId,
              })),
            onSome: Effect.succeed,
          }),
        ),
        Effect.result,
      );
      if (project._tag === "Failure") return failureResponse(project.failure);
      const workspaceRoot = yield* fileSystem.realPath(path.resolve(project.success.workspaceRoot)).pipe(
        Effect.result,
      );
      if (workspaceRoot._tag === "Failure")
        return failureResponse(new MeshControlPlaneError({
          reason: "unavailable",
          message: "The provider worker cannot reach the requested project workspace.",
          environmentId: selfEnvironmentId,
        }));
      if (
        input.route.executionNodeId !== `server:${selfEnvironmentId}` ||
        !input.route.reachableProjects.some(
          (ref) => ref.environmentId === selfEnvironmentId && ref.projectId === input.projectId,
        )
      )
        return failureResponse(new MeshControlPlaneError({
          reason: "unavailable",
          message: "The selected provider route cannot reach the requested project workspace.",
          environmentId: selfEnvironmentId,
        }));
      const lease = worker.acquire({
        ownerEnvironmentId: input.ownerEnvironmentId,
        route: input.route,
        projectId: input.projectId,
        nowMs: yield* Clock.currentTimeMillis,
      });
      const workerSessionId = ProviderSessionId.make(`mesh-lease:${lease.leaseId}`);
      const execution: ActiveExecution = { lease, payload, cancelled: false, terminal: false };
      active.set(lease.leaseId, execution);

      const cleanup = Effect.gen(function* () {
        yield* execution.closeSubscription ?? Effect.void;
        if (
          execution.runtime !== undefined &&
          !execution.terminal &&
          !execution.cancelled &&
          execution.providerTurnId !== undefined
        ) {
          yield* execution.runtime.interruptTurn({
            providerThread: execution.workerProviderThread ?? payload.turn.providerThread,
            providerTurnId: execution.providerTurnId as ProviderAdapter.ProviderAdapterV2InterruptInput["providerTurnId"],
            requestRuntimeRestart: true,
          }).pipe(Effect.ignoreCause);
        }
        yield* sessions.release({
          providerSessionId: workerSessionId,
          reason: "manual_shutdown",
        }).pipe(Effect.ignoreCause);
        worker.release(execution.lease);
        active.delete(lease.leaseId);
      });
      const providerStream = Stream.unwrap(
        Effect.gen(function* () {
          if (execution.cancelled) return Stream.empty;
          const workerSession: SessionOpenInput = {
            ...payload.session,
            providerSessionId: workerSessionId,
            runtimePolicy: {
              ...payload.session.runtimePolicy,
              cwd: workspaceRoot.success,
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
          const ownerProviderThreadId = payload.turn.providerThread.id;
          const subscription = runtime.subscribeEvents === undefined
            ? { events: runtime.events, close: Effect.void }
            : yield* runtime.subscribeEvents;
          execution.closeSubscription = subscription.close;
          yield* runtime.startTurn({
            ...payload.turn,
            providerThread: workerProviderThread,
          });
          const events = subscription.events.pipe(
            Stream.tap((event) =>
              Effect.gen(function* () {
                // Renew the lease as activity flows so long-running turns stay healthy.
                const nowMs = yield* Clock.currentTimeMillis;
                const renewed = yield* Effect.try({
                  try: () => worker.resume(execution.lease, nowMs),
                  catch: () => undefined,
                }).pipe(Effect.option);
                if (Option.isSome(renewed)) {
                  execution.lease = renewed.value;
                }
                if (event.type === "provider_turn.updated" && event.providerTurn.status === "running") {
                  execution.providerTurnId = event.providerTurn.id;
                  if (execution.cancelled) {
                    yield* runtime.interruptTurn({
                      providerThread: workerProviderThread,
                      providerTurnId: event.providerTurn.id,
                      requestRuntimeRestart: true,
                    });
                  }
                }
                if (event.type === "turn.terminal") execution.terminal = true;
              }),
            ),
            Stream.map((event) =>
              encodeFrame(
                "provider",
                encodeProviderEvent(
                  remapRemoteProviderEvent(event, {
                    workerThreadId: workerProviderThread.id,
                    ownerThreadId: ownerProviderThreadId,
                    workerSessionId,
                    ownerSessionId: payload.session.providerSessionId,
                  }),
                ),
              ),
            ),
            Stream.catchCause((cause) =>
              Stream.succeed(
                encodeFrame("error", {
                  reason: "route_lost",
                  message: `Provider execution failed: ${String(cause)}`,
                }),
              ),
            ),
          );
          return events;
        }).pipe(
          Effect.catchCause((cause) =>
            Effect.succeed(
              Stream.succeed(
                encodeFrame("error", {
                  reason: "route_lost",
                  message: `Provider execution failed: ${String(cause)}`,
                }),
              ),
            ),
          ),
        ),
      ).pipe(Stream.ensuring(cleanup));
      const bodyStream = Stream.concat(
        Stream.succeed(encodeFrame("lease", { lease })),
        providerStream,
      ).pipe(
        Stream.ensuring(
          Effect.gen(function* () {
            if (active.get(lease.leaseId) !== execution) return;
            execution.cancelled = true;
            const nowMs = yield* Clock.currentTimeMillis;
            yield* Effect.tryPromise({
              try: () => worker.cancel(execution.lease, nowMs),
              catch: () => undefined,
            }).pipe(Effect.ignore);
            worker.release(lease);
            active.delete(lease.leaseId);
          }),
        ),
      );
      return HttpServerResponse.stream(bodyStream, {
        contentType: "text/event-stream",
        headers: { "cache-control": "no-cache", connection: "keep-alive" },
      });
    });

    const cancel = Effect.fn("MeshProviderRemoteHost.cancel")(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const client = yield* environmentAuth.authenticateMcpClient(request).pipe(Effect.result);
      if (client._tag === "Failure") return HttpServerResponse.empty({ status: 401 });
      if (!client.success.peerLink || client.success.access === "read-only")
        return HttpServerResponse.empty({ status: 403 });
      const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
      const input = yield* Schema.decodeUnknownEffect(CancelRequest)(body).pipe(
        Effect.mapError(() => new MeshControlPlaneError({
          reason: "unavailable",
          message: "leaseId is required.",
          environmentId: selfEnvironmentId,
        })),
        Effect.result,
      );
      if (input._tag === "Failure") return failureResponse(input.failure);
      const execution = active.get(input.success.leaseId);
      if (execution === undefined)
        return failureResponse(new MeshControlPlaneError({
          reason: "route_lost",
          message: "The provider execution lease is no longer active.",
          environmentId: selfEnvironmentId,
        }));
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
        yield* execution.runtime.interruptTurn({
          providerThread: execution.workerProviderThread ?? execution.payload.turn.providerThread,
          providerTurnId: execution.providerTurnId as ProviderAdapter.ProviderAdapterV2InterruptInput["providerTurnId"],
          requestRuntimeRestart: true,
        }).pipe(Effect.ignoreCause);
      }
      return json({ ok: true, leaseId: input.success.leaseId });
    });

    return Layer.mergeAll(
      HttpRouter.add(
        "POST",
        "/api/mesh/provider/execute",
        execute(),
      ),
      HttpRouter.add("POST", "/api/mesh/provider/cancel", cancel()),
    );
  }),
);
