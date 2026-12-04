// @effect-diagnostics globalFetch:off
// @effect-diagnostics globalFetchInEffect:off
// @effect-diagnostics globalJsonInEffect:off
// @effect-diagnostics globalTimers:off
import {
  EnvironmentId,
  MeshControlPlaneError,
  MeshProviderRouteLease,
  ProjectId,
  type MeshProviderRoute,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import * as PeerLinks from "../peer/PeerLinks.ts";

export interface MeshProviderRemoteExecuteInput {
  readonly environmentId: EnvironmentId;
  readonly ownerEnvironmentId: EnvironmentId;
  readonly route: MeshProviderRoute;
  readonly projectId: ProjectId;
  readonly operation: string;
  readonly payload: unknown;
  readonly onLease: (lease: MeshProviderRouteLease) => void;
}

export interface MeshProviderRemoteReattachInput {
  readonly environmentId: EnvironmentId;
  readonly leaseId?: string;
  readonly ownerEnvironmentId?: EnvironmentId;
  readonly threadId?: string;
  readonly afterSeq: number;
  readonly onLease?: (lease: MeshProviderRouteLease) => void;
}

export interface MeshProviderRemoteClientOptions {
  readonly maxReattachAttempts?: number;
  readonly reattachBaseDelayMs?: number;
}

export interface MeshProviderRemoteClientShape {
  readonly execute: (
    input: MeshProviderRemoteExecuteInput,
  ) => Stream.Stream<ProviderAdapter.ProviderAdapterV2Event, MeshControlPlaneError>;
  readonly reattach: (
    input: MeshProviderRemoteReattachInput,
  ) => Stream.Stream<ProviderAdapter.ProviderAdapterV2Event, MeshControlPlaneError>;
  readonly cancel: (input: {
    readonly environmentId: EnvironmentId;
    readonly leaseId: string;
  }) => Effect.Effect<void, MeshControlPlaneError>;
  readonly control: <T = unknown>(input: {
    readonly environmentId: EnvironmentId;
    readonly operation: string;
    readonly payload: Record<string, unknown>;
  }) => Effect.Effect<T, MeshControlPlaneError>;
}

export class MeshProviderRemoteClient extends Context.Service<
  MeshProviderRemoteClient,
  MeshProviderRemoteClientShape
>()("t3/mesh/MeshProviderRemoteClient") {}

const decodeProviderEvent = Schema.decodeUnknownSync(
  Schema.toCodecJson(ProviderAdapter.ProviderAdapterV2Event),
);
const decodeLease = Schema.decodeUnknownSync(MeshProviderRouteLease);
const isMeshControlPlaneError = Schema.is(MeshControlPlaneError);

function controlPlaneError(
  reason: MeshControlPlaneError["reason"],
  message: string,
  environmentId?: EnvironmentId,
): MeshControlPlaneError {
  return new MeshControlPlaneError({
    reason,
    message,
    ...(environmentId === undefined ? {} : { environmentId }),
  });
}

function linkFailure(environmentId: EnvironmentId, cause: unknown): MeshControlPlaneError {
  return controlPlaneError(
    "unavailable",
    cause instanceof Error ? cause.message : "The linked execution node is unavailable.",
    environmentId,
  );
}

function httpFailure(environmentId: EnvironmentId, status: number, detail: string) {
  const reason =
    status === 401 || status === 403
      ? "unauthorized"
      : status === 404 || status === 409 || status === 422 || status === 503
        ? "unavailable"
        : "route_lost";
  return controlPlaneError(
    reason,
    detail || `The execution node answered HTTP ${status}.`,
    environmentId,
  );
}

interface SseFrame {
  readonly id?: number;
  readonly event: string;
  readonly data: string;
}

async function* readSseFrames(
  body: ReadableStream<Uint8Array>,
  signal: AbortSignal,
): AsyncIterable<SseFrame> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  const onAbort = () => {
    void reader.cancel().catch(() => undefined);
  };
  if (signal.aborted) {
    onAbort();
  } else {
    signal.addEventListener("abort", onAbort, { once: true });
  }
  try {
    while (true) {
      const chunk = await reader.read();
      buffer += decoder.decode(chunk.value, { stream: !chunk.done });
      let boundary = /\r?\n\r?\n/.exec(buffer);
      while (boundary !== null) {
        const frameText = buffer.slice(0, boundary.index);
        buffer = buffer.slice(boundary.index + boundary[0].length);
        const frame = parseSseFrame(frameText);
        if (frame !== undefined) yield frame;
        boundary = /\r?\n\r?\n/.exec(buffer);
      }
      if (chunk.done) break;
    }
    if (buffer.trim() !== "") {
      const frame = parseSseFrame(buffer);
      if (frame !== undefined) yield frame;
    }
  } finally {
    signal.removeEventListener("abort", onAbort);
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

function parseSseFrame(frameText: string): SseFrame | undefined {
  let id: number | undefined;
  let event = "message";
  const data: string[] = [];
  for (const line of frameText.split(/\r?\n/)) {
    if (line.startsWith(":")) continue;
    const separator = line.indexOf(":");
    const field = separator < 0 ? line : line.slice(0, separator);
    const value = separator < 0 ? "" : line.slice(separator + 1).replace(/^ /, "");
    if (field === "id") {
      const parsed = Number.parseInt(value, 10);
      if (Number.isFinite(parsed) && parsed > 0) id = parsed;
    }
    if (field === "event") event = value;
    if (field === "data") data.push(value);
  }
  return data.length === 0
    ? undefined
    : { ...(id === undefined ? {} : { id }), event, data: data.join("\n") };
}

function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

async function* consumeSingleSseAttempt(input: {
  readonly environmentId: EnvironmentId;
  readonly endpoint: string;
  readonly token: string;
  readonly body: Record<string, unknown>;
  readonly controller: AbortController;
  readonly onLease: (lease: MeshProviderRouteLease) => void;
  readonly initialLastSeq: number;
  readonly onSeq: (seq: number) => void;
}): AsyncIterable<ProviderAdapter.ProviderAdapterV2Event> {
  let response: Response;
  try {
    response = await fetch(input.endpoint, {
      method: "POST",
      headers: {
        authorization: `Bearer ${input.token}`,
        accept: "text/event-stream",
        "content-type": "application/json",
      },
      body: JSON.stringify(input.body),
      signal: input.controller.signal,
    });
  } catch (cause) {
    throw controlPlaneError(
      "route_lost",
      `Could not connect to provider execution node: ${cause instanceof Error ? cause.message : String(cause)}`,
      input.environmentId,
    );
  }

  if (!response.ok) {
    const detail = await response.text().catch(() => "");
    throw httpFailure(input.environmentId, response.status, detail);
  }
  if (!response.headers.get("content-type")?.toLowerCase().includes("text/event-stream")) {
    throw controlPlaneError(
      "route_lost",
      "The execution node did not return an event stream.",
      input.environmentId,
    );
  }
  if (response.body === null) {
    throw controlPlaneError(
      "route_lost",
      "The execution node returned an empty event stream.",
      input.environmentId,
    );
  }

  let leaseReceived = false;
  let terminalReceived = false;
  let lastSeq = input.initialLastSeq;
  for await (const frame of readSseFrames(response.body, input.controller.signal)) {
    if (frame.event === "error") {
      let errorPayload: { reason?: string; message?: string };
      try {
        errorPayload = JSON.parse(frame.data) as typeof errorPayload;
      } catch {
        throw controlPlaneError(
          "route_lost",
          "The execution node returned a malformed stream error.",
          input.environmentId,
        );
      }
      const reason = errorPayload.reason;
      throw controlPlaneError(
        reason === "unavailable" || reason === "unauthorized" || reason === "stale_view"
          ? reason
          : "route_lost",
        errorPayload.message ?? "The execution node failed the provider turn.",
        input.environmentId,
      );
    }
    if (frame.event === "lease") {
      if (leaseReceived) {
        throw controlPlaneError(
          "route_lost",
          "The execution node sent more than one provider lease.",
          input.environmentId,
        );
      }
      let lease: MeshProviderRouteLease;
      try {
        const parsed = JSON.parse(frame.data) as { lease?: unknown };
        lease = decodeLease(parsed.lease);
      } catch {
        throw controlPlaneError(
          "route_lost",
          "The execution node returned a malformed provider lease.",
          input.environmentId,
        );
      }
      input.onLease(lease);
      leaseReceived = true;
      continue;
    }
    if (frame.event !== "provider" && frame.event !== "message") continue;
    if (!leaseReceived) {
      throw controlPlaneError(
        "route_lost",
        "The execution node streamed provider events before acquiring a lease.",
        input.environmentId,
      );
    }
    if (frame.id !== undefined) {
      if (frame.id <= lastSeq) continue;
      lastSeq = frame.id;
      input.onSeq(lastSeq);
    }
    let event: ProviderAdapter.ProviderAdapterV2Event;
    try {
      event = decodeProviderEvent(JSON.parse(frame.data));
    } catch {
      throw controlPlaneError(
        "route_lost",
        "The execution node returned a malformed provider event.",
        input.environmentId,
      );
    }
    if (event.type === "turn.terminal") terminalReceived = true;
    yield event;
  }
  if (!leaseReceived || !terminalReceived) {
    throw controlPlaneError(
      "route_lost",
      !leaseReceived
        ? "The execution node disconnected before acquiring a provider lease."
        : "The execution node disconnected before the provider turn reached a terminal state.",
      input.environmentId,
    );
  }
}

async function* streamProviderEventsWithReattach(
  resolvePeer: () => Promise<{ readonly url: string; readonly token: string }>,
  initialMode: "execute" | "reattach",
  environmentId: EnvironmentId,
  initialBody: Record<string, unknown>,
  onLease: (lease: MeshProviderRouteLease) => void,
  controller: AbortController,
  options: Required<MeshProviderRemoteClientOptions>,
  initialState: { leaseId?: string; ownerEnvironmentId?: EnvironmentId; threadId?: string; afterSeq: number },
): AsyncIterable<ProviderAdapter.ProviderAdapterV2Event> {
  let activeLeaseId = initialState.leaseId;
  let lastSeq = initialState.afterSeq;
  let terminalReached = false;
  let reattachAttempt = 0;
  let mode = initialMode;

  try {
    while (!terminalReached) {
      const peer = await resolvePeer();
      const endpoint =
        mode === "execute"
          ? `${peer.url}/api/mesh/provider/execute`
          : `${peer.url}/api/mesh/provider/reattach`;
      const body =
        mode === "execute"
          ? initialBody
          : {
              ...(activeLeaseId === undefined ? {} : { leaseId: activeLeaseId }),
              ...(initialState.ownerEnvironmentId === undefined
                ? {}
                : { ownerEnvironmentId: initialState.ownerEnvironmentId }),
              ...(initialState.threadId === undefined ? {} : { threadId: initialState.threadId }),
              afterSeq: lastSeq,
            };
      try {
        for await (const event of consumeSingleSseAttempt({
          environmentId,
          endpoint,
          token: peer.token,
          body,
          controller,
          onLease: (lease) => {
            const firstLease = activeLeaseId === undefined;
            activeLeaseId = lease.leaseId;
            if (firstLease || initialMode === "reattach") {
              onLease(lease);
            }
          },
          initialLastSeq: lastSeq,
          onSeq: (seq) => {
            lastSeq = seq;
            reattachAttempt = 0;
          },
        })) {
          if (event.type === "turn.terminal") terminalReached = true;
          yield event;
        }
        terminalReached = true;
      } catch (cause) {
        if (controller.signal.aborted) throw cause;
        const canReattach =
          (activeLeaseId !== undefined || initialMode === "reattach") &&
          reattachAttempt < options.maxReattachAttempts &&
          !(
            isMeshControlPlaneError(cause) &&
            (cause.reason === "unauthorized" || cause.reason === "unavailable")
          );
        if (!canReattach) throw cause;
        reattachAttempt += 1;
        mode = "reattach";
        const backoffMs = Math.min(
          2_000,
          options.reattachBaseDelayMs * 2 ** (reattachAttempt - 1),
        );
        await sleepWithAbort(backoffMs, controller.signal);
        if (controller.signal.aborted) throw cause;
      }
    }
  } finally {
    controller.abort();
  }
}

const extractThreadId = (payload: unknown): string | undefined => {
  if (typeof payload !== "object" || payload === null) return undefined;
  const session = (payload as { session?: { threadId?: unknown } }).session;
  return typeof session?.threadId === "string" ? session.threadId : undefined;
};

export const makeLayer = (options: MeshProviderRemoteClientOptions = {}) =>
  Layer.effect(
    MeshProviderRemoteClient,
    Effect.gen(function* () {
      const peers = yield* PeerLinks.PeerLinks;
      const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());
      const resolvedOptions: Required<MeshProviderRemoteClientOptions> = {
        maxReattachAttempts: options.maxReattachAttempts ?? 8,
        reattachBaseDelayMs: options.reattachBaseDelayMs ?? 120,
      };

      const resolvePeerAsync = (environmentId: EnvironmentId) =>
        runPromise(
          peers.resolve(environmentId).pipe(Effect.mapError((cause) => linkFailure(environmentId, cause))),
        );

      const execute: MeshProviderRemoteClientShape["execute"] = (input) =>
        Stream.unwrap(
          Effect.sync(() => {
            const controller = new AbortController();
            const threadId = extractThreadId(input.payload);
            return Stream.fromAsyncIterable(
              streamProviderEventsWithReattach(
                () => resolvePeerAsync(input.environmentId),
                "execute",
                input.environmentId,
                {
                  ownerEnvironmentId: input.ownerEnvironmentId,
                  route: input.route,
                  projectId: input.projectId,
                  operation: input.operation,
                  payload: input.payload,
                },
                input.onLease,
                controller,
                resolvedOptions,
                {
                  ownerEnvironmentId: input.ownerEnvironmentId,
                  ...(threadId === undefined ? {} : { threadId }),
                  afterSeq: 0,
                },
              ),
              (cause) =>
                isMeshControlPlaneError(cause)
                  ? cause
                  : controlPlaneError(
                      "route_lost",
                      `Provider event stream failed: ${cause instanceof Error ? cause.message : String(cause)}`,
                      input.environmentId,
                    ),
            ).pipe(Stream.ensuring(Effect.sync(() => controller.abort())));
          }),
        );

      const reattach: MeshProviderRemoteClientShape["reattach"] = (input) =>
        Stream.unwrap(
          Effect.sync(() => {
            const controller = new AbortController();
            return Stream.fromAsyncIterable(
              streamProviderEventsWithReattach(
                () => resolvePeerAsync(input.environmentId),
                "reattach",
                input.environmentId,
                {},
                input.onLease ?? (() => undefined),
                controller,
                resolvedOptions,
                {
                  ...(input.leaseId === undefined ? {} : { leaseId: input.leaseId }),
                  ...(input.ownerEnvironmentId === undefined
                    ? {}
                    : { ownerEnvironmentId: input.ownerEnvironmentId }),
                  ...(input.threadId === undefined ? {} : { threadId: input.threadId }),
                  afterSeq: input.afterSeq,
                },
              ),
              (cause) =>
                isMeshControlPlaneError(cause)
                  ? cause
                  : controlPlaneError(
                      "route_lost",
                      `Provider reattach stream failed: ${cause instanceof Error ? cause.message : String(cause)}`,
                      input.environmentId,
                    ),
            ).pipe(Stream.ensuring(Effect.sync(() => controller.abort())));
          }),
        );

      const cancel: MeshProviderRemoteClientShape["cancel"] = Effect.fn(
        "MeshProviderRemoteClient.cancel",
      )(function* ({ environmentId, leaseId }) {
        const resolved = yield* peers
          .resolve(environmentId)
          .pipe(Effect.mapError((cause) => linkFailure(environmentId, cause)));
        yield* Effect.tryPromise({
          try: async () => {
            const response = await fetch(`${resolved.url}/api/mesh/provider/cancel`, {
              method: "POST",
              headers: {
                authorization: `Bearer ${resolved.token}`,
                accept: "application/json",
                "content-type": "application/json",
              },
              body: JSON.stringify({ leaseId }),
            });
            if (response.ok) return;
            const detail = await response.text().catch(() => "");
            throw httpFailure(environmentId, response.status, detail);
          },
          catch: (cause) =>
            isMeshControlPlaneError(cause)
              ? cause
              : controlPlaneError(
                  "route_lost",
                  `Could not cancel provider execution: ${cause instanceof Error ? cause.message : String(cause)}`,
                  environmentId,
                ),
        });
      });

      const control: MeshProviderRemoteClientShape["control"] = Effect.fn(
        "MeshProviderRemoteClient.control",
      )(function* ({ environmentId, operation, payload }) {
        const resolved = yield* peers
          .resolve(environmentId)
          .pipe(Effect.mapError((cause) => linkFailure(environmentId, cause)));
        return yield* Effect.tryPromise({
          try: async () => {
            const response = await fetch(`${resolved.url}/api/mesh/provider/control`, {
              method: "POST",
              headers: {
                authorization: `Bearer ${resolved.token}`,
                accept: "application/json",
                "content-type": "application/json",
              },
              body: JSON.stringify({ operation, payload }),
            });
            if (!response.ok) {
              const detail = await response.text().catch(() => "");
              throw httpFailure(environmentId, response.status, detail);
            }
            return (await response.json()) as never;
          },
          catch: (cause) =>
            isMeshControlPlaneError(cause)
              ? cause
              : controlPlaneError(
                  "route_lost",
                  `Provider control operation ${operation} failed: ${cause instanceof Error ? cause.message : String(cause)}`,
                  environmentId,
                ),
        });
      });

      return MeshProviderRemoteClient.of({ execute, reattach, cancel, control });
    }),
  );

export const layer = makeLayer();
