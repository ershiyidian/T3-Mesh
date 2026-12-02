// @effect-diagnostics globalFetch:off
// @effect-diagnostics globalFetchInEffect:off
// @effect-diagnostics globalJsonInEffect:off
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

export interface MeshProviderRemoteClientShape {
  readonly execute: (
    input: MeshProviderRemoteExecuteInput,
  ) => Stream.Stream<ProviderAdapter.ProviderAdapterV2Event, MeshControlPlaneError>;
  readonly cancel: (input: {
    readonly environmentId: EnvironmentId;
    readonly leaseId: string;
  }) => Effect.Effect<void, MeshControlPlaneError>;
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
  let event = "message";
  const data: string[] = [];
  for (const line of frameText.split(/\r?\n/)) {
    if (line.startsWith(":")) continue;
    const separator = line.indexOf(":");
    const field = separator < 0 ? line : line.slice(0, separator);
    const value = separator < 0 ? "" : line.slice(separator + 1).replace(/^ /, "");
    if (field === "event") event = value;
    if (field === "data") data.push(value);
  }
  return data.length === 0 ? undefined : { event, data: data.join("\n") };
}

async function* streamProviderEvents(
  input: MeshProviderRemoteExecuteInput,
  url: string,
  token: string,
  controller: AbortController,
): AsyncIterable<ProviderAdapter.ProviderAdapterV2Event> {
  let response: Response;
  try {
    response = await fetch(`${url}/api/mesh/provider/execute`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${token}`,
        accept: "text/event-stream",
        "content-type": "application/json",
      },
      body: JSON.stringify({
        ownerEnvironmentId: input.ownerEnvironmentId,
        route: input.route,
        projectId: input.projectId,
        operation: input.operation,
        payload: input.payload,
      }),
      signal: controller.signal,
    });
  } catch (cause) {
    throw controlPlaneError(
      "route_lost",
      `Could not connect to provider execution node: ${cause instanceof Error ? cause.message : String(cause)}`,
      input.environmentId,
    );
  }

  try {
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
    for await (const frame of readSseFrames(response.body, controller.signal)) {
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
  } finally {
    controller.abort();
  }
}

const make = Effect.gen(function* () {
  const peers = yield* PeerLinks.PeerLinks;

  const execute: MeshProviderRemoteClientShape["execute"] = (input) =>
    Stream.unwrap(
      peers.resolve(input.environmentId).pipe(
        Effect.mapError((cause) => linkFailure(input.environmentId, cause)),
        Effect.map((resolved) => {
          const controller = new AbortController();
          return Stream.fromAsyncIterable(
            streamProviderEvents(input, resolved.url, resolved.token, controller),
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
      ),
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

  return MeshProviderRemoteClient.of({ execute, cancel });
});

export const layer = Layer.effect(MeshProviderRemoteClient, make);
