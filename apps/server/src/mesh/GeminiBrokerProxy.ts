// @effect-diagnostics nodeBuiltinImport:off globalProcess:off
import * as NodeSocket from "@effect/platform-node/NodeSocket";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { HttpServerRequest, HttpServerResponse } from "effect/http";
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as Socket from "effect/socket/Socket";

const DEFAULT_GEMINI_BROKER_PORT = 46723;

export function resolveGeminiBrokerUpstreamUrl(
  env: Readonly<Record<string, string | undefined>> = process.env,
): string {
  const explicitUrl = env.T3_GEMINI_BROKER_LOCAL_URL?.trim();
  if (explicitUrl && /^wss?:\/\//i.test(explicitUrl)) {
    return explicitUrl;
  }
  const rawPort = env.T3_GEMINI_BROKER_PORT?.trim();
  const parsedPort = rawPort && /^\d+$/.test(rawPort) ? Number.parseInt(rawPort, 10) : NaN;
  const port =
    Number.isInteger(parsedPort) && parsedPort > 0 && parsedPort <= 65535
      ? parsedPort
      : DEFAULT_GEMINI_BROKER_PORT;
  return `ws://127.0.0.1:${port}`;
}

export const isWebSocketUpgrade = (request: HttpServerRequest.HttpServerRequest): boolean =>
  request.headers.upgrade?.toLowerCase() === "websocket";

// Effect drops its listeners before closing a socket that is still connecting, and `ws` then
// emits an `error` nobody handles, which would crash the process if unguarded.
const upstreamWebSocketConstructor = Layer.effect(
  Socket.WebSocketConstructor,
  Effect.gen(function* () {
    const make = yield* Socket.WebSocketConstructor;
    return (url, options) => {
      const socket = make(url, options);
      socket.addEventListener("error", () => undefined);
      return socket;
    };
  }),
).pipe(Layer.provide(NodeSocket.layerWebSocketConstructor));

const pumpFrames = Effect.fnUntraced(function* (source: Socket.Socket, sink: Socket.Writer) {
  const { pull } = yield* source.reader;
  while (true) {
    yield* sink.writeAll(yield* pull);
  }
});

/**
 * Proxies WebSocket upgrades on `/api/mesh/gemini-broker` to the node-local Gemini Web broker
 * (`ws://127.0.0.1:46723`). Authentication is enforced end-to-end by the broker's timing-safe
 * token handshake (closes with 1008 within 5s if unauthenticated).
 */
export const handleRequest = Effect.fn("GeminiBrokerProxy.handleRequest")(function* (
  upstreamUrlOverride?: string,
) {
    const request = yield* HttpServerRequest.HttpServerRequest;
    if (!isWebSocketUpgrade(request)) {
      return HttpServerResponse.text("WebSocket upgrade required", {
        status: 426,
        headers: { upgrade: "websocket" },
      });
    }

    const upstreamUrl = upstreamUrlOverride ?? resolveGeminiBrokerUpstreamUrl();
    const transport = NodeHttpServerRequest.toIncomingMessage(request).socket;
    const client = yield* request.upgrade;
    const upstream = yield* Socket.makeWebSocket(upstreamUrl, {
      openTimeout: "5 seconds",
    }).pipe(Effect.provide(upstreamWebSocketConstructor));
    yield* Effect.scoped(
      Effect.gen(function* () {
        const writeToClient = yield* client.writer;
        const writeToUpstream = yield* upstream.writer;
        return yield* Effect.raceFirst(
          pumpFrames(upstream, writeToClient),
          pumpFrames(client, writeToUpstream),
        );
      }),
    ).pipe(
      Effect.onInterrupt(() => Effect.sync(() => transport.destroy())),
      Effect.ignoreCause,
    );

    return HttpServerResponse.empty();
});
