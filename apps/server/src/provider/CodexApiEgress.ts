// @effect-diagnostics nodeBuiltinImport:off
import * as NodeHttp from "node:http";
import * as NodeModule from "node:module";
import type * as NodeNet from "node:net";
import * as NodeStream from "node:stream";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as Undici from "undici";
import { normalizeCodexApiBaseUrl } from "./MeshCodexApi.ts";

const requireUndici = NodeModule.createRequire(import.meta.url);

const DEFAULT_CONNECT_TIMEOUT_MS = 5_000;
const HOP_HEADER = "x-t3-egress-hop";

const HOP_BY_HOP_HEADERS = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "proxy-connection",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "host",
]);

const PRE_CONNECT_ERROR_CODES = new Set([
  "ECONNREFUSED",
  "EHOSTUNREACH",
  "ENETUNREACH",
  "ENOTFOUND",
  "EAI_AGAIN",
  "UND_ERR_CONNECT_TIMEOUT",
]);

const ALLOWED_HTTP_METHODS = new Set<Undici.Dispatcher.HttpMethod>([
  "GET",
  "HEAD",
  "POST",
  "PUT",
  "DELETE",
  "OPTIONS",
  "PATCH",
]);

export type CodexApiEgressRole = "host" | "forwarder";

export type CodexApiEgressRoute =
  | {
      readonly id: string;
      readonly kind: "direct";
    }
  | {
      readonly id: string;
      readonly kind: "proxy";
      readonly proxyUrl: string;
      readonly proxyToken?: string;
    }
  | {
      readonly id: string;
      readonly kind: "relay";
      readonly relayBaseUrl: string;
      readonly headers?: Readonly<Record<string, string>>;
    };

export interface CodexApiEgressOptions {
  readonly targetBaseUrl: string;
  readonly routes: ReadonlyArray<CodexApiEgressRoute>;
  readonly preferredRouteId?: string;
  readonly role?: CodexApiEgressRole;
  readonly connectTimeoutMs?: number;
}

export interface CodexApiEgressRouteState {
  readonly id: string;
  readonly kind: CodexApiEgressRoute["kind"];
  readonly active: boolean;
  readonly healthy: boolean;
  readonly consecutivePreConnectFailures: number;
}

export interface CodexApiEgressHandle {
  readonly mode: "direct" | "connector";
  readonly baseUrl: string;
  readonly targetBaseUrl: string;
  readonly role: CodexApiEgressRole;
  readonly getActiveRouteId: () => string;
  readonly listRoutes: () => ReadonlyArray<CodexApiEgressRouteState>;
  readonly selectRoute: (routeId: string) => Effect.Effect<void, CodexApiEgressConfigError>;
  readonly updateRoutes: (
    routes: ReadonlyArray<CodexApiEgressRoute>,
    preferredRouteId?: string,
  ) => Effect.Effect<void, CodexApiEgressConfigError>;
  readonly handleIncomingRequest: (
    request: NodeHttp.IncomingMessage,
    response: NodeHttp.ServerResponse,
  ) => Promise<void>;
}

export class CodexApiEgressConfigError extends Schema.TaggedError<CodexApiEgressConfigError>()(
  "CodexApiEgressConfigError",
  {
    reason: Schema.Literals([
      "invalid-target-url",
      "empty-routes",
      "duplicate-route-id",
      "invalid-proxy-url",
      "invalid-relay-url",
      "forwarder-non-direct-route",
      "direct-requires-restart",
      "unknown-route-id",
    ]),
    routeId: Schema.optionalKey(Schema.String),
  },
) {
  override get message(): string {
    switch (this.reason) {
      case "invalid-target-url":
        return "Codex API egress targetBaseUrl must be a valid http or https base URL without credentials, query, or fragment.";
      case "empty-routes":
        return "Codex API egress requires at least one configured route.";
      case "duplicate-route-id":
        return `Duplicate Codex API egress route id: ${this.routeId ?? "unknown"}.`;
      case "invalid-proxy-url":
        return `Invalid proxyUrl for Codex API egress route: ${this.routeId ?? "unknown"}.`;
      case "invalid-relay-url":
        return `Invalid relayBaseUrl for Codex API egress route: ${this.routeId ?? "unknown"}.`;
      case "forwarder-non-direct-route":
        return `Forwarder Codex API egress only permits direct routes: ${this.routeId ?? "unknown"}.`;
      case "direct-requires-restart":
        return "Changing a direct connection to a connector requires restarting the runtime.";
      case "unknown-route-id":
        return `Unknown Codex API egress route id: ${this.routeId ?? "unknown"}.`;
    }
  }
}

export class CodexApiEgressStartError extends Schema.TaggedError<CodexApiEgressStartError>()(
  "CodexApiEgressStartError",
  {
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return "Failed to start local Codex API egress connector.";
  }
}

interface CompiledRoute {
  readonly id: string;
  readonly kind: CodexApiEgressRoute["kind"];
  readonly upstreamBaseUrl: string;
  readonly extraHeaders: Readonly<Record<string, string>>;
  readonly dispatcher: Undici.Dispatcher;
  healthy: boolean;
  consecutivePreConnectFailures: number;
}

interface AttemptBodyState {
  readonly stream: NodeStream.Readable;
  readonly bytesRead: () => number;
  readonly detach: () => void;
}

function normalizeProxyUrl(raw: string): string | undefined {
  const parsed = URL.parse(raw.trim());
  if (!parsed || (parsed.protocol !== "http:" && parsed.protocol !== "https:")) {
    return undefined;
  }
  if (parsed.search || parsed.hash) {
    return undefined;
  }
  return parsed.href.replace(/\/+$/, "");
}

function createDispatcher(route: CodexApiEgressRoute, connectTimeoutMs: number): Undici.Dispatcher {
  const undici = requireUndici("undici") as typeof Undici;
  if (route.kind === "proxy") {
    return new undici.ProxyAgent({
      uri: route.proxyUrl,
      ...(route.proxyToken ? { token: route.proxyToken } : {}),
      allowH2: false,
      connectTimeout: connectTimeoutMs,
      headersTimeout: 0,
      bodyTimeout: 0,
      clientFactory: (origin) =>
        new undici.Pool(origin, {
          allowH2: false,
          connectTimeout: connectTimeoutMs,
          headersTimeout: 0,
          bodyTimeout: 0,
        }),
    });
  }
  return new undici.Agent({
    allowH2: false,
    connectTimeout: connectTimeoutMs,
    headersTimeout: 0,
    bodyTimeout: 0,
  });
}

function closeDispatchers(routes: ReadonlyArray<CompiledRoute>): Promise<void> {
  return Promise.allSettled(routes.map((route) => route.dispatcher.close())).then(() => undefined);
}

const compileRoutes = Effect.fn("CodexApiEgress.compileRoutes")(function* (
  targetBaseUrl: string,
  routes: ReadonlyArray<CodexApiEgressRoute>,
  role: CodexApiEgressRole,
  connectTimeoutMs: number,
  preferredRouteId?: string,
) {
  if (routes.length === 0) {
    return yield* new CodexApiEgressConfigError({ reason: "empty-routes" });
  }
  const seen = new Set<string>();
  const compiled: Array<CompiledRoute> = [];

  for (const route of routes) {
    const id = route.id.trim();
    if (!id || seen.has(id)) {
      yield* Effect.promise(() => closeDispatchers(compiled));
      return yield* new CodexApiEgressConfigError({
        reason: "duplicate-route-id",
        routeId: route.id,
      });
    }
    seen.add(id);

    if (role === "forwarder" && route.kind !== "direct") {
      yield* Effect.promise(() => closeDispatchers(compiled));
      return yield* new CodexApiEgressConfigError({
        reason: "forwarder-non-direct-route",
        routeId: id,
      });
    }

    if (route.kind === "proxy") {
      const proxyUrl = normalizeProxyUrl(route.proxyUrl);
      if (!proxyUrl) {
        yield* Effect.promise(() => closeDispatchers(compiled));
        return yield* new CodexApiEgressConfigError({
          reason: "invalid-proxy-url",
          routeId: id,
        });
      }
      compiled.push({
        id,
        kind: "proxy",
        upstreamBaseUrl: targetBaseUrl,
        extraHeaders: {},
        dispatcher: createDispatcher({ ...route, id, proxyUrl }, connectTimeoutMs),
        healthy: true,
        consecutivePreConnectFailures: 0,
      });
      continue;
    }

    if (route.kind === "relay") {
      const relayBaseUrl = normalizeCodexApiBaseUrl(route.relayBaseUrl);
      if (!relayBaseUrl) {
        yield* Effect.promise(() => closeDispatchers(compiled));
        return yield* new CodexApiEgressConfigError({
          reason: "invalid-relay-url",
          routeId: id,
        });
      }
      const extraHeaders: Record<string, string> = {};
      if (route.headers) {
        for (const [key, value] of Object.entries(route.headers)) {
          const lower = key.toLowerCase();
          if (!HOP_BY_HOP_HEADERS.has(lower) && lower !== HOP_HEADER) {
            extraHeaders[lower] = value;
          }
        }
      }
      extraHeaders[HOP_HEADER] = "1";
      compiled.push({
        id,
        kind: "relay",
        upstreamBaseUrl: relayBaseUrl,
        extraHeaders,
        dispatcher: createDispatcher({ ...route, id, relayBaseUrl }, connectTimeoutMs),
        healthy: true,
        consecutivePreConnectFailures: 0,
      });
      continue;
    }

    compiled.push({
      id,
      kind: "direct",
      upstreamBaseUrl: targetBaseUrl,
      extraHeaders: {},
      dispatcher: createDispatcher({ ...route, id }, connectTimeoutMs),
      healthy: true,
      consecutivePreConnectFailures: 0,
    });
  }

  const activeRouteId = preferredRouteId ?? compiled[0]!.id;
  if (!seen.has(activeRouteId)) {
    yield* Effect.promise(() => closeDispatchers(compiled));
    return yield* new CodexApiEgressConfigError({
      reason: "unknown-route-id",
      routeId: activeRouteId,
    });
  }

  return { compiled, activeRouteId };
});

function getErrorCode(error: unknown): string | undefined {
  if (typeof error !== "object" || error === null) return undefined;
  if ("code" in error && typeof error.code === "string") return error.code;
  return undefined;
}

function isPreConnectError(error: unknown): boolean {
  if (error instanceof AggregateError && error.errors.length > 0) {
    return error.errors.every((entry) => isPreConnectError(entry));
  }
  const code = getErrorCode(error);
  if (code !== undefined && PRE_CONNECT_ERROR_CODES.has(code)) {
    return true;
  }
  if (
    typeof error === "object" &&
    error !== null &&
    "cause" in error &&
    error.cause !== undefined
  ) {
    return isPreConnectError(error.cause);
  }
  return false;
}

function parseConnectionTokens(headers: NodeHttp.IncomingHttpHeaders): Set<string> {
  const tokens = new Set<string>();
  const raw = headers.connection;
  const values = Array.isArray(raw) ? raw : raw ? [raw] : [];
  for (const value of values) {
    for (const part of value.split(",")) {
      const normalized = part.trim().toLowerCase();
      if (normalized) tokens.add(normalized);
    }
  }
  return tokens;
}

function filterRequestHeaders(
  incoming: NodeHttp.IncomingHttpHeaders,
  extraHeaders: Readonly<Record<string, string>>,
): Record<string, string | Array<string>> {
  const connectionTokens = parseConnectionTokens(incoming);
  const filtered: Record<string, string | Array<string>> = {};
  for (const [key, value] of Object.entries(incoming)) {
    if (value === undefined) continue;
    const lower = key.toLowerCase();
    if (HOP_BY_HOP_HEADERS.has(lower) || connectionTokens.has(lower) || lower === HOP_HEADER) {
      continue;
    }
    filtered[lower] = value;
  }
  for (const [key, value] of Object.entries(extraHeaders)) {
    filtered[key] = value;
  }
  return filtered;
}

function filterResponseHeaders(
  upstream: NodeHttp.IncomingHttpHeaders,
): Record<string, string | Array<string>> {
  const connectionTokens = parseConnectionTokens(upstream);
  const filtered: Record<string, string | Array<string>> = {};
  for (const [key, value] of Object.entries(upstream)) {
    if (value === undefined) continue;
    const lower = key.toLowerCase();
    if (HOP_BY_HOP_HEADERS.has(lower) || connectionTokens.has(lower)) continue;
    filtered[lower] = value;
  }
  return filtered;
}

function parseIncomingHopCount(headers: NodeHttp.IncomingHttpHeaders): number {
  const raw = headers[HOP_HEADER];
  if (raw === undefined) return 0;
  const text = Array.isArray(raw) ? raw[0] : raw;
  const parsed = Number.parseInt(text ?? "", 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 1;
}

function resolveFixedRelativeSuffix(
  rawUrl: string | undefined,
  basePath: string,
):
  | { readonly ok: true; readonly suffix: string }
  | { readonly ok: false; readonly status: number } {
  if (!rawUrl || !rawUrl.startsWith("/") || rawUrl.startsWith("//")) {
    return { ok: false, status: 400 };
  }
  const queryIndex = rawUrl.indexOf("?");
  const rawPath = queryIndex === -1 ? rawUrl : rawUrl.slice(0, queryIndex);
  const rawSearch = queryIndex === -1 ? "" : rawUrl.slice(queryIndex);

  if (rawPath.includes("\\")) {
    return { ok: false, status: 400 };
  }

  let decodedPath: string;
  try {
    decodedPath = decodeURIComponent(rawPath);
  } catch {
    return { ok: false, status: 400 };
  }

  if (decodedPath.includes("\\")) {
    return { ok: false, status: 400 };
  }

  const segments = decodedPath.split("/");
  for (const segment of segments) {
    if (segment === "." || segment === "..") {
      return { ok: false, status: 400 };
    }
  }

  if (basePath.length > 0) {
    if (rawPath !== basePath && !rawPath.startsWith(`${basePath}/`)) {
      return { ok: false, status: 404 };
    }
    return { ok: true, suffix: `${rawPath.slice(basePath.length)}${rawSearch}` };
  }

  return { ok: true, suffix: `${rawPath}${rawSearch}` };
}

function hasRequestBody(request: NodeHttp.IncomingMessage, method: string): boolean {
  if (method === "GET" || method === "HEAD") return false;
  if (request.headers["transfer-encoding"] !== undefined) return true;
  const contentLength = request.headers["content-length"];
  if (contentLength === undefined) return false;
  return Number.parseInt(contentLength, 10) > 0;
}

function createAttemptBody(source: NodeHttp.IncomingMessage): AttemptBodyState {
  let readBytes = 0;
  let waiting = false;
  let detached = false;

  const onReadable = () => {
    if (detached || !waiting) return;
    waiting = false;
    pump();
  };

  const onEnd = () => {
    if (detached) return;
    detach();
    stream.push(null);
  };

  const onError = (error: Error) => {
    if (detached) return;
    detach();
    stream.destroy(error);
  };

  const detach = () => {
    if (detached) return;
    detached = true;
    waiting = false;
    source.off("readable", onReadable);
    source.off("end", onEnd);
    source.off("error", onError);
  };

  const pump = () => {
    if (detached) return;
    const chunk = source.read() as Buffer | string | null;
    if (chunk !== null) {
      readBytes += Buffer.isBuffer(chunk) ? chunk.length : Buffer.byteLength(chunk);
      stream.push(chunk);
      return;
    }
    if (source.readableEnded) {
      detach();
      stream.push(null);
      return;
    }
    waiting = true;
  };

  const stream = new NodeStream.Readable({
    read() {
      pump();
    },
    destroy(_error, callback) {
      detach();
      callback(null);
    },
  });

  source.on("readable", onReadable);
  source.once("end", onEnd);
  source.once("error", onError);

  return {
    stream,
    bytesRead: () => readBytes,
    detach,
  };
}

function writeJsonError(response: NodeHttp.ServerResponse, status: number, message: string): void {
  if (response.writableEnded || response.destroyed) return;
  if (response.headersSent) {
    response.destroy();
    return;
  }
  response.writeHead(status, { "content-type": "application/json" });
  response.end(JSON.stringify({ error: { message } }));
}

function dispatchSingleAttempt(options: {
  readonly route: CompiledRoute;
  readonly method: Undici.Dispatcher.HttpMethod;
  readonly suffix: string;
  readonly request: NodeHttp.IncomingMessage;
  readonly response: NodeHttp.ServerResponse;
  readonly useBody: boolean;
}): Promise<{ readonly retryable: boolean }> {
  const { route, method, suffix, request, response, useBody } = options;
  const upstreamUrl = new URL(`${route.upstreamBaseUrl}${suffix}`);
  const headers = filterRequestHeaders(request.headers, route.extraHeaders);
  const bodyState = useBody ? createAttemptBody(request) : undefined;

  return new Promise<{ readonly retryable: boolean }>((resolve) => {
    let settled = false;
    let committed = false;
    let clientClosed = false;
    let activeController: Undici.Dispatcher.DispatchController | undefined;
    let onDrain: (() => void) | undefined;

    const cleanup = () => {
      bodyState?.detach();
      request.off("aborted", onClientAbort);
      response.off("close", onResponseClose);
      if (onDrain) {
        response.off("drain", onDrain);
        onDrain = undefined;
      }
    };

    const finish = (retryable: boolean) => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve({ retryable });
    };

    const abortUpstream = () => {
      if (clientClosed) return;
      clientClosed = true;
      if (activeController && !activeController.aborted) {
        activeController.abort(new Error("Downstream client cancelled request."));
      }
      finish(false);
    };

    const onClientAbort = () => {
      abortUpstream();
    };

    const onResponseClose = () => {
      if (!response.writableEnded) {
        abortUpstream();
      }
    };

    request.once("aborted", onClientAbort);
    response.once("close", onResponseClose);

    const handler: Undici.Dispatcher.DispatchHandler = {
      onRequestStart(controller) {
        activeController = controller;
        if (clientClosed && !controller.aborted) {
          controller.abort(new Error("Downstream client cancelled request."));
        }
      },
      onBodySent() {
        committed = true;
      },
      onRequestSent() {
        committed = true;
      },
      onResponseStarted() {
        committed = true;
      },
      onResponseStart(_controller, statusCode, upstreamHeaders) {
        committed = true;
        if (clientClosed || response.destroyed) {
          activeController?.abort(new Error("Downstream client cancelled request."));
          finish(false);
          return;
        }
        route.healthy = true;
        route.consecutivePreConnectFailures = 0;
        response.writeHead(statusCode, filterResponseHeaders(upstreamHeaders));
        response.flushHeaders();
      },
      onResponseData(controller, chunk) {
        committed = true;
        if (clientClosed || response.destroyed) {
          controller.abort(new Error("Downstream client cancelled request."));
          finish(false);
          return;
        }
        const canContinue = response.write(chunk);
        if (!canContinue) {
          controller.pause();
          onDrain = () => {
            onDrain = undefined;
            if (!clientClosed && !controller.aborted) {
              controller.resume();
            }
          };
          response.once("drain", onDrain);
        }
      },
      onResponseEnd() {
        if (!clientClosed && !response.writableEnded && !response.destroyed) {
          response.end();
        }
        finish(false);
      },
      onResponseError(_controller, error) {
        if (clientClosed) {
          finish(false);
          return;
        }
        const bytesRead = bodyState?.bytesRead() ?? 0;
        const canFailover =
          !committed && bytesRead === 0 && !response.headersSent && isPreConnectError(error);
        if (canFailover) {
          route.healthy = false;
          route.consecutivePreConnectFailures += 1;
          finish(true);
          return;
        }
        if (response.headersSent) {
          response.socket?.destroy();
          response.destroy();
        } else {
          writeJsonError(response, 502, "Upstream Codex API request failed.");
        }
        finish(false);
      },
    };

    try {
      route.dispatcher.dispatch(
        {
          origin: upstreamUrl.origin,
          path: `${upstreamUrl.pathname}${upstreamUrl.search}`,
          method,
          headers,
          ...(bodyState ? { body: bodyState.stream } : {}),
          idempotent: false,
          headersTimeout: 0,
          bodyTimeout: 0,
        },
        handler,
      );
    } catch (error) {
      const bytesRead = bodyState?.bytesRead() ?? 0;
      const canFailover =
        !committed && bytesRead === 0 && !response.headersSent && isPreConnectError(error);
      if (canFailover) {
        route.healthy = false;
        route.consecutivePreConnectFailures += 1;
        finish(true);
        return;
      }
      if (response.headersSent) {
        response.socket?.destroy();
        response.destroy();
      } else {
        writeJsonError(response, 502, "Upstream Codex API request failed.");
      }
      finish(false);
    }
  });
}

export const makeCodexApiEgress = Effect.fn("CodexApiEgress.make")(function* (
  options: CodexApiEgressOptions,
) {
  const targetBaseUrl = normalizeCodexApiBaseUrl(options.targetBaseUrl);
  if (!targetBaseUrl) {
    return yield* new CodexApiEgressConfigError({ reason: "invalid-target-url" });
  }

  const role: CodexApiEgressRole = options.role ?? "host";
  const connectTimeoutMs =
    options.connectTimeoutMs !== undefined && options.connectTimeoutMs > 0
      ? options.connectTimeoutMs
      : DEFAULT_CONNECT_TIMEOUT_MS;

  const initial = yield* compileRoutes(
    targetBaseUrl,
    options.routes,
    role,
    connectTimeoutMs,
    options.preferredRouteId,
  );

  let revision = 0;
  let compiledRoutes = initial.compiled;
  let activeRouteId = initial.activeRouteId;
  const targetPath = new URL(targetBaseUrl).pathname.replace(/\/+$/, "");

  yield* Effect.addFinalizer(() => Effect.promise(() => closeDispatchers(compiledRoutes)));

  const orderedRoutes = (): ReadonlyArray<CompiledRoute> => {
    const active = compiledRoutes.find((route) => route.id === activeRouteId);
    if (!active) return compiledRoutes;
    return [active, ...compiledRoutes.filter((route) => route.id !== activeRouteId)];
  };

  const handleIncomingRequest = async (
    request: NodeHttp.IncomingMessage,
    response: NodeHttp.ServerResponse,
  ): Promise<void> => {
    const rawMethod = (request.method ?? "GET").toUpperCase();
    if (
      rawMethod === "CONNECT" ||
      !ALLOWED_HTTP_METHODS.has(rawMethod as Undici.Dispatcher.HttpMethod)
    ) {
      writeJsonError(response, 405, "HTTP method is not allowed on Codex API egress.");
      return;
    }

    const incomingHop = parseIncomingHopCount(request.headers);
    if ((role === "host" && incomingHop >= 1) || (role === "forwarder" && incomingHop > 1)) {
      writeJsonError(response, 508, "Forwarding loop detected on Codex API egress.");
      return;
    }

    const resolved = resolveFixedRelativeSuffix(request.url, targetPath);
    if (!resolved.ok) {
      writeJsonError(response, resolved.status, "Request path is outside fixed Codex API target.");
      return;
    }

    const method = rawMethod as Undici.Dispatcher.HttpMethod;
    const useBody = hasRequestBody(request, method);
    const startedAtRevision = revision;
    const candidates = orderedRoutes();

    for (let index = 0; index < candidates.length; index++) {
      const candidate = candidates[index]!;
      const result = await dispatchSingleAttempt({
        route: candidate,
        method,
        suffix: resolved.suffix,
        request,
        response,
        useBody,
      });
      if (!result.retryable) {
        if (
          index > 0 &&
          revision === startedAtRevision &&
          response.writableFinished &&
          response.statusCode < 500
        ) {
          revision++;
          activeRouteId = candidate.id;
        }
        return;
      }
      if (index === candidates.length - 1) {
        writeJsonError(
          response,
          502,
          "All configured Codex API egress routes failed before connecting.",
        );
        return;
      }
    }
  };

  const listRoutes = (): ReadonlyArray<CodexApiEgressRouteState> =>
    compiledRoutes.map((route) => ({
      id: route.id,
      kind: route.kind,
      active: route.id === activeRouteId,
      healthy: route.healthy,
      consecutivePreConnectFailures: route.consecutivePreConnectFailures,
    }));

  const selectRoute = Effect.fn("CodexApiEgress.selectRoute")(function* (routeId: string) {
    if (!compiledRoutes.some((route) => route.id === routeId)) {
      return yield* new CodexApiEgressConfigError({
        reason: "unknown-route-id",
        routeId,
      });
    }
    revision++;
    activeRouteId = routeId;
  });

  const updateRoutes = Effect.fn("CodexApiEgress.updateRoutes")(function* (
    routes: ReadonlyArray<CodexApiEgressRoute>,
    preferredRouteId?: string,
  ) {
    if (isSingleDirect && (routes.length !== 1 || routes[0]?.kind !== "direct")) {
      return yield* new CodexApiEgressConfigError({ reason: "direct-requires-restart" });
    }
    const next = yield* compileRoutes(
      targetBaseUrl,
      routes,
      role,
      connectTimeoutMs,
      preferredRouteId,
    );
    const previous = compiledRoutes;
    revision++;
    compiledRoutes = next.compiled;
    activeRouteId = next.activeRouteId;
    void closeDispatchers(previous);
  });

  const isSingleDirect =
    role === "host" && compiledRoutes.length === 1 && compiledRoutes[0]!.kind === "direct";

  if (isSingleDirect) {
    return {
      mode: "direct",
      baseUrl: targetBaseUrl,
      targetBaseUrl,
      role,
      getActiveRouteId: () => activeRouteId,
      listRoutes,
      selectRoute,
      updateRoutes,
      handleIncomingRequest,
    } satisfies CodexApiEgressHandle;
  }

  const server = yield* Effect.acquireRelease(
    Effect.callback<NodeHttp.Server, CodexApiEgressStartError>((resume) => {
      const listener = NodeHttp.createServer((request, response) => {
        void handleIncomingRequest(request, response);
      });
      listener.on("connect", (_request, socket) => {
        socket.end("HTTP/1.1 405 Method Not Allowed\r\nConnection: close\r\n\r\n");
      });
      const onError = (cause: Error) => {
        resume(Effect.fail(new CodexApiEgressStartError({ cause })));
      };
      listener.once("error", onError);
      listener.listen(0, "127.0.0.1", () => {
        listener.off("error", onError);
        resume(Effect.succeed(listener));
      });
      return Effect.sync(() => {
        listener.close();
      });
    }),
    (listener) =>
      Effect.callback<void>((resume) => {
        listener.close(() => resume(Effect.void));
        listener.closeAllConnections();
      }),
  );

  const port = (server.address() as NodeNet.AddressInfo).port;
  const baseUrl = `http://127.0.0.1:${port}${targetPath}`;

  return {
    mode: "connector",
    baseUrl,
    targetBaseUrl,
    role,
    getActiveRouteId: () => activeRouteId,
    listRoutes,
    selectRoute,
    updateRoutes,
    handleIncomingRequest,
  } satisfies CodexApiEgressHandle;
});
