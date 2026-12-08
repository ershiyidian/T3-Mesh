// @effect-diagnostics nodeBuiltinImport:off -- WebSocket upgrades require the Node socket adapter.
import {
  AuthOrchestrationReadScope,
  AuthPreviewOperateScope,
  EnvironmentId,
  ExecutionEnvironmentDescriptor,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import {
  HttpClient,
  HttpClientRequest,
  HttpMethod,
  HttpRouter,
  HttpServerRequest,
  HttpServerResponse,
} from "effect/http";
import * as Socket from "effect/socket/Socket";
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as NodeSocket from "@effect/platform-node/NodeSocket";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { buildBoundedThreadProjection } from "../orchestration-v2/threadHistoryPaging.ts";
import { boundedSnapshotResponseFields } from "../orchestration-v2/ThreadStream.ts";
import { projectThreadProjectionForWire } from "../orchestration-v2/WireProjection.ts";
import { requestUrl } from "../requestUrl.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import {
  attachGlobalNatsGatewayResponder,
  executeHttpOverNatsTunnel,
  openWebSocketOverNatsTunnel,
} from "./MeshNatsGatewayTunnel.ts";
import * as MeshEventReplication from "./MeshEventReplication.ts";
import {
  encodeDelegatedAssertionHeader,
  issueGatewayDelegatedAssertion,
  listKnownClusterNodeAnnouncements,
  MESH_DELEGATED_ASSERTION_HEADER,
  MESH_GATEWAY_ORIGIN_HEADER,
} from "./ClusterTrust.ts";
import * as NatsMeshPlane from "./NatsMeshPlane.ts";

const HOP_BY_HOP_HEADERS = new Set([
  "connection",
  "host",
  "upgrade",
  "sec-websocket-key",
  "sec-websocket-version",
  "sec-websocket-extensions",
  "sec-websocket-protocol",
  "transfer-encoding",
]);
const ENTRY_CREDENTIAL_HEADERS = new Set(["cookie", "authorization", "dpop"]);
const knownNodeLabelsByEnvironmentId = new Map<string, string>();
const preferredNodeLabelsByEnvironmentId = new Map<string, string>();
const knownNodeDescriptorsByEnvironmentId = new Map<string, ExecutionEnvironmentDescriptor>();
const decodeEnvironmentDescriptor = Schema.decodeUnknownOption(ExecutionEnvironmentDescriptor);
const decodeEnvironmentDescriptorJson = Schema.decodeUnknownOption(
  Schema.fromJsonString(ExecutionEnvironmentDescriptor),
);

function rememberNodeLabel(
  environmentId: string,
  label: string | undefined,
  options?: { readonly preferred?: boolean },
): void {
  const trimmed = label?.trim();
  if (!trimmed || trimmed === environmentId) return;
  knownNodeLabelsByEnvironmentId.set(environmentId, trimmed);
  if (options?.preferred) {
    preferredNodeLabelsByEnvironmentId.set(environmentId, trimmed);
  }
}

function rememberNodeDescriptor(descriptor: ExecutionEnvironmentDescriptor | undefined): void {
  if (!descriptor) return;
  knownNodeDescriptorsByEnvironmentId.set(descriptor.environmentId, descriptor);
  rememberNodeLabel(descriptor.environmentId, descriptor.label);
}

function resolveBestKnownNodeLabel(environmentId: string, fallback: string): string {
  return (
    preferredNodeLabelsByEnvironmentId.get(environmentId) ??
    knownNodeLabelsByEnvironmentId.get(environmentId) ??
    fallback
  );
}

class MeshGatewayTunnelError extends Schema.TaggedError<MeshGatewayTunnelError>()(
  "MeshGatewayTunnelError",
  { cause: Schema.Defect() },
) {}

interface GatewayTarget {
  readonly origin: string;
  readonly peerBearerToken?: string;
  readonly natsOnly?: boolean;
}

const parseGatewayRoute = (request: HttpServerRequest.HttpServerRequest) => {
  const url = requestUrl(request);
  if (Option.isNone(url)) return null;
  const match = /^\/api\/mesh\/proxy\/([^/]+)(\/.*)?$/.exec(url.value.pathname);
  if (match === null) return null;
  return {
    url: url.value,
    targetEnvironmentId: EnvironmentId.make(decodeURIComponent(match[1]!)),
    path: match[2] || "/",
  };
};

const parseRpcGatewayRoute = (request: HttpServerRequest.HttpServerRequest) => {
  const url = requestUrl(request);
  if (Option.isNone(url)) return null;
  const match = /^\/ws\/env\/([^/]+)\/?$/.exec(url.value.pathname);
  if (match === null) return null;
  return {
    url: url.value,
    targetEnvironmentId: EnvironmentId.make(decodeURIComponent(match[1]!)),
  };
};

const parsePortProxyRoute = (request: HttpServerRequest.HttpServerRequest) => {
  const url = requestUrl(request);
  if (Option.isNone(url)) return null;
  const match = /^\/api\/mesh\/port-proxy\/([^/]+)\/(\d+)(\/.*)?$/.exec(url.value.pathname);
  if (match === null) return null;
  const port = Number(match[2]);
  if (!Number.isInteger(port) || port < 1024 || port > 65535) return null;
  return {
    url: url.value,
    targetEnvironmentId: EnvironmentId.make(decodeURIComponent(match[1]!)),
    port,
    path: match[3] || "/",
  };
};

const resolveGatewayTarget = Effect.fn("MeshGatewayProxy.resolveGatewayTarget")(function* (
  targetEnvironmentId: EnvironmentId,
  readNatsStatus: () => NatsMeshPlane.NatsMeshStatusSnapshot = NatsMeshPlane.getNatsMeshStatus,
) {
  const config = yield* ServerConfig.ServerConfig;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  if (targetEnvironmentId === (yield* environment.getEnvironmentId)) {
    return { origin: `http://127.0.0.1:${config.port}` } satisfies GatewayTarget;
  }
  const announced = listKnownClusterNodeAnnouncements(config.stateDir).find(
    (node) => node.environmentId === targetEnvironmentId,
  );
  const natsStatus = readNatsStatus();
  const natsNode = natsStatus.onlineNodes.find(
    (node) => node.nodeId === targetEnvironmentId,
  );
  if (natsStatus.connected && natsNode === undefined) {
    const replication = yield* Effect.serviceOption(MeshEventReplication.MeshEventReplication);
    const cachedShell = Option.isSome(replication)
      ? yield* replication.value
          .readCachedShellSnapshot(targetEnvironmentId)
          .pipe(Effect.option)
      : Option.none();
    const hasReplicatedData =
      Option.isSome(cachedShell) &&
      cachedShell.value !== null &&
      (cachedShell.value.snapshotSequence > 0 ||
        cachedShell.value.projects.length > 0 ||
        cachedShell.value.threads.length > 0 ||
        cachedShell.value.archivedThreads.length > 0);
    if (announced !== undefined || hasReplicatedData) {
      return null;
    }
  }
  const links = yield* PeerLinks.PeerLinks;
  const linked = yield* links.resolve(targetEnvironmentId).pipe(Effect.option);
  if (Option.isSome(linked)) {
    if (linked.value.url.includes("/api/mesh/nats-proxy/")) {
      return {
        origin: "http://127.0.0.1:1",
        natsOnly: true,
        peerBearerToken: linked.value.token,
      } satisfies GatewayTarget;
    }
    return {
      origin: linked.value.url,
      peerBearerToken: linked.value.token,
    } satisfies GatewayTarget;
  }
  const origin = announced?.endpoints.find((endpoint) => {
    try {
      const url = new URL(endpoint);
      return url.protocol === "http:" || url.protocol === "https:";
    } catch {
      return false;
    }
  });
  if (origin !== undefined) return { origin } satisfies GatewayTarget;
  return natsNode === undefined
    ? null
    : { origin: "http://127.0.0.1:1", natsOnly: true } satisfies GatewayTarget;
});

const makeAssertion = Effect.fn("MeshGatewayProxy.makeAssertion")(function* (input: {
  readonly targetEnvironmentId: EnvironmentId;
  readonly session: EnvironmentAuth.AuthenticatedSession;
  readonly peerBearerToken?: string;
}) {
  const config = yield* ServerConfig.ServerConfig;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const originEnvironmentId = yield* environment.getEnvironmentId;
  return issueGatewayDelegatedAssertion({
    stateDir: config.stateDir,
    originEnvironmentId,
    targetEnvironmentId: input.targetEnvironmentId,
    principalSessionId: input.session.sessionId,
    principalSubject: input.session.subject,
    delegatedScopes: input.session.scopes,
    ...(input.peerBearerToken === undefined ? {} : { peerBearerToken: input.peerBearerToken }),
  });
});

function forwardedHeaders(
  request: HttpServerRequest.HttpServerRequest,
  extra: Readonly<Record<string, string>>,
): Record<string, string> {
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(request.headers)) {
    const lower = name.toLowerCase();
    if (
      value === undefined ||
      HOP_BY_HOP_HEADERS.has(lower) ||
      ENTRY_CREDENTIAL_HEADERS.has(lower) ||
      lower === "accept-encoding"
    ) continue;
    headers[name] = value;
  }
  headers["accept-encoding"] = "identity";
  return { ...headers, ...extra };
}

function sanitizeUpstreamFetchHeaders(
  rawHeaders: Readonly<Record<string, string | undefined>>,
): Record<string, string> {
  const hadContentEncoding = Object.keys(rawHeaders).some(
    (key) => key.toLowerCase() === "content-encoding" && Boolean(rawHeaders[key]),
  );
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(rawHeaders)) {
    const lower = name.toLowerCase();
    if (
      value === undefined ||
      HOP_BY_HOP_HEADERS.has(lower) ||
      lower === "set-cookie" ||
      lower === "content-encoding" ||
      (hadContentEncoding && lower === "content-length")
    ) {
      continue;
    }
    headers[name] = value;
  }
  return headers;
}

const serveOfflineCachedHttp = Effect.fn("MeshGatewayProxy.serveOfflineCachedHttp")(function* (
  request: HttpServerRequest.HttpServerRequest,
  targetEnvironmentId: EnvironmentId,
  path: string,
) {
  if (request.method !== "GET") return null;
  const parsedPath = path.replace(/\/+$/, "") || "/";
  if (parsedPath === "/.well-known/t3/environment") {
    const config = yield* ServerConfig.ServerConfig;
    const announced = listKnownClusterNodeAnnouncements(config.stateDir).find(
      (node) => node.environmentId === targetEnvironmentId,
    );
    if (announced) {
      rememberNodeLabel(targetEnvironmentId, announced.label);
      rememberNodeDescriptor(announced.descriptor);
    }
    const knownDescriptor =
      announced?.descriptor ?? knownNodeDescriptorsByEnvironmentId.get(targetEnvironmentId);
    if (knownDescriptor === undefined || knownDescriptor.environmentId !== targetEnvironmentId) {
      return null;
    }
    return yield* HttpServerResponse.json(knownDescriptor);
  }
  const replication = yield* Effect.serviceOption(MeshEventReplication.MeshEventReplication);
  if (Option.isNone(replication)) return null;
  if (parsedPath === "/api/orchestration/shell") {
    const shell = yield* replication.value
      .readCachedShellSnapshot(targetEnvironmentId)
      .pipe(Effect.option);
    if (Option.isNone(shell)) return null;
    if (
      shell.value.snapshotSequence === 0 &&
      shell.value.projects.length === 0 &&
      shell.value.threads.length === 0 &&
      shell.value.archivedThreads.length === 0
    ) {
      return null;
    }
    return yield* HttpServerResponse.json({
      ...shell.value,
      projectIdentities: {},
    });
  }
  if (parsedPath === "/api/projects") {
    const shell = yield* replication.value
      .readCachedShellSnapshot(targetEnvironmentId)
      .pipe(Effect.option);
    if (Option.isNone(shell) || shell.value.projects.length === 0) return null;
    return yield* HttpServerResponse.json({ projects: shell.value.projects });
  }
  const boundedMatch = /^\/api\/orchestration\/threads\/([^/]+)\/bounded$/.exec(parsedPath);
  if (boundedMatch !== null) {
    const threadId = decodeURIComponent(boundedMatch[1]!);
    const projection = yield* replication.value
      .readCachedThreadProjection(targetEnvironmentId, threadId)
      .pipe(Effect.orElseSucceed(() => null));
    if (projection === null) return null;
    const shell = yield* replication.value
      .readCachedShellSnapshot(targetEnvironmentId)
      .pipe(Effect.orElseSucceed(() => ({ snapshotSequence: 0 })));
    const url = requestUrl(request).pipe(Option.getOrNull);
    const bounded = buildBoundedThreadProjection({
      projection: projectThreadProjectionForWire(projection),
      snapshotSequence: shell.snapshotSequence,
    });
    return yield* HttpServerResponse.json({
      snapshotSequence: shell.snapshotSequence,
      ...boundedSnapshotResponseFields({
        bounded,
        compactTurnItems: url?.searchParams.get("compactTurnItems") === "1",
        dedupeBodies: url?.searchParams.get("dedupeBodies") === "1",
        compactIds: url?.searchParams.get("compactIds") === "1",
      }),
    });
  }
  const snapshotMatch = /^\/api\/orchestration\/threads\/([^/]+)$/.exec(parsedPath);
  if (snapshotMatch !== null) {
    const threadId = decodeURIComponent(snapshotMatch[1]!);
    const projection = yield* replication.value
      .readCachedThreadProjection(targetEnvironmentId, threadId)
      .pipe(Effect.orElseSucceed(() => null));
    if (projection === null) return null;
    const shell = yield* replication.value
      .readCachedShellSnapshot(targetEnvironmentId)
      .pipe(Effect.orElseSucceed(() => ({ snapshotSequence: 0 })));
    return yield* HttpServerResponse.json({
      snapshotSequence: shell.snapshotSequence,
      projection: projectThreadProjectionForWire(projection),
    });
  }
  return null;
});

const proxyHttp = Effect.fn("MeshGatewayProxy.proxyHttp")(function* (input: {
  readonly request: HttpServerRequest.HttpServerRequest;
  readonly target: GatewayTarget;
  readonly targetEnvironmentId: EnvironmentId;
  readonly path: string;
  readonly session?: EnvironmentAuth.AuthenticatedSession;
  readonly readNatsStatus?: () => NatsMeshPlane.NatsMeshStatusSnapshot;
}) {
  const { request, target, path } = input;
  if (!HttpMethod.isHttpMethod(request.method)) {
    return HttpServerResponse.text("Method Not Allowed", { status: 405 });
  }
  const base = new URL(target.origin);
  base.pathname = `${base.pathname.replace(/\/+$/, "")}${path}`;
  base.search = requestUrl(request).pipe(Option.getOrNull)?.search ?? "";
  const extraHeaders: Record<string, string> = {};
  if (input.session !== undefined) {
    const assertion = yield* makeAssertion({
      targetEnvironmentId: input.targetEnvironmentId,
      session: input.session,
      ...(target.peerBearerToken === undefined ? {} : { peerBearerToken: target.peerBearerToken }),
    });
    if (assertion === null) {
      return HttpServerResponse.text("Mesh delegation is not configured", { status: 503 });
    }
    extraHeaders[MESH_DELEGATED_ASSERTION_HEADER] = encodeDelegatedAssertionHeader(assertion);
    extraHeaders[MESH_GATEWAY_ORIGIN_HEADER] = assertion.payload.originEnvironmentId;
    if (target.peerBearerToken !== undefined) {
      extraHeaders.authorization = `Bearer ${target.peerBearerToken}`;
    }
  }
  const upstreamRequest = HttpClientRequest.make(request.method)(base.toString()).pipe(
    HttpClientRequest.setHeaders(forwardedHeaders(request, extraHeaders)),
    request.method === "GET" || request.method === "HEAD"
      ? (self) => self
      : (self) =>
          HttpClientRequest.bodyStream(request.stream, {
            contentType: request.headers["content-type"],
          })(self),
  );
  const client = HttpClient.withScope(yield* HttpClient.HttpClient);
  const natsStatus = (input.readNatsStatus ?? NatsMeshPlane.getNatsMeshStatus)();
  const knownOnlineInNats =
    !natsStatus.connected ||
    natsStatus.onlineNodes.some((node) => node.nodeId === input.targetEnvironmentId);
  const parsedPath = path.replace(/\/+$/, "") || "/";
  const isFastOfflineFallbackGet =
    request.method === "GET" &&
    natsStatus.connected &&
    !knownOnlineInNats &&
    (parsedPath === "/.well-known/t3/environment" ||
      parsedPath === "/api/orchestration/shell" ||
      parsedPath === "/api/projects" ||
      /^\/api\/orchestration\/threads\/[^/]+(\/bounded)?$/.test(parsedPath));
  if (isFastOfflineFallbackGet) {
    const fastCached = yield* serveOfflineCachedHttp(
      request,
      input.targetEnvironmentId,
      path,
    );
    if (fastCached !== null) return fastCached;
  }
  if (natsStatus.connected && !knownOnlineInNats) {
    const config = yield* ServerConfig.ServerConfig;
    const isAnnouncedMeshPeer = listKnownClusterNodeAnnouncements(config.stateDir).some(
      (node) => node.environmentId === input.targetEnvironmentId,
    );
    if (isAnnouncedMeshPeer) {
      return HttpServerResponse.text("Mesh target unavailable", { status: 502 });
    }
  }
  const response = target.natsOnly
    ? Option.none()
    : yield* client.execute(upstreamRequest).pipe(
        natsStatus.connected && knownOnlineInNats ? Effect.timeout("1500 millis") : (self) => self,
        Effect.option,
      );
  if (Option.isNone(response)) {
    const bodyStream =
      request.method === "GET" || request.method === "HEAD"
        ? undefined
        : request.stream.pipe(Stream.toAsyncIterable);
    const tunneled = !knownOnlineInNats
      ? Option.none()
      : yield* Effect.tryPromise({
          try: () =>
            executeHttpOverNatsTunnel({
              targetEnvironmentId: input.targetEnvironmentId,
              method: request.method,
              pathAndQuery: `${path}${requestUrl(request).pipe(Option.getOrNull)?.search ?? ""}`,
              headers: forwardedHeaders(request, extraHeaders),
              timeoutMs: target.natsOnly ? 8_000 : 1_800,
              ...(bodyStream === undefined ? {} : { bodyStream }),
            }),
          catch: (cause) => new MeshGatewayTunnelError({ cause }),
        }).pipe(Effect.option);
    if (Option.isNone(tunneled)) {
      const cachedResponse = yield* serveOfflineCachedHttp(
        request,
        input.targetEnvironmentId,
        path,
      );
      if (cachedResponse !== null) return cachedResponse;
      return HttpServerResponse.text("Mesh target unavailable", { status: 502 });
    }
    const responseHeaders: Record<string, string> = {};
    for (const [name, value] of Object.entries(tunneled.value.headers)) {
      if (value !== undefined && !HOP_BY_HOP_HEADERS.has(name) && name !== "set-cookie") {
        responseHeaders[name] = value;
      }
    }
    if (
      request.method === "GET" &&
      parsedPath === "/.well-known/t3/environment" &&
      tunneled.value.status === 200
    ) {
      const chunks: Array<Uint8Array> = [];
      yield* Effect.tryPromise({
        try: async () => {
          for await (const chunk of tunneled.value.body) {
            chunks.push(chunk);
          }
        },
        catch: (cause) => new MeshGatewayTunnelError({ cause }),
      }).pipe(Effect.ensuring(Effect.sync(tunneled.value.cancel)), Effect.ignore);
      const rawText = Buffer.concat(chunks).toString("utf8");
      const decoded = decodeEnvironmentDescriptorJson(rawText);
      if (Option.isSome(decoded) && decoded.value.environmentId === input.targetEnvironmentId) {
        rememberNodeDescriptor(decoded.value);
      }
      return HttpServerResponse.text(rawText, {
        status: 200,
        headers: responseHeaders,
        contentType: responseHeaders["content-type"] ?? "application/json",
      });
    }
    const responseStream = Stream.fromAsyncIterable(
      tunneled.value.body,
      (cause) => new MeshGatewayTunnelError({ cause }),
    ).pipe(
      Stream.ensuring(Effect.sync(tunneled.value.cancel)),
    );
    return HttpServerResponse.stream(responseStream, {
      status: tunneled.value.status,
      headers: responseHeaders,
      ...(responseHeaders["content-type"] === undefined
        ? {}
        : { contentType: responseHeaders["content-type"] }),
    });
  }
  const upstreamResponse = response.value;
  const headers = sanitizeUpstreamFetchHeaders(upstreamResponse.headers);
  if (
    request.method === "GET" &&
    parsedPath === "/.well-known/t3/environment" &&
    upstreamResponse.status === 200
  ) {
    const rawJson = yield* upstreamResponse.json.pipe(Effect.option);
    if (Option.isSome(rawJson)) {
      const decoded = decodeEnvironmentDescriptor(rawJson.value);
      if (Option.isSome(decoded) && decoded.value.environmentId === input.targetEnvironmentId) {
        rememberNodeDescriptor(decoded.value);
      }
      return yield* HttpServerResponse.json(rawJson.value, {
        status: 200,
        headers,
      });
    }
  }
  return HttpServerResponse.stream(upstreamResponse.stream, {
    status: upstreamResponse.status,
    headers,
    ...(headers["content-type"] === undefined ? {} : { contentType: headers["content-type"] }),
  });
});

const pumpFrames = Effect.fnUntraced(function* (source: Socket.Socket, sink: Socket.Writer) {
  const { pull } = yield* source.reader;
  while (true) yield* sink.writeAll(yield* pull);
});

const pumpPull = Effect.fnUntraced(function* (
  pull: Effect.Success<Socket.Socket["reader"]>["pull"],
  sink: Socket.Writer,
) {
  while (true) yield* sink.writeAll(yield* pull);
});

const openTunneledWebSocket = Effect.fn("MeshGatewayProxy.openTunneledWebSocket")(function* (input: {
  readonly request: HttpServerRequest.HttpServerRequest;
  readonly target: GatewayTarget;
  readonly targetEnvironmentId: EnvironmentId;
  readonly path: string;
  readonly session: EnvironmentAuth.AuthenticatedSession;
  readonly extraHeaders: Record<string, string>;
}) {
  const url = requestUrl(input.request).pipe(Option.getOrNull);
  const pathAndQuery = new URL(input.path, input.target.origin);
  pathAndQuery.search = url?.search ?? "";
  pathAndQuery.searchParams.delete("wsTicket");
  pathAndQuery.searchParams.delete("dpop");
  const tunnel = yield* Effect.tryPromise({
    try: () =>
      openWebSocketOverNatsTunnel({
        targetEnvironmentId: input.targetEnvironmentId,
        pathAndQuery: `${pathAndQuery.pathname}${pathAndQuery.search}`,
        headers: input.extraHeaders,
      }),
    catch: (cause) => new MeshGatewayTunnelError({ cause }),
  }).pipe(Effect.option);
  if (Option.isNone(tunnel)) {
    return HttpServerResponse.text("Mesh target unavailable", { status: 502 });
  }
  const transport = NodeHttpServerRequest.toIncomingMessage(input.request).socket;
  const client = yield* input.request.upgrade;
  const clientWriter = yield* client.writer;
  const clientReader = yield* client.reader;
  const remoteClosed = Promise.withResolvers<void>();
  const context = yield* Effect.context<never>();
  tunnel.value.onClose(() => remoteClosed.resolve());
  tunnel.value.onError(() => remoteClosed.resolve());
  tunnel.value.onMessage((data, isBinary) =>
    Effect.runPromiseWith(context)(
      clientWriter.write(isBinary ? data : data.toString("utf8")),
    ).catch(() => undefined),
  );
  const sessions = yield* SessionStore.SessionStore;
  const clientToRemote = Effect.gen(function* () {
    while (true) {
      const frames = yield* clientReader.pull;
      for (const frame of frames) {
        yield* Effect.tryPromise({
          try: () => tunnel.value.send(frame, typeof frame !== "string"),
          catch: (cause) => new MeshGatewayTunnelError({ cause }),
        });
      }
    }
  });
  yield* Effect.raceFirst(
    Effect.raceFirst(
      clientToRemote,
      Effect.promise(() => remoteClosed.promise),
    ),
    sessions.awaitInvalidation(input.session.sessionId, input.session.proofKeyThumbprint),
  ).pipe(
    Effect.ensuring(Effect.sync(() => tunnel.value.close(1000, "Gateway connection closed"))),
    Effect.onInterrupt(() => Effect.sync(() => transport.destroy())),
    Effect.ignoreCause,
  );
  return HttpServerResponse.empty();
});

const proxyWebSocket = Effect.fn("MeshGatewayProxy.proxyWebSocket")(function* (input: {
  readonly request: HttpServerRequest.HttpServerRequest;
  readonly target: GatewayTarget;
  readonly targetEnvironmentId: EnvironmentId;
  readonly path: string;
  readonly session: EnvironmentAuth.AuthenticatedSession;
  readonly skipDelegation?: boolean;
}) {
  let extraHeaders: Record<string, string> = {};
  if (!input.skipDelegation) {
    const assertion = yield* makeAssertion({
      targetEnvironmentId: input.targetEnvironmentId,
      session: input.session,
      ...(input.target.peerBearerToken === undefined
        ? {}
        : { peerBearerToken: input.target.peerBearerToken }),
    });
    if (assertion === null) {
      return HttpServerResponse.text("Mesh delegation is not configured", { status: 503 });
    }
    extraHeaders = {
      [MESH_DELEGATED_ASSERTION_HEADER]: encodeDelegatedAssertionHeader(assertion),
      [MESH_GATEWAY_ORIGIN_HEADER]: assertion.payload.originEnvironmentId,
      ...(input.target.peerBearerToken === undefined
        ? {}
        : { authorization: `Bearer ${input.target.peerBearerToken}` }),
    };
  }
  if (input.target.natsOnly) {
    return yield* openTunneledWebSocket({ ...input, extraHeaders });
  }
  const upstreamUrl = new URL(input.path, input.target.origin);
  upstreamUrl.protocol = upstreamUrl.protocol === "https:" ? "wss:" : "ws:";
  upstreamUrl.search = requestUrl(input.request).pipe(Option.getOrNull)?.search ?? "";
  upstreamUrl.searchParams.delete("wsTicket");
  upstreamUrl.searchParams.delete("dpop");
  const upstreamScope = yield* Scope.make();
  const openedUpstreamOpt = yield* Socket.makeWebSocket(upstreamUrl.toString(), {
    openTimeout: "3 seconds",
    headers: extraHeaders,
  }).pipe(
    Effect.provide(websocketConstructorLayer),
    Effect.flatMap((upstream) =>
      upstream.reader.pipe(
        Scope.provide(upstreamScope),
        Effect.map((reader) => ({ upstream, reader })),
      ),
    ),
    Effect.option,
  );
  if (Option.isNone(openedUpstreamOpt)) {
    yield* Scope.close(upstreamScope, Exit.void).pipe(Effect.ignore);
    if (input.skipDelegation) {
      return HttpServerResponse.text("Local preview port unavailable", { status: 502 });
    }
    return yield* openTunneledWebSocket({ ...input, extraHeaders });
  }
  const { upstream, reader: upstreamReader } = openedUpstreamOpt.value;
  if (
    input.session.subject === "desktop-bootstrap" ||
    input.session.subject.startsWith("mesh-delegated:")
  ) {
    delete NodeHttpServerRequest.toIncomingMessage(input.request).headers[
      "sec-websocket-extensions"
    ];
  }
  const transport = NodeHttpServerRequest.toIncomingMessage(input.request).socket;
  const client = yield* input.request.upgrade.pipe(
    Effect.onError(() => Scope.close(upstreamScope, Exit.void).pipe(Effect.ignore)),
  );
  const sessions = yield* SessionStore.SessionStore;
  const clientWriter = yield* client.writer;
  const upstreamWriter = yield* upstream.writer;
  yield* Effect.scoped(
    Effect.raceFirst(
      Effect.raceFirst(
        pumpPull(upstreamReader.pull, clientWriter),
        pumpFrames(client, upstreamWriter),
      ),
      sessions.awaitInvalidation(input.session.sessionId, input.session.proofKeyThumbprint).pipe(
        Effect.asVoid,
      ),
    ),
  ).pipe(
    Effect.ensuring(Scope.close(upstreamScope, Exit.void).pipe(Effect.ignore)),
    Effect.onInterrupt(() => Effect.sync(() => transport.destroy())),
    Effect.ignoreCause,
  );
  return HttpServerResponse.empty();
});

const websocketConstructorLayer = Layer.effect(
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

const makeGatewayHandler = Effect.fn("MeshGatewayProxy.gatewayHandler")(function* (
  readNatsStatus: () => NatsMeshPlane.NatsMeshStatusSnapshot,
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const route = parseGatewayRoute(request);
  if (route === null) return HttpServerResponse.text("Bad Request", { status: 400 });
  const serverAuth = yield* EnvironmentAuth.EnvironmentAuth;
  const isWebSocket = request.headers.upgrade?.toLowerCase() === "websocket";
  const target = yield* resolveGatewayTarget(route.targetEnvironmentId, readNatsStatus);
  if (target === null) {
    if (!isWebSocket) {
      const parsedMissingPath = route.path.replace(/\/+$/, "") || "/";
      if (parsedMissingPath === "/.well-known/t3/environment") {
        const cachedDescriptor = yield* serveOfflineCachedHttp(
          request,
          route.targetEnvironmentId,
          route.path,
        );
        if (cachedDescriptor !== null) return cachedDescriptor;
      }
      const session = yield* serverAuth.authenticateHttpRequest(request).pipe(Effect.option);
      if (
        Option.isSome(session) &&
        session.value.scopes.includes(AuthOrchestrationReadScope)
      ) {
        const cachedResponse = yield* serveOfflineCachedHttp(
          request,
          route.targetEnvironmentId,
          route.path,
        );
        if (cachedResponse !== null) return cachedResponse;
      }
    }
    return HttpServerResponse.text("Mesh target unavailable", { status: 502 });
  }
  if (isWebSocket) {
    const session = yield* serverAuth.authenticateWebSocketUpgrade(request, "media").pipe(Effect.option);
    if (Option.isNone(session)) return HttpServerResponse.text("Unauthorized", { status: 401 });
    if (!session.value.scopes.includes(AuthOrchestrationReadScope)) {
      return HttpServerResponse.text("Forbidden", { status: 403 });
    }
    return yield* proxyWebSocket({
      request,
      target,
      targetEnvironmentId: route.targetEnvironmentId,
      path: route.path,
      session: session.value,
    }).pipe(Effect.provide(websocketConstructorLayer));
  }
  const parsedPath = route.path.replace(/\/+$/, "") || "/";
  if (
    request.method === "POST" &&
    (parsedPath === "/api/auth/websocket-ticket" ||
      /^\/api\/auth\/websocket-ticket\/(rpc|media)$/.test(parsedPath))
  ) {
    const session = yield* serverAuth.authenticateHttpRequest(request).pipe(Effect.option);
    if (Option.isNone(session)) return HttpServerResponse.text("Unauthorized", { status: 401 });
    const use = /\/media$/.test(parsedPath) ? "media" : "rpc";
    const issued = yield* serverAuth.issueWebSocketTicket(session.value, { use });
    return yield* HttpServerResponse.json({
      ticket: Redacted.value(issued.ticket),
      expiresAt: DateTime.formatIso(issued.expiresAt),
    });
  }
  if (parsedPath === "/.well-known/t3/environment") {
    return yield* proxyHttp({
      request,
      target,
      targetEnvironmentId: route.targetEnvironmentId,
      path: route.path,
      readNatsStatus,
    });
  }
  const signatureUrl =
    /^\/api\/assets\//.test(parsedPath) ||
    /^\/api\/attachments\/upload\//.test(parsedPath) ||
    /^\/api\/webhooks\//.test(parsedPath);
  const session = signatureUrl
    ? yield* serverAuth.authenticateHttpRequest(request).pipe(Effect.option)
    : yield* serverAuth.authenticateHttpRequest(request).pipe(Effect.option);
  if (!signatureUrl && Option.isNone(session)) {
    return HttpServerResponse.text("Unauthorized", { status: 401 });
  }
  return yield* proxyHttp({
    request,
    target,
    targetEnvironmentId: route.targetEnvironmentId,
    path: route.path,
    readNatsStatus,
    ...(Option.isSome(session) ? { session: session.value } : {}),
  });
});

const makePortProxyHandler = Effect.fn("MeshGatewayProxy.portProxyHandler")(function* (
  readNatsStatus: () => NatsMeshPlane.NatsMeshStatusSnapshot,
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const route = parsePortProxyRoute(request);
  if (route === null) return HttpServerResponse.text("Bad Request", { status: 400 });
  const serverAuth = yield* EnvironmentAuth.EnvironmentAuth;
  const isWebSocket = request.headers.upgrade?.toLowerCase() === "websocket";
  const session = isWebSocket
    ? yield* serverAuth
        .authenticateWebSocketUpgrade(request, "media")
        .pipe(Effect.catch(() => serverAuth.authenticateHttpRequest(request)), Effect.option)
    : yield* serverAuth.authenticateHttpRequest(request).pipe(Effect.option);
  if (Option.isNone(session)) return HttpServerResponse.text("Unauthorized", { status: 401 });
  if (
    !session.value.scopes.includes(AuthPreviewOperateScope) &&
    !session.value.scopes.includes(AuthOrchestrationReadScope)
  ) {
    return HttpServerResponse.text("Forbidden", { status: 403 });
  }
  const config = yield* ServerConfig.ServerConfig;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const selfEnvironmentId = yield* environment.getEnvironmentId;
  if (route.targetEnvironmentId === selfEnvironmentId) {
    if (route.port === config.port) {
      return HttpServerResponse.text("Cannot port-proxy internal T3 server port", { status: 403 });
    }
    const localTarget: GatewayTarget = { origin: `http://127.0.0.1:${route.port}` };
    if (isWebSocket) {
      return yield* proxyWebSocket({
        request,
        target: localTarget,
        targetEnvironmentId: route.targetEnvironmentId,
        path: route.path,
        session: session.value,
        skipDelegation: true,
      }).pipe(Effect.provide(websocketConstructorLayer));
    }
    if (!HttpMethod.isHttpMethod(request.method)) {
      return HttpServerResponse.text("Method Not Allowed", { status: 405 });
    }
    const base = new URL(localTarget.origin);
    base.pathname = route.path;
    base.search = route.url.search;
    const upstreamRequest = HttpClientRequest.make(request.method)(base.toString()).pipe(
      HttpClientRequest.setHeaders(forwardedHeaders(request, {})),
      request.method === "GET" || request.method === "HEAD"
        ? (self) => self
        : (self) =>
            HttpClientRequest.bodyStream(request.stream, {
              contentType: request.headers["content-type"],
            })(self),
    );
    const client = HttpClient.withScope(yield* HttpClient.HttpClient);
    const upstreamResponse = yield* client.execute(upstreamRequest).pipe(Effect.option);
    if (Option.isNone(upstreamResponse)) {
      return HttpServerResponse.text("Local preview port unavailable", { status: 502 });
    }
    const headers = sanitizeUpstreamFetchHeaders(upstreamResponse.value.headers);
    return HttpServerResponse.stream(upstreamResponse.value.stream, {
      status: upstreamResponse.value.status,
      headers,
      ...(headers["content-type"] === undefined ? {} : { contentType: headers["content-type"] }),
    });
  }
  const target = yield* resolveGatewayTarget(route.targetEnvironmentId, readNatsStatus);
  if (target === null) return HttpServerResponse.text("Mesh target unavailable", { status: 502 });
  const hopPath = `/api/mesh/port-proxy/${encodeURIComponent(route.targetEnvironmentId)}/${route.port}${route.path}`;
  if (isWebSocket) {
    return yield* proxyWebSocket({
      request,
      target,
      targetEnvironmentId: route.targetEnvironmentId,
      path: hopPath,
      session: session.value,
    }).pipe(Effect.provide(websocketConstructorLayer));
  }
  return yield* proxyHttp({
    request,
    target,
    targetEnvironmentId: route.targetEnvironmentId,
    path: hopPath,
    session: session.value,
    readNatsStatus,
  });
});

const makeRpcGatewayHandler = Effect.fn("MeshGatewayProxy.rpcGatewayHandler")(function* (
  readNatsStatus: () => NatsMeshPlane.NatsMeshStatusSnapshot,
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const route = parseRpcGatewayRoute(request);
  if (route === null || request.headers.upgrade?.toLowerCase() !== "websocket") {
    return HttpServerResponse.text("Bad Request", { status: 400 });
  }
  const serverAuth = yield* EnvironmentAuth.EnvironmentAuth;
  const session = yield* serverAuth.authenticateWebSocketUpgrade(request, "rpc").pipe(Effect.option);
  if (Option.isNone(session)) return HttpServerResponse.text("Unauthorized", { status: 401 });
  if (!session.value.scopes.includes(AuthOrchestrationReadScope)) {
    return HttpServerResponse.text("Forbidden", { status: 403 });
  }
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const selfEnvironmentId = yield* environment.getEnvironmentId;
  const target =
    route.targetEnvironmentId === selfEnvironmentId
      ? {
          origin: `http://127.0.0.1:${(yield* ServerConfig.ServerConfig).port}`,
        }
      : yield* resolveGatewayTarget(route.targetEnvironmentId, readNatsStatus);
  if (target === null) return HttpServerResponse.text("Mesh target unavailable", { status: 502 });
  return yield* proxyWebSocket({
    request,
    target,
    targetEnvironmentId: route.targetEnvironmentId,
    path: route.targetEnvironmentId === selfEnvironmentId ? "/ws" : "/ws",
    session: session.value,
  }).pipe(Effect.provide(websocketConstructorLayer));
});

const makeNodesHandler = Effect.fn("MeshGatewayProxy.nodesHandler")(function* (
  readNatsStatus: () => NatsMeshPlane.NatsMeshStatusSnapshot,
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const serverAuth = yield* EnvironmentAuth.EnvironmentAuth;
  const session = yield* serverAuth.authenticateHttpRequest(request).pipe(Effect.option);
  if (Option.isNone(session)) return HttpServerResponse.text("Unauthorized", { status: 401 });
  if (!session.value.scopes.includes(AuthOrchestrationReadScope)) {
    return HttpServerResponse.text("Forbidden", { status: 403 });
  }
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const entryEnvironmentId = yield* environment.getEnvironmentId;
  const config = yield* ServerConfig.ServerConfig;
  const links = yield* PeerLinks.PeerLinks;
  const stored = yield* links.listStored.pipe(Effect.orElseSucceed(() => []));
  const announcements = listKnownClusterNodeAnnouncements(config.stateDir);
  const natsStatus = readNatsStatus();
  const natsNodes = natsStatus.onlineNodes;
  const natsOnlineIds = new Set<string>(natsNodes.map((node) => node.nodeId));
  const replication = yield* Effect.serviceOption(MeshEventReplication.MeshEventReplication);
  const replicatedOffline = Option.isSome(replication)
    ? yield* replication.value
        .readAllCachedShellSnapshots([entryEnvironmentId])
        .pipe(Effect.orElseSucceed(() => []))
    : [];
  const knownNatsParticipants = new Set<string>([
    ...natsOnlineIds,
    ...announcements.map((node) => node.environmentId),
    ...replicatedOffline.map((cached) => cached.environmentId),
  ]);
  const nodes = new Map<string, { environmentId: string; label: string; online: boolean }>();
  for (const cached of replicatedOffline) {
    nodes.set(cached.environmentId, {
      environmentId: cached.environmentId,
      label: resolveBestKnownNodeLabel(cached.environmentId, cached.environmentId),
      online: natsOnlineIds.has(cached.environmentId),
    });
  }
  for (const node of announcements) {
    rememberNodeLabel(node.environmentId, node.label);
    rememberNodeDescriptor(node.descriptor);
    const existing = nodes.get(node.environmentId);
    nodes.set(node.environmentId, {
      environmentId: node.environmentId,
      label: preferredNodeLabelsByEnvironmentId.get(node.environmentId) ?? node.label,
      online: natsStatus.connected
        ? natsOnlineIds.has(node.environmentId)
        : (existing?.online ?? false),
    });
  }
  for (const link of stored) {
    rememberNodeLabel(link.environmentId, link.label, { preferred: true });
    const participatesInNats = knownNatsParticipants.has(link.environmentId);
    nodes.set(link.environmentId, {
      environmentId: link.environmentId,
      label: link.label,
      online: natsStatus.connected && participatesInNats
        ? natsOnlineIds.has(link.environmentId)
        : link.lastError === null,
    });
  }
  for (const node of natsNodes) {
    rememberNodeLabel(node.nodeId, node.label, { preferred: true });
    if (node.nodeId !== entryEnvironmentId) {
      nodes.set(node.nodeId, {
        environmentId: node.nodeId,
        label: node.label,
        online: true,
      });
    }
  }
  nodes.delete(entryEnvironmentId);
  return yield* HttpServerResponse.json({
    ok: true,
    meshRelease: NatsMeshPlane.MESH_RELEASE_VERSION,
    entryEnvironmentId,
    nodes: [...nodes.values()],
  });
});

const layerNatsResponder = Layer.effectDiscard(
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const environment = yield* ServerEnvironment.ServerEnvironment;
    const environmentId = yield* environment.getEnvironmentId;
    yield* Effect.acquireRelease(
      Effect.sync(() =>
        attachGlobalNatsGatewayResponder({
          environmentId,
          stateDir: config.stateDir,
          getLocalOrigin: () => ({ host: "127.0.0.1", port: config.port }),
        }),
      ),
      (dispose) => Effect.sync(dispose),
    );
  }),
);

const parseNatsProxyRoute = (
  request: HttpServerRequest.HttpServerRequest,
): {
  readonly url: URL;
  readonly targetEnvironmentId: EnvironmentId;
  readonly path: string;
} | null => {
  const url = requestUrl(request);
  if (Option.isNone(url)) return null;
  const match = /^\/api\/mesh\/nats-proxy\/([^/]+)(\/.*)?$/.exec(url.value.pathname);
  if (match === null) return null;
  return {
    url: url.value,
    targetEnvironmentId: EnvironmentId.make(decodeURIComponent(match[1]!)),
    path: match[2] || "/",
  };
};

const makeNatsProxyHandler = Effect.fn("MeshGatewayProxy.natsProxyHandler")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const remoteIp = Option.getOrElse(request.remoteAddress, () => "");
  if (
    remoteIp.length > 0 &&
    remoteIp !== "127.0.0.1" &&
    remoteIp !== "::1" &&
    remoteIp !== "::ffff:127.0.0.1"
  ) {
    return HttpServerResponse.text("Forbidden", { status: 403 });
  }
  if (!HttpMethod.isHttpMethod(request.method)) {
    return HttpServerResponse.text("Method Not Allowed", { status: 405 });
  }
  const route = parseNatsProxyRoute(request);
  if (route === null) return HttpServerResponse.text("Bad Request", { status: 400 });
  const config = yield* ServerConfig.ServerConfig;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const originEnvironmentId = yield* environment.getEnvironmentId;
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(request.headers)) {
    const lower = name.toLowerCase();
    if (
      value === undefined ||
      HOP_BY_HOP_HEADERS.has(lower) ||
      lower === "accept-encoding" ||
      lower === "host"
    ) {
      continue;
    }
    headers[name] = value;
  }
  headers["accept-encoding"] = "identity";
  const assertion = issueGatewayDelegatedAssertion({
    stateDir: config.stateDir,
    originEnvironmentId,
    targetEnvironmentId: route.targetEnvironmentId,
    principalSessionId: "nats-peer-bridge",
    principalSubject: "mesh-peer",
    delegatedScopes: [
      "orchestration:read",
      "orchestration:operate",
      "filesystem:read",
      "filesystem:write",
      "terminal:read",
    ],
  });
  if (assertion !== null) {
    headers[MESH_DELEGATED_ASSERTION_HEADER] = encodeDelegatedAssertionHeader(assertion);
    headers[MESH_GATEWAY_ORIGIN_HEADER] = assertion.payload.originEnvironmentId;
  }
  const bodyStream =
    request.method === "GET" || request.method === "HEAD"
      ? undefined
      : request.stream.pipe(Stream.toAsyncIterable);
  const tunneled = yield* Effect.tryPromise({
    try: () =>
      executeHttpOverNatsTunnel({
        targetEnvironmentId: route.targetEnvironmentId,
        method: request.method,
        pathAndQuery: `${route.path}${route.url.search ?? ""}`,
        headers,
        timeoutMs: 120_000,
        ...(bodyStream === undefined ? {} : { bodyStream }),
      }),
    catch: (cause) => new MeshGatewayTunnelError({ cause }),
  }).pipe(Effect.option);
  if (Option.isNone(tunneled)) {
    return HttpServerResponse.text("Mesh target unavailable", { status: 502 });
  }
  const responseHeaders: Record<string, string> = {};
  for (const [name, value] of Object.entries(tunneled.value.headers)) {
    const lower = name.toLowerCase();
    if (value !== undefined && !HOP_BY_HOP_HEADERS.has(lower) && lower !== "set-cookie") {
      responseHeaders[name] = value;
    }
  }
  const responseStream = Stream.fromAsyncIterable(
    tunneled.value.body,
    (cause) => new MeshGatewayTunnelError({ cause }),
  ).pipe(Stream.ensuring(Effect.sync(tunneled.value.cancel)));
  return HttpServerResponse.stream(responseStream, {
    status: tunneled.value.status,
    headers: responseHeaders,
    ...(responseHeaders["content-type"] === undefined
      ? {}
      : { contentType: responseHeaders["content-type"] }),
  });
});

export const makeLayer = (options?: {
  readonly readNatsStatus?: () => NatsMeshPlane.NatsMeshStatusSnapshot;
}) =>
  Layer.unwrap(
  Effect.gen(function* () {
    const readNatsStatus = options?.readNatsStatus ?? NatsMeshPlane.getNatsMeshStatus;
    const config = yield* ServerConfig.ServerConfig;
    const environment = yield* ServerEnvironment.ServerEnvironment;
    const serverAuth = yield* EnvironmentAuth.EnvironmentAuth;
    const sessions = yield* SessionStore.SessionStore;
    const peerLinks = yield* PeerLinks.PeerLinks;
    const httpClient = yield* HttpClient.HttpClient;
    const replication = yield* Effect.serviceOption(MeshEventReplication.MeshEventReplication);
    const sharedServicesLayer = Layer.mergeAll(
      Layer.succeed(ServerConfig.ServerConfig, config),
      Layer.succeed(ServerEnvironment.ServerEnvironment, environment),
      Layer.succeed(EnvironmentAuth.EnvironmentAuth, serverAuth),
      Layer.succeed(SessionStore.SessionStore, sessions),
      Layer.succeed(PeerLinks.PeerLinks, peerLinks),
      Layer.succeed(HttpClient.HttpClient, httpClient),
      Option.isSome(replication)
        ? Layer.succeed(MeshEventReplication.MeshEventReplication, replication.value)
        : Layer.empty,
    );
    return Layer.mergeAll(
      layerNatsResponder.pipe(Layer.provide(sharedServicesLayer)),
      HttpRouter.add("*", "/api/mesh/nats-proxy/*", makeNatsProxyHandler().pipe(Effect.provide(sharedServicesLayer))),
      HttpRouter.add("*", "/api/mesh/proxy/*", makeGatewayHandler(readNatsStatus).pipe(Effect.provide(sharedServicesLayer))),
      HttpRouter.add("*", "/api/mesh/port-proxy/*", makePortProxyHandler(readNatsStatus).pipe(Effect.provide(sharedServicesLayer))),
      HttpRouter.add("GET", "/ws/env/*", makeRpcGatewayHandler(readNatsStatus).pipe(Effect.provide(sharedServicesLayer))),
      HttpRouter.add("GET", "/api/mesh/gateway/nodes", makeNodesHandler(readNatsStatus).pipe(Effect.provide(sharedServicesLayer))),
    );
  }),
);

export const layer = makeLayer();
