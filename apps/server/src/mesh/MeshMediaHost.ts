// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off globalDate:off globalDateInEffect:off
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import {
  EnvironmentId,
  isMeshMediaId,
  MESH_MEDIA_MAX_BYTES,
  type MeshMediaId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { readKnownNodeTrustGuard, resolveTrustedDirectEndpoints } from "./MeshKnownNodeStore.ts";
import {
  ingestMeshMediaBase64,
  ingestMeshMediaBuffer,
  MeshMediaError,
  readMeshMedia,
  type StoredMeshMedia,
} from "./MeshMediaPlane.ts";
import {
  fetchMeshMediaFromPeers,
  MESH_MEDIA_HOPS_HEADER,
  MESH_MEDIA_OWNER_HEADER,
  MESH_MEDIA_VISITED_HEADER,
  type MeshMediaPeerTarget,
  type MeshMediaTransferRecord,
  parseMediaHopsHeader,
  parseMediaVisitedHeader,
  recordMeshMediaTransfer,
} from "./MeshMediaTransport.ts";

const json = (value: unknown, status = 200) => HttpServerResponse.jsonUnsafe(value, { status });
const decodeUnknownJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

const MAX_JSON_UPLOAD_BYTES = Math.ceil((MESH_MEDIA_MAX_BYTES * 4) / 3) + 64 * 1024;

function isDeclaredContentLengthOverLimit(raw: string | undefined, maxBytes: number): boolean {
  const trimmed = raw?.trim() ?? "";
  if (!/^\d+$/.test(trimmed)) return false;
  return BigInt(trimmed) > BigInt(maxBytes);
}

const readBoundedRequestBytes = Effect.fn("MeshMediaHost.readBoundedRequestBytes")(function* (
  request: HttpServerRequest.HttpServerRequest,
  maxBytes: number,
  onAborted?: (bytesRead: number) => void,
) {
  const contentLengthHeader = request.headers["content-length"]?.trim();
  if (isDeclaredContentLengthOverLimit(contentLengthHeader, maxBytes)) {
    return yield* Effect.fail(
      new MeshMediaError(
        "payload_too_large",
        `Request body exceeds maximum allowed size (${contentLengthHeader} > ${maxBytes} bytes).`,
      ),
    );
  }
  const chunks: Array<Uint8Array> = [];
  let total = 0;
  yield* Stream.runForEach(request.stream, (chunk) =>
    Effect.suspend(() => {
      total += chunk.byteLength;
      if (total > maxBytes) {
        return Effect.fail(
          new MeshMediaError(
            "payload_too_large",
            `Request body exceeds maximum allowed size (${total} > ${maxBytes} bytes).`,
          ),
        );
      }
      chunks.push(chunk);
      return Effect.void;
    }),
  ).pipe(
    Effect.onInterrupt(() => Effect.sync(() => onAborted?.(total))),
    Effect.mapError((cause) =>
      cause instanceof MeshMediaError
        ? cause
        : new MeshMediaError(
            "internal_error",
            cause instanceof Error ? cause.message : String(cause),
          ),
    ),
  );
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return merged;
});

function hasValidBridgeToken(request: HttpServerRequest.HttpServerRequest): boolean {
  const expected = process.env.T3_MCP_TURN_BINDING_TOKEN?.trim() || "";
  if (!expected) return false;
  const rawAuth = request.headers["authorization"] ?? "";
  const provided = rawAuth.startsWith("Bearer ")
    ? rawAuth.slice(7).trim()
    : (request.headers["x-t3-turn-binding-token"]?.trim() ?? "");
  if (!provided) return false;
  const providedBuf = Buffer.from(provided, "utf8");
  const expectedBuf = Buffer.from(expected, "utf8");
  return (
    providedBuf.byteLength === expectedBuf.byteLength &&
    NodeCrypto.timingSafeEqual(providedBuf, expectedBuf)
  );
}

const authenticateMediaRequest = Effect.fn("MeshMediaHost.authenticate")(function* (
  request: HttpServerRequest.HttpServerRequest,
  mode: "read" | "write",
) {
  if (hasValidBridgeToken(request)) {
    return { ok: true as const, status: 200 as const };
  }
  const environmentAuth = yield* EnvironmentAuth.EnvironmentAuth;

  // 1. Peer-Link or MCP client bearer auth
  const mcpClient = yield* environmentAuth.authenticateMcpClient(request).pipe(Effect.result);
  if (mcpClient._tag === "Success") {
    if (mode === "write" && mcpClient.success.access === "read-only") {
      return { ok: false as const, status: 403 as const };
    }
    return { ok: true as const, status: 200 as const };
  }

  // 2. Standard browser/desktop session cookie or bearer auth
  const session = yield* environmentAuth.authenticateHttpRequest(request).pipe(Effect.result);
  if (session._tag === "Success") {
    return { ok: true as const, status: 200 as const };
  }

  return { ok: false as const, status: 401 as const };
});

/**
 * Resolves a Mesh media asset from local content-addressed storage, or transparently
 * pulls and caches it across known Peer-Links with loop/hop protection.
 */
let capturedPeerLinks: PeerLinks.PeerLinks["Service"] | null = null;
let capturedServerEnv: ServerEnvironment.ServerEnvironment["Service"] | null = null;
let capturedServerConfig: ServerConfig.ServerConfig["Service"] | null = null;
let openDownloadStreams = 0;

export function getOpenMeshMediaDownloadStreamCount(): number {
  return openDownloadStreams;
}

async function* readBlobChunks(
  blobPath: string,
  onOpen: () => void,
  onChunk: (byteLength: number) => void,
  onFinalize: () => Promise<void>,
): AsyncGenerator<Uint8Array, void, void> {
  const fileHandle = await NodeFSP.open(blobPath, "r");
  onOpen();
  const readable = fileHandle.createReadStream({ autoClose: false });
  try {
    for await (const rawChunk of readable) {
      const bytes =
        rawChunk instanceof Uint8Array ? rawChunk : new Uint8Array(Buffer.from(rawChunk));
      onChunk(bytes.byteLength);
      yield bytes;
    }
  } finally {
    readable.destroy();
    await fileHandle.close().catch(() => undefined);
    await onFinalize();
  }
}

export const resolveMeshMedia = Effect.fn("MeshMediaHost.resolveMeshMedia")(function* (input: {
  readonly mediaId: MeshMediaId;
  readonly ownerEnvironmentId?: EnvironmentId;
  readonly visitedEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly remainingHops?: number;
  readonly rootDir?: string;
  readonly stateDir?: string;
  readonly signal?: AbortSignal;
  readonly fetchImpl?: typeof fetch;
  readonly onTransfer?: (record: MeshMediaTransferRecord) => void;
  readonly peersOverride?: ReadonlyArray<MeshMediaPeerTarget>;
}): Effect.fn.Return<StoredMeshMedia | null> {
  if (input.signal?.aborted) return null;

  const serverEnvOpt = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
  const peerLinksOpt = yield* Effect.serviceOption(PeerLinks.PeerLinks);
  const serverConfigOpt = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const serverEnv = Option.isSome(serverEnvOpt) ? serverEnvOpt.value : capturedServerEnv;
  const peerLinks = Option.isSome(peerLinksOpt) ? peerLinksOpt.value : capturedPeerLinks;
  const serverConfig = Option.isSome(serverConfigOpt)
    ? serverConfigOpt.value
    : capturedServerConfig;
  const stateDir = input.stateDir ?? serverConfig?.stateDir;

  const local = yield* Effect.promise(() =>
    readMeshMedia(input.mediaId, {
      ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
      ...(input.ownerEnvironmentId === undefined
        ? {}
        : { expectedOwnerEnvironmentId: input.ownerEnvironmentId }),
    }),
  ).pipe(Effect.orElseSucceed(() => null));
  if (local) {
    if (serverEnv) {
      const selfDescriptor = yield* serverEnv.getDescriptor.pipe(Effect.orElseSucceed(() => null));
      if (selfDescriptor) {
        const rec: MeshMediaTransferRecord = {
          nodeEnvironmentId: selfDescriptor.environmentId,
          mediaId: input.mediaId,
          direction: "pull",
          route: "local-cache",
          bytesTransferred: 0,
          status: "completed",
          timestamp: Date.now(),
        };
        recordMeshMediaTransfer(rec);
        input.onTransfer?.(rec);
      }
    }
    return local;
  }

  if (!serverEnv) {
    return null;
  }
  const descriptor = yield* serverEnv.getDescriptor;
  const revokedEnvironmentIds =
    stateDir !== undefined
      ? readKnownNodeTrustGuard(stateDir).revokedEnvironmentIds
      : new Set<EnvironmentId>();

  let peers: ReadonlyArray<MeshMediaPeerTarget>;
  if (input.peersOverride !== undefined) {
    peers = input.peersOverride;
  } else {
    if (!peerLinks) {
      return null;
    }
    const links = yield* peerLinks.list.pipe(Effect.orElseSucceed(() => []));
    const nonExpiredLinks = links.filter(
      (link) => link.status !== "expired" && !revokedEnvironmentIds.has(link.environmentId),
    );
    const orderedLinks = [
      ...nonExpiredLinks.filter((link) => link.status === "reachable"),
      ...nonExpiredLinks.filter((link) => link.status !== "reachable"),
    ];
    if (orderedLinks.length === 0) return null;

    const resolvedPeers = yield* Effect.forEach(
      orderedLinks,
      (link) =>
        peerLinks.resolve(link.environmentId).pipe(
          Effect.map((resolved): MeshMediaPeerTarget => {
            const directEndpoints =
              stateDir !== undefined
                ? resolveTrustedDirectEndpoints(stateDir, link.environmentId, {
                    peerLinkUrl: resolved.url,
                  })
                : null;
            const candidateUrls =
              directEndpoints?.status === "ok" && directEndpoints.endpoints.length > 0
                ? directEndpoints.endpoints
                : [resolved.url];
            return {
              environmentId: link.environmentId,
              verifiedBaseUrl: resolved.url,
              baseUrl: candidateUrls[0] ?? resolved.url,
              ...(candidateUrls.length > 1 ? { fallbackBaseUrls: candidateUrls.slice(1) } : {}),
              bearerToken: resolved.token,
              reachable: true,
            };
          }),
          Effect.orElseSucceed(() => null),
        ),
      { concurrency: 6 },
    );
    peers = resolvedPeers.filter((p): p is MeshMediaPeerTarget => p !== null);
    if (peers.length === 0) return null;
  }

  return yield* fetchMeshMediaFromPeers({
    mediaId: input.mediaId,
    ...(input.ownerEnvironmentId === undefined
      ? {}
      : { ownerEnvironmentId: input.ownerEnvironmentId }),
    selfEnvironmentId: descriptor.environmentId,
    peers,
    ...(input.visitedEnvironmentIds === undefined
      ? {}
      : { visitedEnvironmentIds: input.visitedEnvironmentIds }),
    ...(revokedEnvironmentIds.size === 0 ? {} : { revokedEnvironmentIds }),
    ...(input.remainingHops === undefined ? {} : { remainingHops: input.remainingHops }),
    ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
    ...(input.signal === undefined ? {} : { signal: input.signal }),
    ...(input.fetchImpl === undefined ? {} : { fetchImpl: input.fetchImpl }),
    ...(input.onTransfer === undefined ? {} : { onTransfer: input.onTransfer }),
  });
});

function mapMediaErrorResponse(error: unknown) {
  if (error instanceof MeshMediaError) {
    const status =
      error.code === "payload_too_large"
        ? 413
        : error.code === "unsupported_mime" || error.code === "mime_mismatch"
          ? 415
          : error.code === "not_found"
            ? 404
            : 400;
    return json({ ok: false, code: error.code, error: error.message }, status);
  }
  return json(
    {
      ok: false,
      code: "internal_error",
      error: error instanceof Error ? error.message : String(error),
    },
    500,
  );
}

const handleUpload = Effect.fn("MeshMediaHost.upload")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const auth = yield* authenticateMediaRequest(request, "write");
  if (!auth.ok) {
    return HttpServerResponse.empty({ status: auth.status });
  }
  const serverEnv = yield* ServerEnvironment.ServerEnvironment;
  const selfEnvId = (yield* serverEnv.getDescriptor).environmentId;
  const contentType = (request.headers["content-type"] ?? "").toLowerCase();

  if (contentType.includes("application/json")) {
    const rawBytesOutcome = yield* readBoundedRequestBytes(
      request,
      MAX_JSON_UPLOAD_BYTES,
      (bytesRead) =>
        recordMeshMediaTransfer({
          nodeEnvironmentId: selfEnvId,
          direction: "upload",
          route: "http-upload",
          bytesTransferred: bytesRead,
          status: "aborted",
          timestamp: Date.now(),
        }),
    ).pipe(Effect.result);
    if (rawBytesOutcome._tag === "Failure") {
      recordMeshMediaTransfer({
        nodeEnvironmentId: selfEnvId,
        direction: "upload",
        route: "http-upload",
        bytesTransferred: 0,
        status: "failed",
        timestamp: Date.now(),
      });
      return mapMediaErrorResponse(rawBytesOutcome.failure);
    }
    const decoded = decodeUnknownJson(new TextDecoder("utf-8").decode(rawBytesOutcome.success));
    if (Option.isNone(decoded)) {
      return json({ ok: false, code: "empty_payload", error: "Invalid JSON upload body." }, 400);
    }
    const body = decoded.value;
    const rec = body && typeof body === "object" ? (body as Record<string, unknown>) : null;
    if (!rec || typeof rec.base64 !== "string") {
      return json(
        { ok: false, code: "empty_payload", error: "JSON upload requires base64 string." },
        400,
      );
    }
    const ownerRaw =
      typeof rec.ownerEnvironmentId === "string" ? rec.ownerEnvironmentId.trim() : "";
    const outcome = yield* Effect.tryPromise({
      try: () =>
        ingestMeshMediaBase64({
          base64: rec.base64 as string,
          ownerEnvironmentId: ownerRaw ? EnvironmentId.make(ownerRaw) : selfEnvId,
          declaredMimeType: typeof rec.mimeType === "string" ? rec.mimeType : null,
          declaredSha256: typeof rec.declaredSha256 === "string" ? rec.declaredSha256 : null,
          fileName: typeof rec.fileName === "string" ? rec.fileName : null,
          source: typeof rec.source === "string" ? rec.source : "http-json",
        }),
      catch: (cause) =>
        cause instanceof MeshMediaError
          ? cause
          : new MeshMediaError(
              "internal_error",
              cause instanceof Error ? cause.message : String(cause),
            ),
    }).pipe(Effect.result);
    if (outcome._tag === "Failure") {
      recordMeshMediaTransfer({
        nodeEnvironmentId: selfEnvId,
        direction: "upload",
        route: "http-upload",
        bytesTransferred: rawBytesOutcome.success.byteLength,
        status: "failed",
        timestamp: Date.now(),
      });
      return mapMediaErrorResponse(outcome.failure);
    }
    const result = outcome.success;
    recordMeshMediaTransfer({
      nodeEnvironmentId: selfEnvId,
      mediaId: result.descriptor.mediaId,
      direction: "upload",
      route: "http-upload",
      bytesTransferred: result.descriptor.byteLength,
      status: "completed",
      timestamp: Date.now(),
    });
    return json(
      {
        ok: true,
        mediaId: result.descriptor.mediaId,
        ownerEnvironmentId: result.descriptor.ownerEnvironmentId,
        mimeType: result.descriptor.mimeType,
        byteLength: result.descriptor.byteLength,
        ...(result.descriptor.fileName ? { fileName: result.descriptor.fileName } : {}),
        url: result.url,
        deduplicated: result.deduplicated,
      },
      201,
    );
  }

  const rawBytesOutcome = yield* readBoundedRequestBytes(
    request,
    MESH_MEDIA_MAX_BYTES,
    (bytesRead) =>
      recordMeshMediaTransfer({
        nodeEnvironmentId: selfEnvId,
        direction: "upload",
        route: "http-upload",
        bytesTransferred: bytesRead,
        status: "aborted",
        timestamp: Date.now(),
      }),
  ).pipe(Effect.result);
  if (rawBytesOutcome._tag === "Failure") {
    recordMeshMediaTransfer({
      nodeEnvironmentId: selfEnvId,
      direction: "upload",
      route: "http-upload",
      bytesTransferred: 0,
      status: "failed",
      timestamp: Date.now(),
    });
    return mapMediaErrorResponse(rawBytesOutcome.failure);
  }
  const bytes = rawBytesOutcome.success;
  const ownerHeader = request.headers[MESH_MEDIA_OWNER_HEADER]?.trim();
  const outcome = yield* Effect.tryPromise({
    try: () =>
      ingestMeshMediaBuffer({
        bytes,
        ownerEnvironmentId: ownerHeader ? EnvironmentId.make(ownerHeader) : selfEnvId,
        declaredMimeType: contentType || null,
        declaredSha256: request.headers["x-t3-media-sha256"]?.trim() ?? null,
        fileName: request.headers["x-t3-media-filename"]?.trim() ?? null,
        source: request.headers["x-t3-media-source"]?.trim() ?? "http-binary",
      }),
    catch: (cause) =>
      cause instanceof MeshMediaError
        ? cause
        : new MeshMediaError(
            "internal_error",
            cause instanceof Error ? cause.message : String(cause),
          ),
  }).pipe(Effect.result);
  if (outcome._tag === "Failure") {
    recordMeshMediaTransfer({
      nodeEnvironmentId: selfEnvId,
      direction: "upload",
      route: "http-upload",
      bytesTransferred: bytes.byteLength,
      status: "failed",
      timestamp: Date.now(),
    });
    return mapMediaErrorResponse(outcome.failure);
  }
  const result = outcome.success;
  recordMeshMediaTransfer({
    nodeEnvironmentId: selfEnvId,
    mediaId: result.descriptor.mediaId,
    direction: "upload",
    route: "http-upload",
    bytesTransferred: result.descriptor.byteLength,
    status: "completed",
    timestamp: Date.now(),
  });
  return json(
    {
      ok: true,
      mediaId: result.descriptor.mediaId,
      ownerEnvironmentId: result.descriptor.ownerEnvironmentId,
      mimeType: result.descriptor.mimeType,
      byteLength: result.descriptor.byteLength,
      ...(result.descriptor.fileName ? { fileName: result.descriptor.fileName } : {}),
      url: result.url,
      deduplicated: result.deduplicated,
    },
    201,
  );
});

const handleDownload = Effect.fn("MeshMediaHost.download")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const method = request.method;
  if (method !== "GET" && method !== "HEAD") {
    return HttpServerResponse.empty({ status: 405, headers: { allow: "GET, HEAD" } });
  }
  const auth = yield* authenticateMediaRequest(request, "read");
  if (!auth.ok) {
    return HttpServerResponse.empty({ status: auth.status });
  }
  const url = HttpServerRequest.toURL(request);
  if (Option.isNone(url)) {
    return HttpServerResponse.text("Bad Request", { status: 400 });
  }
  const match = /^\/api\/mesh\/media\/([^/]+)$/.exec(url.value.pathname);
  const rawMediaId = match?.[1] ? decodeURIComponent(match[1]) : "";
  if (!isMeshMediaId(rawMediaId)) {
    return json({ ok: false, code: "invalid_media_id", error: "Invalid media ID." }, 400);
  }
  const ownerParam = url.value.searchParams.get("owner")?.trim();
  const visited = parseMediaVisitedHeader(request.headers[MESH_MEDIA_VISITED_HEADER]);
  const remainingHops = parseMediaHopsHeader(request.headers[MESH_MEDIA_HOPS_HEADER]);

  const stored = yield* resolveMeshMedia({
    mediaId: rawMediaId,
    ...(ownerParam ? { ownerEnvironmentId: EnvironmentId.make(ownerParam) } : {}),
    visitedEnvironmentIds: visited,
    remainingHops,
  });
  if (!stored) {
    return HttpServerResponse.text("Not Found", { status: 404 });
  }
  const serverEnvOpt = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
  const serverEnv = Option.isSome(serverEnvOpt) ? serverEnvOpt.value : capturedServerEnv;
  const selfEnvId = serverEnv
    ? (yield* serverEnv.getDescriptor.pipe(Effect.orElseSucceed(() => null)))?.environmentId
    : undefined;
  const requesterPeerId = visited.length > 0 ? visited[visited.length - 1] : undefined;

  const commonHeaders: Record<string, string> = {
    "content-type": stored.descriptor.mimeType,
    "content-length": String(stored.descriptor.byteLength),
    etag: stored.etag,
    "cache-control": "private, max-age=31536000, immutable",
    "x-content-type-options": "nosniff",
    [MESH_MEDIA_OWNER_HEADER]: stored.descriptor.ownerEnvironmentId,
  };
  const ifNoneMatch = request.headers["if-none-match"]?.trim();
  if (ifNoneMatch && (ifNoneMatch === stored.etag || ifNoneMatch === "*")) {
    if (selfEnvId !== undefined) {
      recordMeshMediaTransfer({
        nodeEnvironmentId: selfEnvId,
        ...(requesterPeerId === undefined ? {} : { peerEnvironmentId: requesterPeerId }),
        mediaId: stored.descriptor.mediaId,
        direction: "serve",
        route: "http-not-modified",
        bytesTransferred: 0,
        status: "completed",
        timestamp: Date.now(),
      });
    }
    return HttpServerResponse.empty({ status: 304, headers: commonHeaders });
  }
  if (method === "HEAD") {
    if (selfEnvId !== undefined) {
      recordMeshMediaTransfer({
        nodeEnvironmentId: selfEnvId,
        ...(requesterPeerId === undefined ? {} : { peerEnvironmentId: requesterPeerId }),
        mediaId: stored.descriptor.mediaId,
        direction: "serve",
        route: "http-head",
        bytesTransferred: 0,
        status: "completed",
        timestamp: Date.now(),
      });
    }
    return HttpServerResponse.empty({ status: 200, headers: commonHeaders });
  }
  const blobStat = yield* Effect.promise(() => NodeFSP.stat(stored.blobPath)).pipe(
    Effect.orElseSucceed(() => null),
  );
  if (!blobStat?.isFile()) {
    return HttpServerResponse.text("Not Found", { status: 404 });
  }
  let bytesSent = 0;
  let opened = false;
  let finalized = false;
  const finalizeStream = async () => {
    if (opened) {
      opened = false;
      openDownloadStreams = Math.max(0, openDownloadStreams - 1);
    }
    if (finalized) return;
    finalized = true;
    if (selfEnvId !== undefined) {
      recordMeshMediaTransfer({
        nodeEnvironmentId: selfEnvId,
        ...(requesterPeerId === undefined ? {} : { peerEnvironmentId: requesterPeerId }),
        mediaId: stored.descriptor.mediaId,
        direction: "serve",
        route: "http-download",
        bytesTransferred: bytesSent,
        status: bytesSent === stored.descriptor.byteLength ? "completed" : "aborted",
        timestamp: Date.now(),
      });
    }
  };
  const bodyStream = Stream.fromAsyncIterable(
    readBlobChunks(
      stored.blobPath,
      () => {
        opened = true;
        openDownloadStreams += 1;
      },
      (chunkLen) => {
        bytesSent += chunkLen;
      },
      finalizeStream,
    ),
    (cause) => (cause instanceof Error ? cause : new Error(String(cause))),
  ).pipe(Stream.ensuring(Effect.promise(finalizeStream)));
  return HttpServerResponse.stream(bodyStream, {
    status: 200,
    headers: commonHeaders,
  });
});

export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const peerLinks = yield* Effect.serviceOption(PeerLinks.PeerLinks);
    const serverEnv = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
    const serverConfig = yield* Effect.serviceOption(ServerConfig.ServerConfig);
    if (Option.isSome(peerLinks)) capturedPeerLinks = peerLinks.value;
    if (Option.isSome(serverEnv)) capturedServerEnv = serverEnv.value;
    if (Option.isSome(serverConfig)) capturedServerConfig = serverConfig.value;
    const upload = Option.isSome(serverEnv)
      ? Effect.provideService(handleUpload(), ServerEnvironment.ServerEnvironment, serverEnv.value)
      : handleUpload();
    const downloadWithEnv = Option.isSome(serverEnv)
      ? Effect.provideService(
          handleDownload(),
          ServerEnvironment.ServerEnvironment,
          serverEnv.value,
        )
      : handleDownload();
    const downloadWithPeers = Option.isSome(peerLinks)
      ? Effect.provideService(downloadWithEnv, PeerLinks.PeerLinks, peerLinks.value)
      : downloadWithEnv;
    const download = Option.isSome(serverConfig)
      ? Effect.provideService(downloadWithPeers, ServerConfig.ServerConfig, serverConfig.value)
      : downloadWithPeers;
    return Layer.mergeAll(
      HttpRouter.add("POST", "/api/mesh/media", upload),
      HttpRouter.add("*", "/api/mesh/media/:mediaId", download),
    );
  }),
);
