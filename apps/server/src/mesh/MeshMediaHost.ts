// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs/promises";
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
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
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
  parseMediaHopsHeader,
  parseMediaVisitedHeader,
} from "./MeshMediaTransport.ts";

const json = (value: unknown, status = 200) =>
  HttpServerResponse.jsonUnsafe(value, { status });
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
    Effect.mapError((cause) =>
      cause instanceof MeshMediaError
        ? cause
        : new MeshMediaError("internal_error", cause instanceof Error ? cause.message : String(cause)),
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
  const session = yield* environmentAuth
    .authenticateHttpRequest(request)
    .pipe(Effect.result);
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

export const resolveMeshMedia = Effect.fn("MeshMediaHost.resolveMeshMedia")(function* (input: {
  readonly mediaId: MeshMediaId;
  readonly ownerEnvironmentId?: EnvironmentId;
  readonly visitedEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly remainingHops?: number;
  readonly rootDir?: string;
}): Effect.fn.Return<StoredMeshMedia | null> {
  const local = yield* Effect.promise(() =>
    readMeshMedia(input.mediaId, {
      ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
    }),
  ).pipe(Effect.orElseSucceed(() => null));
  if (local) return local;

  const serverEnvOpt = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
  const peerLinksOpt = yield* Effect.serviceOption(PeerLinks.PeerLinks);
  const serverEnv = Option.isSome(serverEnvOpt) ? serverEnvOpt.value : capturedServerEnv;
  const peerLinks = Option.isSome(peerLinksOpt) ? peerLinksOpt.value : capturedPeerLinks;
  if (!serverEnv || !peerLinks) {
    return null;
  }
  const descriptor = yield* serverEnv.getDescriptor;
  const links = yield* peerLinks.list.pipe(Effect.orElseSucceed(() => []));
  const nonExpiredLinks = links.filter((link) => link.status !== "expired");
  const orderedLinks = [
    ...nonExpiredLinks.filter((link) => link.status === "reachable"),
    ...nonExpiredLinks.filter((link) => link.status !== "reachable"),
  ];
  if (orderedLinks.length === 0) return null;

  const resolvedPeers = yield* Effect.forEach(
    orderedLinks,
    (link) =>
      peerLinks.resolve(link.environmentId).pipe(
        Effect.map(
          (resolved): MeshMediaPeerTarget => ({
            environmentId: link.environmentId,
            baseUrl: resolved.url,
            bearerToken: resolved.token,
            reachable: true,
          }),
        ),
        Effect.orElseSucceed(() => null),
      ),
    { concurrency: 6 },
  );
  const peers = resolvedPeers.filter((p): p is MeshMediaPeerTarget => p !== null);
  if (peers.length === 0) return null;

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
    ...(input.remainingHops === undefined ? {} : { remainingHops: input.remainingHops }),
    ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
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
    { ok: false, code: "internal_error", error: error instanceof Error ? error.message : String(error) },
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
    const rawBytesOutcome = yield* readBoundedRequestBytes(request, MAX_JSON_UPLOAD_BYTES).pipe(
      Effect.result,
    );
    if (rawBytesOutcome._tag === "Failure") {
      return mapMediaErrorResponse(rawBytesOutcome.failure);
    }
    const decoded = decodeUnknownJson(new TextDecoder("utf-8").decode(rawBytesOutcome.success));
    if (Option.isNone(decoded)) {
      return json({ ok: false, code: "empty_payload", error: "Invalid JSON upload body." }, 400);
    }
    const body = decoded.value;
    const rec = body && typeof body === "object" ? (body as Record<string, unknown>) : null;
    if (!rec || typeof rec.base64 !== "string") {
      return json({ ok: false, code: "empty_payload", error: "JSON upload requires base64 string." }, 400);
    }
    const ownerRaw = typeof rec.ownerEnvironmentId === "string" ? rec.ownerEnvironmentId.trim() : "";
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
          : new MeshMediaError("internal_error", cause instanceof Error ? cause.message : String(cause)),
    }).pipe(Effect.result);
    if (outcome._tag === "Failure") {
      return mapMediaErrorResponse(outcome.failure);
    }
    const result = outcome.success;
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

  const rawBytesOutcome = yield* readBoundedRequestBytes(request, MESH_MEDIA_MAX_BYTES).pipe(
    Effect.result,
  );
  if (rawBytesOutcome._tag === "Failure") {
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
        : new MeshMediaError("internal_error", cause instanceof Error ? cause.message : String(cause)),
  }).pipe(Effect.result);
  if (outcome._tag === "Failure") {
    return mapMediaErrorResponse(outcome.failure);
  }
  const result = outcome.success;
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
      return HttpServerResponse.empty({ status: 304, headers: commonHeaders });
    }
    if (method === "HEAD") {
      return HttpServerResponse.empty({ status: 200, headers: commonHeaders });
    }
    const bytes = yield* Effect.promise(() => NodeFS.readFile(stored.blobPath)).pipe(
      Effect.orElseSucceed(() => null),
    );
    if (!bytes) {
      return HttpServerResponse.text("Not Found", { status: 404 });
    }
    return HttpServerResponse.uint8Array(new Uint8Array(bytes), {
      status: 200,
      headers: commonHeaders,
    });
});

export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const peerLinks = yield* Effect.serviceOption(PeerLinks.PeerLinks);
    const serverEnv = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
    if (Option.isSome(peerLinks)) capturedPeerLinks = peerLinks.value;
    if (Option.isSome(serverEnv)) capturedServerEnv = serverEnv.value;
    const upload = Option.isSome(serverEnv)
      ? Effect.provideService(handleUpload(), ServerEnvironment.ServerEnvironment, serverEnv.value)
      : handleUpload();
    const downloadWithEnv = Option.isSome(serverEnv)
      ? Effect.provideService(handleDownload(), ServerEnvironment.ServerEnvironment, serverEnv.value)
      : handleDownload();
    const download = Option.isSome(peerLinks)
      ? Effect.provideService(downloadWithEnv, PeerLinks.PeerLinks, peerLinks.value)
      : downloadWithEnv;
    return Layer.mergeAll(
      HttpRouter.add("POST", "/api/mesh/media", upload),
      HttpRouter.add("*", "/api/mesh/media/:mediaId", download),
    );
  }),
);
