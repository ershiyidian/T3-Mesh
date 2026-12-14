// @effect-diagnostics-next-line nodeBuiltinImport:off
import * as NodeCrypto from "node:crypto";
import * as Mime from "effect/http/Mime";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  EnvironmentHttpApi,
  MeshDeviceDescriptor,
} from "@t3tools/contracts";
import { isDevProxiedPath } from "@t3tools/shared/devProxy";
import { injectMcpAppCookieBootstrap, injectMcpAppThemeBootstrap } from "@t3tools/shared/mcpApp";
import { FILE_PREVIEW_SCROLL_SCRIPT } from "@t3tools/shared/htmlRender";
import { decodeOtlpTraceRecords } from "@t3tools/shared/observability";
import * as ByteSize from "effect/ByteSize";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import { cast, pipe } from "effect/Function";
import {
  HttpClient,
  HttpClientResponse,
  HttpMiddleware,
  HttpRouter,
  HttpServerResponse,
  HttpServerRequest,
  HttpServerRespondable,
} from "effect/http";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import { OtlpTracer, OtlpSerialization } from "effect/observability";

import * as ServerConfig from "./config.ts";
import {
  configureGeminiPiggybackPersistence,
  popProgressNotes,
  popReturnedSteers,
} from "./mcp/GeminiPiggybackInbox.ts";
import {
  configureMcpActivityPersistence,
  subscribeMcpActivityWithReplay,
} from "./mcp/McpActivityIngress.ts";
import {
  configureNatsMeshPlane,
  getNatsMeshStatus,
  setMeshDeviceReplicationHandler,
  shutdownNatsMeshPlane,
} from "./mesh/NatsMeshPlane.ts";
import * as MeshDevicePlane from "./mesh/MeshDevicePlane.ts";
import * as MeshMediaPlane from "./mesh/MeshMediaPlane.ts";
import * as MeshMediaHost from "./mesh/MeshMediaHost.ts";
import * as MeshProviderRemoteHost from "./mesh/MeshProviderRemoteHost.ts";
import * as GeminiBrokerProxy from "./mesh/GeminiBrokerProxy.ts";
import {
  configureGeminiTurnBindingsPersistence,
  GeminiTurnBindingConflictError,
  registerGeminiTurnBinding,
  unregisterGeminiTurnBinding,
} from "./mcp/GeminiTurnBindings.ts";
import {
  applyIncomingClusterFieldSync,
  getHubClusterFieldSyncState,
  type ClusterFieldSyncState,
} from "./mesh/ClusterConfigSync.ts";
import { ASSET_ROUTE_PREFIX, readMcpAppHtml, resolveAsset } from "./assets/AssetAccess.ts";
import { sourceControlMediaResponse } from "./assets/sourceControlMediaResponse.ts";
import { statMediaFile, streamMediaFile, type OpenMediaFile } from "./assets/MediaFile.ts";
import {
  ATTACHMENT_UPLOAD_ROUTE_PREFIX,
  storeAttachmentUpload,
  validateAttachmentUploadToken,
} from "./assets/AttachmentUpload.ts";
import * as BrowserTraceCollector from "./observability/BrowserTraceCollector.ts";
import * as EnvironmentAuth from "./auth/EnvironmentAuth.ts";
import { traceRelayRequest } from "./cloud/traceRelayRequest.ts";
import {
  annotateEnvironmentRequest,
  failEnvironmentScopeRequired,
  failEnvironmentAuthInvalid,
  failEnvironmentInternal,
} from "./auth/http.ts";
import * as ServerEnvironment from "./environment/ServerEnvironment.ts";
import { WEBHOOK_ROUTE_PREFIX } from "./scheduledTasks/ScheduledTaskService.ts";
import {
  browserApiCorsAllowedHeaders,
  browserApiCorsAllowedMethods,
  DESKTOP_RENDERER_ORIGINS,
  MCP_HTTP_PATH,
} from "./httpCors.ts";
import { requestUrl } from "./requestUrl.ts";

const OTLP_TRACES_PROXY_PATH = "/api/observability/v1/traces";
const LOOPBACK_HOSTNAMES = new Set(["127.0.0.1", "::1", "localhost"]);
const SVG_CONTENT_SECURITY_POLICY = "default-src 'none'; style-src 'unsafe-inline'; sandbox";
// Opaque origin blocks cookies, storage and API access while allowing scripts.
// Agent HTML can open without a click, so disallow blocking modals.
const HTML_CONTENT_SECURITY_POLICY =
  "sandbox allow-scripts allow-forms allow-popups allow-downloads";

// Proxies may strip disposition; force document-capable downloads to octet-stream.
const DOWNLOAD_MIME_TYPE_PATTERN = /^[\w!#$&^.+-]+\/[\w!#$&^.+-]+$/;
const isSafeDownloadMimeType = (mimeType: string): boolean =>
  DOWNLOAD_MIME_TYPE_PATTERN.test(mimeType) &&
  !/(?:^text\/html$|\/xml(?:$|-)|\+xml$)/i.test(mimeType.trim().toLowerCase());
const isSafeInlineMediaMimeType = (mimeType: string): boolean =>
  DOWNLOAD_MIME_TYPE_PATTERN.test(mimeType) && /^(?:audio|video)\//i.test(mimeType);
const isSafeInlineDocumentMimeType = (mimeType: string): boolean =>
  mimeType.toLowerCase() === "application/pdf" || mimeType.toLowerCase() === "text/html";

export function downloadContentDisposition(fileName?: string): string {
  if (fileName === undefined) {
    return "attachment";
  }
  // toWellFormed: encodeURIComponent throws URIError on unpaired surrogates.
  const sanitized = fileName.toWellFormed().replace(/[\p{Cc}"\\]/gu, "_");
  const asciiFallback = sanitized.replace(/[^\u0020-\u007e]/g, "_");
  const needsExtended = asciiFallback !== sanitized;
  const extendedName = encodeURIComponent(sanitized).replace(
    /['()*]/g,
    (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`,
  );
  return `attachment; filename="${asciiFallback}"${
    needsExtended ? `; filename*=UTF-8''${extendedName}` : ""
  }`;
}

export function assetResponseHeaders(
  filePath: string,
  options?: {
    readonly download?: boolean;
    readonly fileName?: string;
    readonly mimeType?: string;
  },
): Record<string, string> {
  const lowerPath = filePath.toLowerCase();
  const inlineMimeType = options?.mimeType?.split(";", 1)[0]?.trim();
  return {
    "Cache-Control": "private, max-age=3600",
    "X-Content-Type-Options": "nosniff",
    ...(options?.download
      ? {
          "Content-Disposition": downloadContentDisposition(options.fileName),
          "Content-Security-Policy": "default-src 'none'; sandbox",
          "Content-Type":
            options.mimeType !== undefined && isSafeDownloadMimeType(options.mimeType)
              ? options.mimeType
              : "application/octet-stream",
        }
      : inlineMimeType !== undefined && isSafeInlineMediaMimeType(inlineMimeType)
        ? { "Content-Type": inlineMimeType }
        : inlineMimeType !== undefined && isSafeInlineDocumentMimeType(inlineMimeType)
          ? {
              "Content-Type":
                inlineMimeType.toLowerCase() === "text/html"
                  ? "text/html; charset=utf-8"
                  : "application/pdf",
              ...(inlineMimeType.toLowerCase() === "text/html"
                ? { "Content-Security-Policy": HTML_CONTENT_SECURITY_POLICY }
                : {}),
            }
          : lowerPath.endsWith(".html") || lowerPath.endsWith(".htm")
            ? {
                "Content-Type": "text/html; charset=utf-8",
                "Content-Security-Policy": HTML_CONTENT_SECURITY_POLICY,
              }
            : {}),
    ...(!options?.download && lowerPath.endsWith(".svg")
      ? { "Content-Security-Policy": SVG_CONTENT_SECURITY_POLICY }
      : {}),
  };
}

function assetByteRange(header: string, size: bigint) {
  const match = /^bytes=(\d*)-(\d*)$/i.exec(header.trim());
  if (!match || (!match[1] && !match[2])) return null;
  const first = match[1] ? BigInt(match[1]) : null;
  const last = match[2] ? BigInt(match[2]) : null;
  if (first !== null && last !== null && last < first) return null;
  if (size === 0n || (first !== null && first >= size) || (first === null && last === 0n)) {
    return { _tag: "Unsatisfiable" as const };
  }
  const start = first ?? (last! >= size ? 0n : size - last!);
  const end = first === null || last === null || last >= size ? size - 1n : last;
  if (!Number.isSafeInteger(Number(start)) || !Number.isSafeInteger(Number(end))) {
    return { _tag: "Unsatisfiable" as const };
  }
  return {
    _tag: "Range" as const,
    offset: start,
    bytesToRead: end - start + 1n,
    contentRange: `bytes ${start}-${end}/${size}`,
  };
}

export const assetFileResponse = Effect.fn("assetFileResponse")(function* (
  asset: {
    readonly path: string;
    readonly download?: boolean;
    readonly fileName?: string;
    readonly mimeType?: string;
    readonly file?: OpenMediaFile;
    readonly renderIntent?: "mcp-app" | "file-preview";
  },
  rangeHeader?: string,
  ifRangeHeader?: string,
  method: "GET" | "HEAD" = "GET",
) {
  const headers = assetResponseHeaders(asset.path, asset);
  if (
    asset.renderIntent === "mcp-app" &&
    !asset.download &&
    headers["Content-Type"] === "text/html; charset=utf-8"
  ) {
    const bytes = yield* readMcpAppHtml(asset.path);
    if (bytes === null) {
      return HttpServerResponse.text("MCP app is too large to preview.", { status: 413 });
    }
    const body = pipe(
      new TextDecoder().decode(bytes),
      injectMcpAppThemeBootstrap,
      injectMcpAppCookieBootstrap,
      (html) => new TextEncoder().encode(html),
    );
    headers["Content-Length"] = String(body.byteLength);
    return method === "HEAD"
      ? HttpServerResponse.empty({ status: 200, headers })
      : HttpServerResponse.uint8Array(body, { headers });
  }
  if (
    asset.renderIntent === "file-preview" &&
    !asset.download &&
    headers["Content-Type"] === "text/html; charset=utf-8"
  ) {
    const bytes = yield* readMcpAppHtml(asset.path);
    // A page too large to buffer is served as is, without scroll restoration.
    if (bytes !== null) {
      const script = new TextEncoder().encode(FILE_PREVIEW_SCROLL_SCRIPT);
      const body = new Uint8Array(bytes.byteLength + script.byteLength);
      body.set(bytes);
      body.set(script, bytes.byteLength);
      headers["Content-Length"] = String(body.byteLength);
      return method === "HEAD"
        ? HttpServerResponse.empty({ status: 200, headers })
        : HttpServerResponse.uint8Array(body, { headers });
    }
  }
  const mediaFile = asset.file;
  const mediaInfo = mediaFile ? yield* statMediaFile(asset.path, mediaFile) : undefined;
  const isMedia = /^(?:audio|video)\//i.test(headers["Content-Type"] ?? "");
  if (isMedia) {
    // Without file identity, validators cannot guarantee byte equality; attachments must also expire with their URL.
    headers["Cache-Control"] = "private, no-store";
  }
  let status = 200;
  let offset = 0n;
  let bytesToRead: bigint | undefined;
  {
    headers["Accept-Ranges"] = "bytes";
    // If-Range requires a matching validator. A full response is safe when we cannot validate it.
    if (method === "GET" && rangeHeader && ifRangeHeader === undefined) {
      const fs = yield* FileSystem.FileSystem;
      const info = mediaInfo ?? (yield* fs.stat(asset.path));
      const range = assetByteRange(rangeHeader, info.size);
      if (range?._tag === "Unsatisfiable") {
        return HttpServerResponse.empty({
          status: 416,
          headers: { ...headers, "Content-Range": `bytes */${info.size}` },
        });
      }
      if (range?._tag === "Range") {
        status = 206;
        offset = range.offset;
        bytesToRead = range.bytesToRead;
        headers["Content-Range"] = range.contentRange;
      }
    }
  }
  if (mediaFile && mediaInfo) {
    const size = bytesToRead ?? mediaInfo.size;
    headers["Content-Type"] ??= Option.getOrElse(
      Mime.getType(asset.path),
      () => "application/octet-stream",
    );
    headers["Content-Length"] = String(size);
    if (!isMedia) {
      headers["Last-Modified"] = mediaInfo.mtime.toUTCString();
      headers.ETag = `W/"${mediaInfo.size.toString(16)}-${mediaInfo.mtimeMs.toString(16)}"`;
    }
    if (method === "HEAD" || size === 0n) {
      return HttpServerResponse.empty({ status, headers });
    }
    const body = streamMediaFile(mediaFile, offset, size);
    if (!body) {
      return HttpServerResponse.text("File is too large to preview.", { status: 413 });
    }
    return HttpServerResponse.stream(body, {
      status,
      headers,
    });
  }
  return yield* HttpServerResponse.file(asset.path, { status, offset, bytesToRead, headers });
});

export const layerHttpCompression = HttpRouter.middleware(HttpMiddleware.compression(), {
  global: true,
});

export const layerBrowserApiCors = Layer.unwrap(
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const path = yield* Path.Path;
    configureGeminiTurnBindingsPersistence(path.join(config.stateDir, "gemini-turn-bindings.json"));
    configureMcpActivityPersistence(path.join(config.stateDir, "mcp-activity-log.ndjson"));
    configureNatsMeshPlane(config.stateDir);
    yield* Effect.addFinalizer(() => Effect.promise(() => shutdownNatsMeshPlane()));
    MeshDevicePlane.configureMeshDevicePlane(config.stateDir);
    MeshMediaPlane.configureMeshMediaPlane(config.stateDir);
    setMeshDeviceReplicationHandler(MeshDevicePlane.applyReplicatedMeshDevice);
    configureGeminiPiggybackPersistence(path.join(config.stateDir, "gemini-piggyback-inbox.json"));

    const devOrigin = config.devUrl?.origin;
    // Credentialed dev requests need explicit Vite/Electron origins; packaged desktop uses the default wildcard.
    const cors = HttpMiddleware.cors({
      ...(devOrigin
        ? {
            allowedOrigins: [devOrigin, ...DESKTOP_RENDERER_ORIGINS, ...config.devAllowedOrigins],
            credentials: true,
          }
        : {}),
      allowedMethods: browserApiCorsAllowedMethods,
      allowedHeaders: browserApiCorsAllowedHeaders,
      maxAge: 600,
    });
    return HttpRouter.middleware(
      (httpEffect) => {
        const withCors = cors(httpEffect);
        return Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) =>
          request.url.split("?", 1)[0] === MCP_HTTP_PATH ? httpEffect : withCors,
        );
      },
      { global: true },
    );
  }),
);

function isLoopbackHostname(hostname: string): boolean {
  const normalizedHostname = hostname
    .trim()
    .toLowerCase()
    .replace(/^\[(.*)\]$/, "$1");
  return LOOPBACK_HOSTNAMES.has(normalizedHostname);
}

function resolveDevRedirectUrl(devUrl: URL, requestUrl: URL): string {
  const redirectUrl = new URL(devUrl.toString());
  redirectUrl.pathname = requestUrl.pathname;
  redirectUrl.search = requestUrl.search;
  redirectUrl.hash = requestUrl.hash;
  return redirectUrl.toString();
}

const authenticateRawRouteWithScope =
  /* Request instrumentation already owns the span; keep this helper in that context. */
  Effect.fnUntraced(function* (
    scope: typeof AuthOrchestrationReadScope | typeof AuthOrchestrationOperateScope,
  ) {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const serverAuth = yield* EnvironmentAuth.EnvironmentAuth;
    const session = yield* serverAuth.authenticateHttpRequest(request).pipe(
      Effect.catchIf(EnvironmentAuth.isServerAuthCredentialError, (error) =>
        failEnvironmentAuthInvalid(
          EnvironmentAuth.serverAuthCredentialReason(error),
          EnvironmentAuth.serverAuthDpopFailureReason(error),
        ),
      ),
      Effect.catchIf(EnvironmentAuth.isServerAuthInternalError, (error) =>
        failEnvironmentInternal("internal_error", error),
      ),
    );
    if (!session.scopes.includes(scope)) {
      return yield* failEnvironmentScopeRequired(scope);
    }
  });

export const layerServerEnvironmentHttpApi = HttpApiBuilder.group(
  EnvironmentHttpApi,
  "metadata",
  Effect.fnUntraced(function* (handlers) {
    const serverEnvironment = yield* ServerEnvironment.ServerEnvironment;
    return handlers.handle(
      "descriptor",
      Effect.fn("environment.metadata.descriptor")(function* (args) {
        yield* annotateEnvironmentRequest(args.endpoint.name);
        return yield* serverEnvironment.getDescriptor;
      }, traceRelayRequest),
    );
  }),
);

class DecodeOtlpTraceRecordsError extends Schema.TaggedError<DecodeOtlpTraceRecordsError>()(
  "DecodeOtlpTraceRecordsError",
  { cause: Schema.Defect() },
) {}

class GeminiTurnBindingRequestError extends Schema.TaggedError<GeminiTurnBindingRequestError>()(
  "GeminiTurnBindingRequestError",
  { cause: Schema.Defect() },
) {}

// Tracing once-per-second renderer exports would create more spans than it forwards.
export const layerOtlpTracesProxyRoute = HttpRouter.add(
  "POST",
  OTLP_TRACES_PROXY_PATH,
  Effect.gen(function* () {
    yield* authenticateRawRouteWithScope(AuthOrchestrationOperateScope);
    const request = yield* HttpServerRequest.HttpServerRequest;
    const config = yield* ServerConfig.ServerConfig;
    const otlpTracesUrl = config.otlpTracesUrl;
    const otlpHeaders = config.otlpTracesExport.headers;
    const browserTraceCollector = yield* BrowserTraceCollector.BrowserTraceCollector;
    const httpClient = yield* HttpClient.HttpClient;
    const serialization = yield* OtlpSerialization.OtlpSerialization;
    const bodyJson = cast<unknown, OtlpTracer.TraceData>(yield* request.json);

    yield* Effect.try({
      try: () => decodeOtlpTraceRecords(bodyJson),
      catch: (cause) => new DecodeOtlpTraceRecordsError({ cause }),
    }).pipe(
      Effect.flatMap((records) => browserTraceCollector.record(records)),
      Effect.catch((cause) => Effect.logWarning("Failed to decode browser OTLP traces", { cause })),
    );

    if (otlpTracesUrl === undefined) {
      return HttpServerResponse.empty({ status: 204 });
    }

    return yield* httpClient
      .post(otlpTracesUrl, {
        body: serialization.traces(bodyJson),
        headers: otlpHeaders,
      })
      .pipe(
        Effect.flatMap(HttpClientResponse.filterStatusOk),
        Effect.as(HttpServerResponse.empty({ status: 204 })),
        Effect.tapError((cause) =>
          Effect.logWarning("Failed to export browser OTLP traces", {
            cause,
            otlpTracesUrl,
          }),
        ),
        Effect.orElseSucceed(() =>
          HttpServerResponse.text("Trace export failed.", { status: 502 }),
        ),
      );
  }).pipe(
    Effect.catchTags({
      EnvironmentAuthInvalidError: HttpServerRespondable.toResponse,
      EnvironmentInternalError: HttpServerRespondable.toResponse,
      EnvironmentScopeRequiredError: HttpServerRespondable.toResponse,
    }),
    Effect.withTracerEnabled(false),
  ),
);

const requestPath = (request: HttpServerRequest.HttpServerRequest) => {
  const queryIndex = request.url.indexOf("?");
  return queryIndex === -1 ? request.url : request.url.slice(0, queryIndex);
};

// Signed URLs carry bearer tokens in the path, which URL param redaction cannot reach.
const isSignedUrlRequest = (request: HttpServerRequest.HttpServerRequest) => {
  const path = requestPath(request);
  return (
    path.startsWith(`${WEBHOOK_ROUTE_PREFIX}/`) ||
    path.startsWith(`${ASSET_ROUTE_PREFIX}/`) ||
    path.startsWith(`${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/`)
  );
};

// HttpRouter.serve builds routes privately; provide the server-wide TracerDisabledWhen to the served layer.
const layerUntracedRequests = Layer.succeed(HttpMiddleware.TracerDisabledWhen)(
  (request) => requestPath(request) === OTLP_TRACES_PROXY_PATH || isSignedUrlRequest(request),
);

export const layerUnloggedSignedRequests = HttpRouter.middleware(
  (httpEffect) =>
    Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) =>
      isSignedUrlRequest(request) ? HttpMiddleware.withLoggerDisabled(httpEffect) : httpEffect,
    ),
  { global: true },
);

export const withUntracedRequests = Layer.provide(layerUntracedRequests);

// Request spans otherwise parent to the server's lifetime span, so every request shares one trace id.
export const withRootRequestSpans = <A, E, R>(layer: Layer.Layer<A, E, R>) =>
  Layer.fromBuild((memoMap, scope) =>
    Layer.buildWithMemoMap(layer, memoMap, scope).pipe(
      // ParentSpan is optional to every reader, so removing it leaves R satisfied.
      Effect.updateContext(
        (context: Context.Context<R>) =>
          Context.omit(Tracer.ParentSpan)(context) as Context.Context<R>,
      ),
    ),
  );

export const layerAssetRoute = HttpRouter.add(
  "GET",
  `${ASSET_ROUTE_PREFIX}/*`,
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const url = requestUrl(request);
    if (Option.isNone(url)) {
      return HttpServerResponse.text("Bad Request", { status: 400 });
    }

    const suffix = url.value.pathname.slice(`${ASSET_ROUTE_PREFIX}/`.length);
    const separatorIndex = suffix.indexOf("/");
    if (separatorIndex <= 0) {
      return HttpServerResponse.text("Not Found", { status: 404 });
    }

    const asset = yield* resolveAsset(
      suffix.slice(0, separatorIndex),
      suffix.slice(separatorIndex + 1),
    );
    if (!asset) {
      return HttpServerResponse.text("Not Found", { status: 404 });
    }
    if (asset.kind === "bytes") {
      return HttpServerResponse.uint8Array(asset.bytes, {
        contentType: asset.mimeType,
        headers: { "cache-control": "private, max-age=3600", "x-content-type-options": "nosniff" },
      });
    }
    if (asset.kind === "source-control-media") {
      return yield* sourceControlMediaResponse(asset, request.headers).pipe(
        Effect.tapError((cause) =>
          // The URL can carry a token in its query string, and the error keeps the request it
          // failed on; the host and the failure kind are enough to diagnose.
          Effect.logWarning("Failed to fetch source control media.", {
            host: URL.canParse(asset.url) ? new URL(asset.url).host : undefined,
            reason: cause.reason._tag,
          }),
        ),
        Effect.orElseSucceed(() =>
          HttpServerResponse.empty({
            status: 502,
            headers: { "cache-control": "private, no-store", "x-content-type-options": "nosniff" },
          }),
        ),
      );
    }
    return yield* assetFileResponse(
      asset,
      request.method === "GET" ? request.headers.range : undefined,
      request.headers["if-range"],
      request.method === "HEAD" ? "HEAD" : "GET",
    ).pipe(
      Effect.orElseSucceed(() => HttpServerResponse.text("Internal Server Error", { status: 500 })),
    );
  }),
);

export const layerAttachmentUploadRoute = HttpRouter.add(
  "POST",
  `${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/*`,
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const url = requestUrl(request);
    if (Option.isNone(url)) {
      return HttpServerResponse.text("Bad Request", { status: 400 });
    }

    const token = url.value.pathname.slice(`${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/`.length);
    if (!token) {
      return HttpServerResponse.text("Not Found", { status: 404 });
    }
    const claims = yield* validateAttachmentUploadToken(token);
    if (!claims) {
      return HttpServerResponse.text("Not Found", { status: 404 });
    }

    const contentLengthHeader = request.headers["content-length"];
    if (
      contentLengthHeader !== undefined &&
      (!Number.isInteger(Number(contentLengthHeader)) ||
        Number(contentLengthHeader) !== claims.sizeBytes)
    ) {
      return HttpServerResponse.text("Content-Length must match the upload size.", {
        status: 400,
      });
    }

    // Keep the request stream in the route scope until the response is sent.
    const bodyPull = yield* Stream.toPull(request.stream);
    const stored = yield* storeAttachmentUpload(claims, Stream.fromPull(Effect.succeed(bodyPull)));
    return stored.ok
      ? HttpServerResponse.empty({ status: 204 })
      : HttpServerResponse.text(stored.detail, { status: stored.status });
  }),
);

const decodeBuildManifest = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Record(
      Schema.String,
      Schema.Struct({
        file: Schema.String,
        css: Schema.optional(Schema.Array(Schema.String)),
        assets: Schema.optional(Schema.Array(Schema.String)),
      }),
    ),
  ),
);

const loadImmutableBuildAssets = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const staticDir =
    config.staticDir ?? (config.devUrl ? yield* ServerConfig.resolveStaticDir() : undefined);
  if (!staticDir) return new Set<string>();
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  return yield* fileSystem.readFileString(path.join(staticDir, ".vite", "manifest.json")).pipe(
    Effect.flatMap(decodeBuildManifest),
    Effect.map(
      (manifest) =>
        new Set(
          Object.values(manifest).flatMap((entry) => [
            entry.file,
            ...(entry.css ?? []),
            ...(entry.assets ?? []),
          ]),
        ),
    ),
    Effect.orElseSucceed(() => new Set<string>()),
  );
});

const openStaticFile = Effect.fn("openStaticFile")(function* (filePath: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const pathInfo = yield* fileSystem.stat(filePath).pipe(Effect.orElseSucceed(() => null));
  if (pathInfo?.type !== "File") return null;
  const file = yield* fileSystem.open(filePath, { flag: "r" }).pipe(
    Effect.catchTags({
      PlatformError: (error) =>
        error.reason._tag === "NotFound" ? Effect.succeed(null) : Effect.fail(error),
    }),
  );
  // Electron asar can stat and read files even when opening a handle returns NotFound.
  // Refresh path metadata because the file may have been replaced since the first stat.
  const info = yield* file === null ? fileSystem.stat(filePath) : file.stat;
  return info.type === "File" ? { file, info } : null;
});

const streamStaticFile = (file: FileSystem.File, size: bigint) =>
  Stream.unfold(
    0n,
    Effect.fnUntraced(function* (offset: bigint) {
      if (offset >= size) return;
      const remaining = size - offset;
      const bytes = yield* file.readAlloc(Number(remaining < 65_536n ? remaining : 65_536n));
      if (Option.isNone(bytes)) return;
      return [bytes.value, offset + BigInt(bytes.value.byteLength)] as const;
    }),
  );

// The app can approve agents and start threads in one click, so no other site may frame it.
const SPA_FRAME_HEADERS = {
  "Content-Security-Policy": "frame-ancestors 'none'",
  "X-Frame-Options": "DENY",
};

const handleStaticAndDevRequest = Effect.fn("handleStaticAndDevRequest")(
  function* (immutableBuildAssets: ReadonlySet<string>) {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const url = requestUrl(request);

    if (Option.isNone(url)) {
      return HttpServerResponse.text("Bad Request", { status: 400 });
    }

    if (url.value.pathname.startsWith("/api/mesh/")) {
      const response = yield* handleMeshDeviceRequest();
      if (response !== null) return response;
    }

    if (url.value.pathname === "/api/gemini-piggyback") {
      yield* authenticateMcpGatewayBridgeRequest(AuthOrchestrationReadScope);
      const threadId = url.value.searchParams.get("threadId") ?? "";
      if (!threadId) {
        return HttpServerResponse.jsonUnsafe({ returnedSteers: [], progressNotes: [] });
      }
      return HttpServerResponse.jsonUnsafe({
        returnedSteers: popReturnedSteers(threadId),
        progressNotes: popProgressNotes(threadId),
      });
    }

    if (url.value.pathname === "/api/mcp/activity-stream") {
      yield* authenticateMcpGatewayBridgeRequest(AuthOrchestrationReadScope);
      const filterClientLabel = url.value.searchParams.get("clientLabel")?.trim() || null;
      const filterTaskId = url.value.searchParams.get("taskId")?.trim() || null;
      const strictTaskId = url.value.searchParams.get("strictTaskId") === "1";
      const filterWorkspace = url.value.searchParams.get("workspace")?.trim() || null;
      const lastEventIdHeader = request.headers["last-event-id"];
      const rawCursor =
        (typeof lastEventIdHeader === "string" ? lastEventIdHeader.trim() : "") ||
        (url.value.searchParams.get("afterSeq")?.trim() ?? "");
      const parsedCursor = /^\d+$/.test(rawCursor) ? Number(rawCursor) : Number.NaN;
      // When a client connects with Last-Event-ID / afterSeq, replay persisted events after that seq.
      // Even on a fresh task-scoped connection (filterTaskId set), replay from 0 so tools started
      // slightly before SSE connected are never missed.
      const afterSeq =
        Number.isSafeInteger(parsedCursor) && parsedCursor >= 0
          ? parsedCursor
          : filterTaskId
            ? 0
            : null;
      const encoder = new TextEncoder();
      const sseStream = Stream.callback<Uint8Array>((queue) =>
        Effect.gen(function* () {
          Queue.offerUnsafe(queue, encoder.encode(": connected\n\n"));
          const unsubscribe = subscribeMcpActivityWithReplay(
            {
              afterSeq,
              filter: {
                clientLabel: filterClientLabel,
                taskId: filterTaskId,
                strictTaskId,
                workspace: filterWorkspace,
              },
            },
            (event) => {
              Queue.offerUnsafe(
                queue,
                encoder.encode(`id: ${event.seq}\ndata: ${JSON.stringify(event)}\n\n`),
              );
            },
          );
          yield* Effect.addFinalizer(() => Effect.sync(unsubscribe));
          yield* Effect.forkScoped(
            Effect.forever(
              Effect.sleep("15 seconds").pipe(
                Effect.andThen(
                  Effect.sync(() => {
                    Queue.offerUnsafe(queue, encoder.encode(": keepalive\n\n"));
                  }),
                ),
              ),
            ),
          );
        }),
      );
      return HttpServerResponse.stream(sseStream, {
        headers: {
          "Content-Type": "text/event-stream; charset=utf-8",
          "Cache-Control": "no-cache, no-transform",
          Connection: "keep-alive",
        },
      });
    }

    const config = yield* ServerConfig.ServerConfig;
    if (config.devUrl && isDevProxiedPath(url.value.pathname)) {
      return HttpServerResponse.text("Not Found", { status: 404 });
    }

    if (config.devUrl && isLoopbackHostname(url.value.hostname)) {
      return HttpServerResponse.redirect(resolveDevRedirectUrl(config.devUrl, url.value), {
        status: 302,
      });
    }

    const staticDir =
      config.staticDir ?? (config.devUrl ? yield* ServerConfig.resolveStaticDir() : undefined);
    if (!staticDir && config.devUrl) {
      // `vp run dev --share --built` prints the pairing URL before its first
      // web build lands in apps/web/dist. Reload until it does.
      return HttpServerResponse.text(
        '<!doctype html><meta http-equiv="refresh" content="2"><p>Waiting for the first web build. This page reloads by itself.</p>',
        { status: 503, contentType: "text/html", headers: { "Retry-After": "2" } },
      );
    }
    if (!staticDir) {
      return HttpServerResponse.text("No static directory configured and no dev URL set.", {
        status: 503,
      });
    }

    const path = yield* Path.Path;
    const staticRoot = path.resolve(staticDir);
    const staticRequestPath = url.value.pathname === "/" ? "/index.html" : url.value.pathname;
    const rawStaticRelativePath = staticRequestPath.replace(/^[/\\]+/, "");
    const hasRawLeadingParentSegment = rawStaticRelativePath.startsWith("..");
    const staticRelativePath = path.normalize(rawStaticRelativePath).replace(/^[/\\]+/, "");
    const hasPathTraversalSegment = staticRelativePath.startsWith("..");
    if (
      staticRelativePath.length === 0 ||
      hasRawLeadingParentSegment ||
      hasPathTraversalSegment ||
      staticRelativePath.includes("\0")
    ) {
      return HttpServerResponse.text("Invalid static file path", { status: 400 });
    }

    const isWithinStaticRoot = (candidate: string) =>
      candidate === staticRoot ||
      candidate.startsWith(staticRoot.endsWith(path.sep) ? staticRoot : `${staticRoot}${path.sep}`);

    let filePath = path.resolve(staticRoot, staticRelativePath);
    if (!isWithinStaticRoot(filePath)) {
      return HttpServerResponse.text("Invalid static file path", { status: 400 });
    }

    const ext = path.extname(filePath);
    if (!ext) {
      filePath = path.resolve(filePath, "index.html");
      if (!isWithinStaticRoot(filePath)) {
        return HttpServerResponse.text("Invalid static file path", { status: 400 });
      }
    }

    let opened = yield* openStaticFile(filePath);
    if (!opened) {
      filePath = path.resolve(staticRoot, "index.html");
      opened = yield* openStaticFile(filePath);
      if (!opened) {
        return HttpServerResponse.text("Not Found", { status: 404 });
      }
    }
    const fileInfo = opened.info;
    const mimeType = Option.getOrElse(Mime.getType(filePath), () => "application/octet-stream");
    const isHtml = mimeType === "text/html";

    // A hash-like name is not enough: custom static files can use the same naming pattern.
    const relativePath = path.relative(staticRoot, filePath).replaceAll("\\", "/");
    const immutable =
      !isHtml &&
      /^assets\/.+-[\w-]{8}\.[^/]+$/.test(relativePath) &&
      immutableBuildAssets.has(relativePath);
    const cacheControl = immutable ? "public, max-age=31536000, immutable" : "no-cache";
    const validators = (info: FileSystem.File.Info) => {
      // Deployments can preserve HTML size and mtime while changing its bundle URLs.
      const modifiedAt = isHtml ? undefined : Option.getOrUndefined(info.mtime);
      return modifiedAt
        ? {
            ETag: `W/"${info.size.toString(16)}-${modifiedAt.getTime().toString(16)}"`,
            "Last-Modified": modifiedAt.toUTCString(),
          }
        : {};
    };
    const headers: Record<string, string> = {
      "Cache-Control": cacheControl,
      ...(isHtml ? SPA_FRAME_HEADERS : {}),
      ...validators(fileInfo),
    };
    const etag = headers.ETag;
    const lastModified = headers["Last-Modified"];

    // If-None-Match precedes dates and uses weak GET/HEAD comparison even across compression.
    const ifNoneMatch = request.headers["if-none-match"];
    const ifModifiedSince = request.headers["if-modified-since"];
    const unchanged =
      ifNoneMatch !== undefined
        ? ifNoneMatch.split(",").some((value) => {
            const candidate = value.trim();
            return (
              candidate === "*" ||
              (etag !== undefined && candidate.replace(/^W\//i, "") === etag.slice(2))
            );
          })
        : ifModifiedSince !== undefined &&
          lastModified !== undefined &&
          Date.parse(lastModified) <= Date.parse(ifModifiedSince);
    if (!isHtml && unchanged) {
      return HttpServerResponse.empty({
        status: 304,
        headers: { ...headers, Vary: "Accept-Encoding" },
      });
    }

    const contentType = isHtml ? "text/html; charset=utf-8" : mimeType;
    if (opened.file === null && request.method !== "HEAD") {
      const fileSystem = yield* FileSystem.FileSystem;
      // Complete fallback reads before success headers; stream errors arrive too late for a 500.
      const bytes = yield* fileSystem.readFile(filePath);
      const info = yield* fileSystem.stat(filePath);
      return HttpServerResponse.uint8Array(bytes, {
        headers: {
          "Cache-Control": cacheControl,
          ...(isHtml ? SPA_FRAME_HEADERS : {}),
          ...validators({ ...info, size: ByteSize.bytes(bytes.byteLength) }),
        },
        contentType,
      });
    }
    // The request scope closes the handle for GET, HEAD, 304, errors, and cancellation.
    // HEAD still passes through compression, which selects headers without reading the stream.
    return HttpServerResponse.stream(
      opened.file === null ? Stream.empty : streamStaticFile(opened.file, fileInfo.size),
      {
        headers,
        contentType,
        contentLength: Number(fileInfo.size),
      },
    );
  },
  Effect.catchTags({
    PlatformError: () =>
      Effect.succeed(HttpServerResponse.text("Internal Server Error", { status: 500 })),
  }),
);

const isDirectLoopbackRequest = (request: HttpServerRequest.HttpServerRequest): boolean => {
  const remoteAddr = Option.getOrUndefined(request.remoteAddress) ?? "";
  const isLoopbackIp =
    remoteAddr === "127.0.0.1" || remoteAddr === "::1" || remoteAddr === "::ffff:127.0.0.1";
  if (!isLoopbackIp) return false;
  // Tailscale Funnel / reverse proxies terminate TLS locally and forward to 127.0.0.1 with
  // forwarding headers; never treat proxied public requests as trusted loopback.
  const proxyHeaders = [
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
    "forwarded",
    "tailscale-user-login",
    "cf-connecting-ip",
  ] as const;
  return !proxyHeaders.some((header) => {
    const value = request.headers[header];
    return typeof value === "string" && value.trim().length > 0;
  });
};

const handleMeshDeviceRequest = Effect.fn("http.handleMeshDeviceRequest")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const url = HttpServerRequest.toURL(request);
  if (Option.isNone(url)) return HttpServerResponse.text("Bad Request", { status: 400 });
  const path = url.value.pathname;
  const requestDeviceId = path.match(/^\/api\/mesh\/devices\/([^/]+)/)?.[1];
  const deviceId = requestDeviceId ? decodeURIComponent(requestDeviceId) : "";
  const rawToken = request.headers["x-t3-device-token"];
  const authorization = request.headers.authorization;
  const deviceToken =
    typeof rawToken === "string"
      ? rawToken.trim()
      : typeof authorization === "string" && authorization.startsWith("Bearer ")
        ? authorization.slice(7).trim()
        : "";
  const isDeviceAuthed = (id: string) => MeshDevicePlane.authenticateDevice(id, deviceToken);
  const authenticateManager = Effect.fnUntraced(function* (
    scope: typeof AuthOrchestrationReadScope | typeof AuthOrchestrationOperateScope,
    allowDevice = false,
  ) {
    if (isDirectLoopbackRequest(request)) return;
    if (allowDevice && MeshDevicePlane.authenticateAnyDevice(deviceToken)) return;
    const serverAuth = yield* Effect.serviceOption(EnvironmentAuth.EnvironmentAuth);
    if (Option.isNone(serverAuth)) return yield* failEnvironmentAuthInvalid("missing_credential");
    const session = yield* serverAuth.value.authenticateHttpRequest(request).pipe(
      Effect.catchIf(EnvironmentAuth.isServerAuthCredentialError, (error) =>
        failEnvironmentAuthInvalid(
          EnvironmentAuth.serverAuthCredentialReason(error),
          EnvironmentAuth.serverAuthDpopFailureReason(error),
        ),
      ),
      Effect.catchIf(EnvironmentAuth.isServerAuthInternalError, (error) =>
        failEnvironmentInternal("internal_error", error),
      ),
    );
    if (!session.scopes.includes(scope)) return yield* failEnvironmentScopeRequired(scope);
  });
  const json = (payload: unknown, status = 200) =>
    HttpServerResponse.jsonUnsafe(payload, { status });
  class DeviceRouteFailure extends Schema.TaggedError<DeviceRouteFailure>()("DeviceRouteFailure", {
    cause: Schema.Defect(),
  }) {}
  const run = <A>(effect: Promise<A>) =>
    Effect.tryPromise({
      try: () => effect,
      catch: (cause) => new DeviceRouteFailure({ cause }),
    }).pipe(
      Effect.map((value) => json(value)),
      Effect.orElseSucceed(() => json({ ok: false, error: "Device operation failed" }, 400)),
    );
  if (path === "/api/mesh/bootstrap" && request.method === "GET") {
    yield* authenticateManager(AuthOrchestrationReadScope, true);
    const environment = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
    const descriptor = Option.isSome(environment)
      ? yield* environment.value.getDescriptor
      : { environmentId: "local", label: "local" };
    const gateways = MeshDevicePlane.getBootstrapGateways(
      descriptor.environmentId,
      descriptor.label,
      url.value.origin,
      getNatsMeshStatus().connected
        ? new Set(getNatsMeshStatus().onlineNodes.map((node) => node.nodeId))
        : undefined,
    );
    return json({ ok: true, gatewayEnvironmentId: descriptor.environmentId, gateways });
  }
  if (path === "/api/mesh/devices/register" && request.method === "POST") {
    const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
    const rec = body && typeof body === "object" ? (body as Record<string, unknown>) : {};
    const authedOnlyByDeviceToken =
      !isDirectLoopbackRequest(request) &&
      typeof rec.deviceId === "string" &&
      isDeviceAuthed(rec.deviceId);
    if (
      !isDirectLoopbackRequest(request) &&
      !authedOnlyByDeviceToken
    )
      yield* authenticateManager(AuthOrchestrationOperateScope);
    if (typeof rec.label !== "string" || (rec.platform !== "android" && rec.platform !== "ios")) {
      return json({ ok: false, error: "label and a valid platform are required" }, 400);
    }
    const environment = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
    const descriptor = Option.isSome(environment)
      ? yield* environment.value.getDescriptor
      : { environmentId: "local", label: "local" };
    const registered = yield* Effect.tryPromise({
      try: () =>
        MeshDevicePlane.registerDevice({
          label: rec.label as string,
          platform: rec.platform as "android" | "ios",
          ...(typeof rec.deviceId === "string" ? { deviceId: rec.deviceId } : {}),
          ...(typeof rec.model === "string" ? { model: rec.model } : {}),
          ...(typeof rec.osVersion === "string" ? { osVersion: rec.osVersion } : {}),
          ...(typeof rec.appVersion === "string" ? { appVersion: rec.appVersion } : {}),
          ...(Array.isArray(rec.capabilities)
            ? { capabilities: rec.capabilities as MeshDeviceDescriptor["capabilities"] }
            : {}),
          ...(Array.isArray(rec.grantedScopes)
            ? { grantedScopes: rec.grantedScopes as MeshDeviceDescriptor["grantedScopes"] }
            : {}),
          ...(rec.pushChannel && typeof rec.pushChannel === "object"
            ? { pushChannel: rec.pushChannel as NonNullable<MeshDeviceDescriptor["pushChannel"]> }
            : {}),
        }, { allowScopeExpansion: !authedOnlyByDeviceToken }),
      catch: (cause) => new DeviceRouteFailure({ cause }),
    }).pipe(Effect.result);
    if (Result.isFailure(registered))
      return json({ ok: false, error: String(registered.failure) }, 400);
    return json({
      ok: true,
      ...registered.success,
      gateways: MeshDevicePlane.getBootstrapGateways(
        descriptor.environmentId,
        descriptor.label,
        url.value.origin,
        getNatsMeshStatus().connected
          ? new Set(getNatsMeshStatus().onlineNodes.map((node) => node.nodeId))
          : undefined,
      ),
    });
  }
  if (path === "/api/mesh/devices" && request.method === "GET") {
    yield* authenticateManager(AuthOrchestrationReadScope);
    return json({ ok: true, devices: MeshDevicePlane.listDevices() });
  }
  if (!deviceId) return null;
  if (path === `/api/mesh/devices/${requestDeviceId}/revoke` && request.method === "POST") {
    yield* authenticateManager(AuthOrchestrationOperateScope);
    return yield* run(
      MeshDevicePlane.revokeDevice(deviceId).then((revoked) => ({ ok: true, revoked })),
    );
  }
  if (!isDeviceAuthed(deviceId)) return json({ ok: false, error: "Invalid device token" }, 401);
  if (path === `/api/mesh/devices/${requestDeviceId}/heartbeat` && request.method === "POST") {
    const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
    const rec = body && typeof body === "object" ? (body as Record<string, unknown>) : {};
    return yield* run(
      MeshDevicePlane.heartbeatDevice(deviceId, {
        ...(typeof rec.label === "string" ? { label: rec.label } : {}),
        ...(typeof rec.model === "string" ? { model: rec.model } : {}),
        ...(typeof rec.osVersion === "string" ? { osVersion: rec.osVersion } : {}),
        ...(typeof rec.appVersion === "string" ? { appVersion: rec.appVersion } : {}),
        ...(Array.isArray(rec.capabilities)
          ? { capabilities: rec.capabilities as MeshDeviceDescriptor["capabilities"] }
          : {}),
        ...(Array.isArray(rec.grantedScopes)
          ? { grantedScopes: rec.grantedScopes as MeshDeviceDescriptor["grantedScopes"] }
          : {}),
        ...(rec.pushChannel && typeof rec.pushChannel === "object"
          ? { pushChannel: rec.pushChannel as NonNullable<MeshDeviceDescriptor["pushChannel"]> }
          : {}),
      }).then(async (heartbeat) => {
        const device =
          rec.presence === "asleep-pushable" || rec.presence === "offline"
            ? await MeshDevicePlane.setDeviceAsleep(deviceId)
            : heartbeat;
        return { ok: true, device, pendingCommands: MeshDevicePlane.pendingCommands(deviceId) };
      }),
    );
  }
  if (
    path === `/api/mesh/devices/${requestDeviceId}/commands/pending` &&
    request.method === "GET"
  ) {
    return json({ ok: true, commands: MeshDevicePlane.pendingCommands(deviceId) });
  }
  if (path === `/api/mesh/devices/${requestDeviceId}/stream` && request.method === "GET") {
    const nowOnline = yield* Effect.tryPromise({
      try: () => MeshDevicePlane.heartbeatDevice(deviceId, {}),
      catch: (cause) => new DeviceRouteFailure({ cause }),
    }).pipe(Effect.result);
    if (Result.isFailure(nowOnline))
      return json({ ok: false, error: String(nowOnline.failure) }, 401);
    const encoder = new TextEncoder();
    const stream = Stream.callback<Uint8Array>((queue) =>
      Effect.gen(function* () {
        Queue.offerUnsafe(queue, encoder.encode(": connected\n\n"));
        const push = (event: string, value: unknown) =>
          Queue.offerUnsafe(
            queue,
            encoder.encode(`event: ${event}\ndata: ${JSON.stringify(value)}\n\n`),
          );
        const unsubscribe = MeshDevicePlane.subscribeCommands(deviceId, (command) => {
          push("command", command);
          void MeshDevicePlane.markCommandDispatched(deviceId, command.commandId);
        });
        const unsubscribeRevocation = MeshDevicePlane.subscribeDeviceRevocation(deviceId, () => {
          Queue.endUnsafe(queue);
        });
        const unsubscribeDisconnect = MeshDevicePlane.subscribeDeviceDisconnect(deviceId, () => {
          Queue.endUnsafe(queue);
        });
        yield* Effect.addFinalizer(() =>
          Effect.promise(() => {
            unsubscribe();
            unsubscribeRevocation();
            unsubscribeDisconnect();
            return MeshDevicePlane.setDeviceAsleep(deviceId);
          }).pipe(Effect.ignore),
        );
        yield* Effect.forkScoped(
          Effect.forever(
            Effect.sleep("15 seconds").pipe(
              Effect.andThen(
                Effect.promise(() =>
                  MeshDevicePlane.refreshConnectedDeviceLease(deviceId)
                    .then(() => undefined)
                    .catch(() => undefined),
                ),
              ),
            ),
          ),
        );
        yield* Effect.forkScoped(
          Effect.forever(
            Effect.sleep("20 seconds").pipe(
              Effect.andThen(
                Effect.sync(() => Queue.offerUnsafe(queue, encoder.encode(": ping\n\n"))),
              ),
            ),
          ),
        );
      }),
    );
    return HttpServerResponse.stream(stream, {
      headers: {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-cache, no-transform",
        "X-Accel-Buffering": "no",
        Connection: "keep-alive",
      },
    });
  }
  const commandMatch = path.match(/^\/api\/mesh\/devices\/[^/]+\/commands\/([^/]+)\/(ack|result)$/);
  if (commandMatch && request.method === "POST") {
    const commandId = decodeURIComponent(commandMatch[1]!);
    if (commandMatch[2] === "ack")
      return yield* run(
        MeshDevicePlane.ackCommand(deviceId, commandId).then((command) => ({ ok: true, command })),
      );
    const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
    const rec = body && typeof body === "object" ? (body as Record<string, unknown>) : {};
    if (rec.status !== "completed" && rec.status !== "failed" && rec.status !== "denied")
      return json({ ok: false, error: "Invalid result status" }, 400);
    return yield* run(
      MeshDevicePlane.completeCommand(deviceId, commandId, {
        status: rec.status,
        ...(rec.result === undefined ? {} : { result: rec.result }),
        ...(typeof rec.error === "string" ? { error: rec.error } : {}),
      }).then((command) => ({ ok: true, command })),
    );
  }
  return null;
});

const authenticateMcpGatewayBridgeRequest = Effect.fn("http.authenticateMcpGatewayBridgeRequest")(
  function* (scope: typeof AuthOrchestrationReadScope | typeof AuthOrchestrationOperateScope) {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const isLocalSocket = isDirectLoopbackRequest(request);
    // @effect-diagnostics-next-line processEnvInEffect:off
    const expectedBindingToken = process.env.T3_MCP_TURN_BINDING_TOKEN?.trim() || "";
    const rawAuthHeader = request.headers["authorization"] ?? "";
    const providedToken = rawAuthHeader.startsWith("Bearer ") ? rawAuthHeader.slice(7).trim() : "";
    const providedBuf = Buffer.from(providedToken, "utf8");
    const expectedBuf = Buffer.from(expectedBindingToken, "utf8");
    const hasValidBindingToken =
      expectedBuf.byteLength > 0 &&
      providedBuf.byteLength === expectedBuf.byteLength &&
      NodeCrypto.timingSafeEqual(providedBuf, expectedBuf);
    if (!isLocalSocket && !hasValidBindingToken) {
      yield* authenticateRawRouteWithScope(scope);
    }
  },
);

const handleMcpTurnBindingsRequest = Effect.fn("http.handleMcpTurnBindingsRequest")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const url = HttpServerRequest.toURL(request);
  if (Option.isNone(url)) {
    return HttpServerResponse.text("Bad Request", { status: 400 });
  }
  yield* authenticateMcpGatewayBridgeRequest(AuthOrchestrationOperateScope);
  if (request.method === "POST") {
    const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
    const rec = body && typeof body === "object" ? (body as Record<string, unknown>) : null;
    const turnRefId = typeof rec?.turnRefId === "string" ? rec.turnRefId.trim() : "";
    const parentThreadId = typeof rec?.parentThreadId === "string" ? rec.parentThreadId.trim() : "";
    if (!turnRefId || !parentThreadId) {
      return HttpServerResponse.jsonUnsafe(
        { ok: false, error: "Non-empty turnRefId and parentThreadId are required" },
        { status: 400 },
      );
    }
    const result = yield* Effect.try({
      try: () =>
        registerGeminiTurnBinding({
          turnRefId,
          parentThreadId,
          ownerEnvironmentId:
            typeof rec?.ownerEnvironmentId === "string" ? rec.ownerEnvironmentId : null,
          parentRunId: typeof rec?.parentRunId === "string" ? rec.parentRunId : null,
          projectId: typeof rec?.projectId === "string" ? rec.projectId : null,
          providerInstanceId:
            typeof rec?.providerInstanceId === "string" ? rec.providerInstanceId : null,
          ...(typeof rec?.ttlMs === "number" ? { ttlMs: rec.ttlMs } : {}),
          ...(rec?.renewOnly === true ? { renewOnly: true } : {}),
        }),
      catch: (cause) => new GeminiTurnBindingRequestError({ cause }),
    }).pipe(Effect.result);
    if (Result.isFailure(result)) {
      if (result.failure instanceof GeminiTurnBindingConflictError) {
        return HttpServerResponse.jsonUnsafe(
          { ok: false, error: result.failure.message },
          { status: 409 },
        );
      }
      return HttpServerResponse.jsonUnsafe(
        { ok: false, error: String(result.failure) },
        { status: 400 },
      );
    }
    return HttpServerResponse.jsonUnsafe({ ok: true, binding: result.success });
  }
  if (request.method === "DELETE") {
    const turnRefId = url.value.searchParams.get("turnRefId")?.trim() || "";
    const parentThreadId = url.value.searchParams.get("parentThreadId")?.trim() || null;
    const parentRunId = url.value.searchParams.get("parentRunId")?.trim() || null;
    const ownerEnvironmentId = url.value.searchParams.get("ownerEnvironmentId")?.trim() || null;
    if (!turnRefId) {
      return HttpServerResponse.jsonUnsafe(
        { ok: false, error: "turnRefId is required" },
        { status: 400 },
      );
    }
    const deleted = unregisterGeminiTurnBinding(turnRefId, {
      parentThreadId,
      parentRunId,
      ownerEnvironmentId,
    });
    return HttpServerResponse.jsonUnsafe({ ok: true, deleted });
  }
  return HttpServerResponse.text("Method Not Allowed", { status: 405 });
});

const handleMeshConfigSyncRequest = Effect.fn("http.handleMeshConfigSyncRequest")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (!isDirectLoopbackRequest(request)) {
    yield* authenticateRawRouteWithScope(AuthOrchestrationOperateScope);
  }
  if (request.method === "GET") {
    return HttpServerResponse.jsonUnsafe({
      ok: true,
      state: getHubClusterFieldSyncState(),
    });
  }
  if (request.method === "POST") {
    const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
    const rec = body && typeof body === "object" ? (body as Record<string, unknown>) : null;
    const fields =
      rec && typeof rec.fields === "object" && rec.fields !== null && !Array.isArray(rec.fields)
        ? (rec.fields as Record<string, unknown>)
        : null;
    const fieldsValid =
      fields !== null &&
      Object.values(fields).every((entry) => {
        if (entry === undefined) return true;
        if (!entry || typeof entry !== "object") return false;
        const e = entry as Record<string, unknown>;
        const clock =
          e.clock && typeof e.clock === "object" ? (e.clock as Record<string, unknown>) : null;
        return clock !== null && typeof clock.nodeId === "string" && typeof clock.rev === "number";
      });
    if (rec && rec.version === 2 && typeof rec.clusterId === "string" && fieldsValid) {
      const merged = applyIncomingClusterFieldSync(body as unknown as ClusterFieldSyncState);
      return HttpServerResponse.jsonUnsafe({
        ok: true,
        changedFields: merged.changedFields,
        state: merged.state,
      });
    }
    return HttpServerResponse.jsonUnsafe(
      { ok: false, error: "Invalid ClusterFieldSyncState payload" },
      { status: 400 },
    );
  }
  return HttpServerResponse.text("Method Not Allowed", { status: 405 });
});

const handleMeshNatsStatusRequest = Effect.fn("http.handleMeshNatsStatusRequest")(function* () {
  yield* authenticateMcpGatewayBridgeRequest(AuthOrchestrationReadScope);
  return HttpServerResponse.jsonUnsafe({
    ok: true,
    nats: getNatsMeshStatus(),
  });
});

export const layerStaticAndDevRoute = Layer.unwrap(
  loadImmutableBuildAssets.pipe(
    Effect.map((assets) =>
      Layer.mergeAll(
        HttpRouter.add("POST", "/api/mcp/turn-bindings", handleMcpTurnBindingsRequest()),
        HttpRouter.add("DELETE", "/api/mcp/turn-bindings", handleMcpTurnBindingsRequest()),
        HttpRouter.add("GET", "/api/mesh/config-sync", handleMeshConfigSyncRequest()),
        HttpRouter.add("POST", "/api/mesh/config-sync", handleMeshConfigSyncRequest()),
        HttpRouter.add("GET", "/api/mesh/gemini-broker", GeminiBrokerProxy.handleRequest()),
        HttpRouter.add("GET", "/api/mesh/nats-status", handleMeshNatsStatusRequest()),
        HttpRouter.add("POST", "/api/mesh/*", handleMeshDevicePostRequest()),
        HttpRouter.add("GET", "*", handleStaticAndDevRequest(assets)),
      ),
    ),
  ),
);

export const layerMeshProviderRemoteHost = MeshProviderRemoteHost.layer;
export const layerMeshMediaHost = MeshMediaHost.layer;

function handleMeshDevicePostRequest() {
  return handleMeshDeviceRequest().pipe(
    Effect.map((response) => response ?? HttpServerResponse.text("Not Found", { status: 404 })),
  );
}
