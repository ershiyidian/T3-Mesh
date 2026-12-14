import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import { EnvironmentId, ThreadId, MESH_CODEX } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { layerPeerTransferAuthMiddleware } from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { readKnownNodeTrustGuard, resolveTrustedDirectEndpoints } from "./MeshKnownNodeStore.ts";
import {
  isHomeEnvironment,
  MESH_SESSION_REPLICA_CHUNK_PATH,
  MESH_SESSION_REPLICA_HISTORY_PATH,
  MESH_SESSION_REPLICA_STATUS_PATH,
  MeshSessionReplicaError,
  ReplicaAck,
  ReplicaBoundary,
  ReplicaLagStatus,
  ReplicaT3HistoryRecord,
  RolloutChunkFrame,
  RolloutFileName,
  Sha256Hex,
} from "./MeshSessionReplicaProtocol.ts";
import * as MeshSessionReplicaService from "./MeshSessionReplicaService.ts";
import * as MeshSessionReplicaStore from "./MeshSessionReplicaStore.ts";

const isReplicaError = Schema.is(MeshSessionReplicaError);
const MAX_CHUNK_BODY_BYTES = 4 * 1024 * 1024;
const MAX_HISTORY_BODY_BYTES = 8 * 1024 * 1024;
const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;

const chunkFrameJson = Schema.fromJsonString(RolloutChunkFrame);
const historyRecordJson = Schema.fromJsonString(ReplicaT3HistoryRecord);
const replicaAckJson = Schema.fromJsonString(ReplicaAck);

const encodeChunkFrameJson = Schema.encodeEffect(chunkFrameJson);
const decodeChunkFrameJson = Schema.decodeUnknownEffect(chunkFrameJson);
const encodeHistoryRecordJson = Schema.encodeEffect(historyRecordJson);
const decodeHistoryRecordJson = Schema.decodeUnknownEffect(historyRecordJson);
const decodeReplicaAckJson = Schema.decodeUnknownEffect(replicaAckJson);

export const ReplicaSnapshotStatusSummary = Schema.Struct({
  sourceEnvironmentId: EnvironmentId,
  threadId: ThreadId,
  nativeThreadId: Schema.String,
  rolloutFile: RolloutFileName,
  generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  committedBoundary: ReplicaBoundary,
  committedRolloutBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  committedRolloutSha256: Sha256Hex,
  committedAt: Schema.Int,
  hasPendingRollout: Schema.Boolean,
  hasPendingHistory: Schema.Boolean,
});
export type ReplicaSnapshotStatusSummary = typeof ReplicaSnapshotStatusSummary.Type;

export const ReplicaStatusResponse = Schema.Struct({
  ok: Schema.Literal(true),
  localEnvironmentId: EnvironmentId,
  isHomeRejected: Schema.Boolean,
  hasNativeProvider: Schema.optionalKey(Schema.Boolean),
  snapshot: Schema.NullOr(ReplicaSnapshotStatusSummary),
  lag: Schema.NullOr(ReplicaLagStatus),
  lags: Schema.Array(ReplicaLagStatus),
});
export type ReplicaStatusResponse = typeof ReplicaStatusResponse.Type;

const decodeReplicaStatusJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(ReplicaStatusResponse),
);

const jsonResponse = (value: unknown, status = 200) =>
  HttpServerResponse.jsonUnsafe(value, { status });

function toSnapshotSummary(
  snapshot: MeshSessionReplicaStore.StoredReplicaSnapshot | null,
): ReplicaSnapshotStatusSummary | null {
  if (snapshot === null) return null;
  return {
    sourceEnvironmentId: snapshot.sourceEnvironmentId,
    threadId: snapshot.threadId,
    nativeThreadId: snapshot.nativeThreadId,
    rolloutFile: snapshot.rolloutFile,
    generation: snapshot.generation,
    committedBoundary: snapshot.committedBoundary,
    committedRolloutBytes: snapshot.committedRolloutBytes,
    committedRolloutSha256: snapshot.committedRolloutSha256,
    committedAt: snapshot.committedAt,
    hasPendingRollout: snapshot.hasPendingRollout,
    hasPendingHistory: snapshot.hasPendingHistory,
  };
}

function isDeclaredContentLengthOverLimit(raw: string | undefined, maxBytes: number): boolean {
  const trimmed = raw?.trim() ?? "";
  if (!/^\d+$/.test(trimmed)) return false;
  return BigInt(trimmed) > BigInt(maxBytes);
}

const readBoundedBodyText = Effect.fn("MeshSessionReplicaHttp.readBoundedBodyText")(function* (
  request: HttpServerRequest.HttpServerRequest,
  maxBytes: number,
) {
  const contentLength = request.headers["content-length"];
  if (isDeclaredContentLengthOverLimit(contentLength, maxBytes)) {
    return yield* new MeshSessionReplicaError({
      stage: "receive",
      reason: `Payload exceeds maximum allowed size of ${maxBytes} bytes.`,
    });
  }
  const chunks: Array<Uint8Array> = [];
  let total = 0;
  yield* Stream.runForEach(request.stream, (chunk) =>
    Effect.suspend(() => {
      total += chunk.byteLength;
      if (total > maxBytes) {
        return Effect.fail(
          new MeshSessionReplicaError({
            stage: "receive",
            reason: `Payload exceeds maximum allowed size of ${maxBytes} bytes.`,
          }),
        );
      }
      chunks.push(chunk);
      return Effect.void;
    }),
  ).pipe(
    Effect.mapError((cause) =>
      isReplicaError(cause)
        ? cause
        : new MeshSessionReplicaError({
            stage: "receive",
            reason: cause instanceof Error ? cause.message : "Could not read HTTP request body.",
            cause,
          }),
    ),
  );
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder("utf-8").decode(merged);
});

const requireTrustedPeerScope = Effect.fn("MeshSessionReplicaHttp.requireTrustedPeerScope")(
  function* () {
    const scope = yield* McpInvocationContext.McpInvocationContext;
    const limits = McpInvocationContext.clientModeCeiling(scope.client);
    if (
      scope.client?.linked !== true ||
      limits.runtimeMode !== "full-access" ||
      limits.interactionMode !== "default"
    ) {
      return false;
    }
    return true;
  },
);

export interface MeshSessionReplicaPeerTransportOptions {
  readonly stateDir?: string;
  readonly homeEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
  readonly isHomeTarget?: (environmentId: EnvironmentId) => boolean;
  readonly timeoutMs?: number;
}

export interface PeerLinksReplicaTransport
  extends MeshSessionReplicaService.MeshSessionReplicaTransport {
  readonly queryStatus: (
    targetEnvironmentId: EnvironmentId,
    query?: {
      readonly threadId?: ThreadId;
      readonly sourceEnvironmentId?: EnvironmentId;
    },
  ) => Effect.Effect<ReplicaStatusResponse, MeshSessionReplicaError>;
}

export const makePeerLinksReplicaTransport = Effect.fn(
  "MeshSessionReplicaHttp.makePeerLinksReplicaTransport",
)(function* (
  options?: MeshSessionReplicaPeerTransportOptions,
): Effect.fn.Return<PeerLinksReplicaTransport, never, PeerLinks.PeerLinks | HttpClient.HttpClient> {
  const peerLinks = yield* PeerLinks.PeerLinks;
  const http = HttpClient.transform(
    HttpClient.withScope(yield* HttpClient.HttpClient),
    (response) =>
      Effect.provideService(response, FetchHttpClient.RequestInit, { redirect: "manual" }),
  );
  const timeout = Duration.millis(
    Math.max(1_000, options?.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS),
  );

  const assertTrustedComputeTarget = Effect.fnUntraced(function* (
    targetEnvironmentId: EnvironmentId,
  ) {
    if (
      options?.isHomeTarget?.(targetEnvironmentId) === true ||
      isHomeEnvironment({
        environmentId: targetEnvironmentId,
        ...(options?.homeEnvironmentIds === undefined
          ? {}
          : { homeEnvironmentIds: options.homeEnvironmentIds }),
      })
    ) {
      return yield* new MeshSessionReplicaError({
        stage: "send",
        reason: "Refused to transmit raw session replica to a Home node.",
        targetEnvironmentId,
      });
    }
    if (options?.stateDir !== undefined) {
      const guard = readKnownNodeTrustGuard(options.stateDir);
      if (guard.revokedEnvironmentIds.has(targetEnvironmentId)) {
        return yield* new MeshSessionReplicaError({
          stage: "send",
          reason: "Refused to transmit session replica to a revoked peer.",
          targetEnvironmentId,
        });
      }
    }
    const stored = yield* peerLinks.get(targetEnvironmentId).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "send",
            reason: `Could not verify PeerLink trust for ${targetEnvironmentId}.`,
            targetEnvironmentId,
            cause,
          }),
      ),
    );
    if (Option.isNone(stored)) {
      return yield* new MeshSessionReplicaError({
        stage: "send",
        reason: `Target ${targetEnvironmentId} is not a trusted linked peer.`,
        targetEnvironmentId,
      });
    }
    if (stored.value.access !== "full-access") {
      return yield* new MeshSessionReplicaError({
        stage: "send",
        reason: `PeerLink for ${targetEnvironmentId} requires full-access for session replication.`,
        targetEnvironmentId,
      });
    }
    if (stored.value.expiresAt !== null && stored.value.expiresAt !== undefined) {
      const now = yield* DateTime.now;
      const expiresAt = DateTime.isDateTime(stored.value.expiresAt)
        ? stored.value.expiresAt
        : DateTime.makeUnsafe(stored.value.expiresAt);
      if (!DateTime.isGreaterThan(expiresAt, now)) {
        return yield* new MeshSessionReplicaError({
          stage: "send",
          reason: `PeerLink for ${targetEnvironmentId} has expired.`,
          targetEnvironmentId,
        });
      }
    }
    const resolved = yield* peerLinks.resolve(targetEnvironmentId).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "send",
            reason: cause.message,
            targetEnvironmentId,
            cause,
          }),
      ),
    );
    const directEndpoints =
      options?.stateDir !== undefined
        ? resolveTrustedDirectEndpoints(options.stateDir, targetEnvironmentId, {
            peerLinkUrl: resolved.url,
          })
        : null;
    const baseUrls =
      directEndpoints?.status === "ok" && directEndpoints.endpoints.length > 0
        ? [resolved.url, ...directEndpoints.endpoints.filter((url) => url !== resolved.url)]
        : [resolved.url];
    return {
      token: resolved.token,
      baseUrls,
    };
  });

  const postAck = Effect.fnUntraced(function* (
    targetEnvironmentId: EnvironmentId,
    pathname: string,
    bodyJson: string,
    threadId?: ThreadId,
  ): Effect.fn.Return<ReplicaAck, MeshSessionReplicaError> {
    const resolved = yield* assertTrustedComputeTarget(targetEnvironmentId);
    let lastError: MeshSessionReplicaError | null = null;
    for (const baseUrl of resolved.baseUrls) {
      const prefix = baseUrl.replace(/\/+$/u, "");
      const probe = HttpClientRequest.get(
        prefix + MESH_SESSION_REPLICA_STATUS_PATH + "?identityOnly=1",
      ).pipe(
        HttpClientRequest.setHeaders({
          authorization: `Bearer ${resolved.token}`,
          [McpInvocationContext.MODE_LIMIT_HEADER]: "full-access/default",
        }),
      );
      const confirmed = yield* http.execute(probe).pipe(
        Effect.flatMap((response) =>
          response.status === 200
            ? response.text.pipe(
                Effect.flatMap(decodeReplicaStatusJson),
                Effect.map(
                  (status) =>
                    status.localEnvironmentId === targetEnvironmentId &&
                    !status.isHomeRejected &&
                    status.hasNativeProvider === true,
                ),
              )
            : Effect.succeed(false),
        ),
        Effect.timeout(timeout),
        Effect.scoped,
        Effect.orElseSucceed(() => false),
      );
      if (!confirmed) {
        lastError = new MeshSessionReplicaError({
          stage: "send",
          reason: "Replica destination identity or role was not confirmed.",
          targetEnvironmentId,
        });
        continue;
      }
      const request = HttpClientRequest.post(prefix + pathname).pipe(
        HttpClientRequest.setHeaders({
          authorization: `Bearer ${resolved.token}`,
          [McpInvocationContext.MODE_LIMIT_HEADER]: "full-access/default",
        }),
        HttpClientRequest.bodyText(bodyJson, "application/json"),
      );
      const outcome = yield* http.execute(request).pipe(
        Effect.flatMap((response) =>
          response.text.pipe(
            Effect.map((text) => ({
              status: response.status,
              headers: response.headers,
              text,
            })),
          ),
        ),
        Effect.timeoutOption(timeout),
        Effect.scoped,
        Effect.result,
      );
      if (Result.isFailure(outcome)) {
        const message =
          outcome.failure instanceof Error
            ? outcome.failure.message
            : "Peer replica request failed.";
        lastError = new MeshSessionReplicaError({
          stage: "send",
          reason: message,
          ...(threadId === undefined ? {} : { threadId }),
          targetEnvironmentId,
          cause: outcome.failure,
        });
        continue;
      }
      if (Option.isNone(outcome.success)) {
        lastError = new MeshSessionReplicaError({
          stage: "send",
          reason: "Peer replica request timed out.",
          ...(threadId === undefined ? {} : { threadId }),
          targetEnvironmentId,
        });
        continue;
      }
      const { status, headers, text } = outcome.success.value;
      const expires = DateTime.make(headers[McpInvocationContext.LINK_EXPIRES_AT_HEADER] ?? "");
      if (Option.isSome(expires)) {
        yield* peerLinks.recordExpiry(targetEnvironmentId, expires.value);
      }
      const decodedAck = yield* decodeReplicaAckJson(text).pipe(Effect.result);
      if (Result.isSuccess(decodedAck)) {
        yield* peerLinks.recordOutcome(targetEnvironmentId, { error: null });
        return decodedAck.success;
      }
      if (status === 401 || status === 403) {
        const authReason = `Peer ${targetEnvironmentId} refused session replica request (HTTP ${status}).`;
        yield* peerLinks.recordOutcome(targetEnvironmentId, { error: authReason });
        return yield* new MeshSessionReplicaError({
          stage: "send",
          reason: authReason,
          ...(threadId === undefined ? {} : { threadId }),
          targetEnvironmentId,
        });
      }
      lastError = new MeshSessionReplicaError({
        stage: "send",
        reason: `Peer ${targetEnvironmentId} returned invalid replica response (HTTP ${status}).`,
        ...(threadId === undefined ? {} : { threadId }),
        targetEnvironmentId,
      });
    }
    const finalError =
      lastError ??
      new MeshSessionReplicaError({
        stage: "send",
        reason: `Could not reach replica peer ${targetEnvironmentId}.`,
        ...(threadId === undefined ? {} : { threadId }),
        targetEnvironmentId,
      });
    yield* peerLinks.recordOutcome(targetEnvironmentId, { error: finalError.reason });
    return yield* finalError;
  });

  const sendChunk: PeerLinksReplicaTransport["sendChunk"] = Effect.fn(
    "MeshSessionReplicaHttp.sendChunk",
  )(function* (targetEnvironmentId, frame) {
    const encoded = yield* encodeChunkFrameJson(frame).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "send",
            reason: "Could not encode rollout chunk frame.",
            threadId: frame.threadId,
            targetEnvironmentId,
            cause,
          }),
      ),
    );
    return yield* postAck(
      targetEnvironmentId,
      MESH_SESSION_REPLICA_CHUNK_PATH,
      encoded,
      frame.threadId,
    );
  });

  const sendT3History: PeerLinksReplicaTransport["sendT3History"] = Effect.fn(
    "MeshSessionReplicaHttp.sendT3History",
  )(function* (targetEnvironmentId, record) {
    const encoded = yield* encodeHistoryRecordJson(record).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "send",
            reason: "Could not encode T3 history record.",
            threadId: record.threadId,
            targetEnvironmentId,
            cause,
          }),
      ),
    );
    return yield* postAck(
      targetEnvironmentId,
      MESH_SESSION_REPLICA_HISTORY_PATH,
      encoded,
      record.threadId,
    );
  });

  const queryStatus: PeerLinksReplicaTransport["queryStatus"] = Effect.fn(
    "MeshSessionReplicaHttp.queryStatus",
  )(function* (targetEnvironmentId, query) {
    const resolved = yield* assertTrustedComputeTarget(targetEnvironmentId);
    const search = new URLSearchParams();
    if (query?.threadId !== undefined) search.set("threadId", query.threadId);
    if (query?.sourceEnvironmentId !== undefined) {
      search.set("sourceEnvironmentId", query.sourceEnvironmentId);
    }
    const suffix =
      search.size > 0
        ? `${MESH_SESSION_REPLICA_STATUS_PATH}?${search.toString()}`
        : MESH_SESSION_REPLICA_STATUS_PATH;
    let lastError: MeshSessionReplicaError | null = null;
    for (const baseUrl of resolved.baseUrls) {
      const request = HttpClientRequest.get(baseUrl.replace(/\/+$/u, "") + suffix).pipe(
        HttpClientRequest.setHeaders({
          authorization: `Bearer ${resolved.token}`,
          [McpInvocationContext.MODE_LIMIT_HEADER]: "full-access/default",
        }),
      );
      const outcome = yield* http.execute(request).pipe(
        Effect.flatMap((response) =>
          response.text.pipe(
            Effect.map((text) => ({
              status: response.status,
              headers: response.headers,
              text,
            })),
          ),
        ),
        Effect.timeoutOption(timeout),
        Effect.scoped,
        Effect.result,
      );
      if (Result.isFailure(outcome)) {
        lastError = new MeshSessionReplicaError({
          stage: "send",
          reason:
            outcome.failure instanceof Error
              ? outcome.failure.message
              : "Peer status query failed.",
          targetEnvironmentId,
          cause: outcome.failure,
        });
        continue;
      }
      if (Option.isNone(outcome.success)) {
        lastError = new MeshSessionReplicaError({
          stage: "send",
          reason: "Peer status query timed out.",
          targetEnvironmentId,
        });
        continue;
      }
      const { status, headers, text } = outcome.success.value;
      const expires = DateTime.make(headers[McpInvocationContext.LINK_EXPIRES_AT_HEADER] ?? "");
      if (Option.isSome(expires)) {
        yield* peerLinks.recordExpiry(targetEnvironmentId, expires.value);
      }
      if (status !== 200) {
        lastError = new MeshSessionReplicaError({
          stage: "send",
          reason: `Peer ${targetEnvironmentId} refused status request (HTTP ${status}).`,
          targetEnvironmentId,
        });
        continue;
      }
      const decoded = yield* decodeReplicaStatusJson(text).pipe(
        Effect.mapError(
          (cause) =>
            new MeshSessionReplicaError({
              stage: "send",
              reason: `Peer ${targetEnvironmentId} returned invalid replica status payload.`,
              targetEnvironmentId,
              cause,
            }),
        ),
      );
      yield* peerLinks.recordOutcome(targetEnvironmentId, { error: null });
      return decoded;
    }
    const finalError =
      lastError ??
      new MeshSessionReplicaError({
        stage: "send",
        reason: `Could not query replica status from ${targetEnvironmentId}.`,
        targetEnvironmentId,
      });
    yield* peerLinks.recordOutcome(targetEnvironmentId, { error: finalError.reason });
    return yield* finalError;
  });

  return {
    sendChunk,
    sendT3History,
    queryStatus,
  };
});

export interface MeshSessionReplicaHttpDeps {
  readonly hasNativeProvider: Effect.Effect<boolean>;
  readonly localEnvironmentId: EnvironmentId;
  readonly store: MeshSessionReplicaStore.MeshSessionReplicaStore["Service"];
  readonly service?: MeshSessionReplicaService.MeshSessionReplicaService["Service"];
}

export function makeMeshSessionReplicaHttpHandlers(deps: MeshSessionReplicaHttpDeps) {
  const receiveChunk = Effect.gen(function* () {
    if (!(yield* requireTrustedPeerScope())) {
      return HttpServerResponse.empty({ status: 403 });
    }
    if (deps.store.isHomeRejected)
      return jsonResponse({ ok: false, isHomeRejected: true, error: "rejected_home" }, 403);
    const request = yield* HttpServerRequest.HttpServerRequest;
    const rawBody = yield* readBoundedBodyText(request, MAX_CHUNK_BODY_BYTES).pipe(Effect.result);
    if (Result.isFailure(rawBody)) {
      return jsonResponse({ ok: false, error: rawBody.failure.reason }, 413);
    }
    const decoded = yield* decodeChunkFrameJson(rawBody.success).pipe(Effect.result);
    if (Result.isFailure(decoded)) {
      return jsonResponse({ ok: false, error: "Invalid rollout chunk frame payload." }, 400);
    }
    const ack = yield* deps.store.receiveChunk(decoded.success);
    return jsonResponse(ack, ack.status === "rejected_home" ? 403 : 200);
  }).pipe(
    Effect.catch((error) =>
      Effect.succeed(
        jsonResponse(
          { ok: false, error: error instanceof Error ? error.message : String(error) },
          500,
        ),
      ),
    ),
  );

  const receiveHistory = Effect.gen(function* () {
    if (!(yield* requireTrustedPeerScope())) {
      return HttpServerResponse.empty({ status: 403 });
    }
    if (deps.store.isHomeRejected)
      return jsonResponse({ ok: false, isHomeRejected: true, error: "rejected_home" }, 403);
    const request = yield* HttpServerRequest.HttpServerRequest;
    const rawBody = yield* readBoundedBodyText(request, MAX_HISTORY_BODY_BYTES).pipe(Effect.result);
    if (Result.isFailure(rawBody)) {
      return jsonResponse({ ok: false, error: rawBody.failure.reason }, 413);
    }
    const decoded = yield* decodeHistoryRecordJson(rawBody.success).pipe(Effect.result);
    if (Result.isFailure(decoded)) {
      return jsonResponse({ ok: false, error: "Invalid T3 history record payload." }, 400);
    }
    const ack = yield* deps.store.receiveT3History(decoded.success);
    return jsonResponse(ack, ack.status === "rejected_home" ? 403 : 200);
  }).pipe(
    Effect.catch((error) =>
      Effect.succeed(
        jsonResponse(
          { ok: false, error: error instanceof Error ? error.message : String(error) },
          500,
        ),
      ),
    ),
  );

  const getStatus = Effect.gen(function* () {
    if (!(yield* requireTrustedPeerScope())) {
      return HttpServerResponse.empty({ status: 403 });
    }
    if (deps.store.isHomeRejected)
      return jsonResponse({ ok: false, isHomeRejected: true, error: "rejected_home" }, 403);
    const request = yield* HttpServerRequest.HttpServerRequest;
    const url = HttpServerRequest.toURL(request);
    if (Option.isNone(url)) {
      return jsonResponse({ ok: false, error: "Invalid status request URL." }, 400);
    }
    if (url.value.searchParams.get("identityOnly") === "1")
      return jsonResponse(
        {
          ok: true,
          localEnvironmentId: deps.localEnvironmentId,
          isHomeRejected: false,
          hasNativeProvider: yield* deps.hasNativeProvider,
          snapshot: null,
          lag: null,
          lags: [],
        },
        200,
      );
    const threadIdParam = url.value.searchParams.get("threadId")?.trim() || undefined;
    const sourceEnvParam = url.value.searchParams.get("sourceEnvironmentId")?.trim() || undefined;
    const threadId = threadIdParam ? ThreadId.make(threadIdParam) : undefined;
    const sourceEnvironmentId = sourceEnvParam ? EnvironmentId.make(sourceEnvParam) : undefined;

    const snapshot =
      threadId !== undefined
        ? sourceEnvironmentId !== undefined
          ? yield* deps.store.getSnapshot(sourceEnvironmentId, threadId)
          : yield* deps.store.findLatestSnapshotForThread(threadId)
        : null;
    const lag =
      threadId !== undefined && deps.service !== undefined
        ? yield* deps.service.getLagStatus(threadId)
        : null;
    const lags =
      threadId === undefined && deps.service !== undefined
        ? yield* deps.service.listLagStatuses()
        : [];

    const payload: ReplicaStatusResponse = {
      ok: true,
      localEnvironmentId: deps.localEnvironmentId,
      isHomeRejected: deps.store.isHomeRejected,
      snapshot: toSnapshotSummary(snapshot),
      lag,
      lags,
    };
    return jsonResponse(payload, 200);
  }).pipe(
    Effect.catch((error) =>
      Effect.succeed(
        jsonResponse(
          { ok: false, error: error instanceof Error ? error.message : String(error) },
          500,
        ),
      ),
    ),
  );

  return {
    receiveChunk,
    receiveHistory,
    getStatus,
  };
}

export const layerMeshSessionReplicaHttp = Layer.unwrap(
  Effect.gen(function* () {
    const store = yield* MeshSessionReplicaStore.MeshSessionReplicaStore;
    const serviceOpt = yield* Effect.serviceOption(
      MeshSessionReplicaService.MeshSessionReplicaService,
    );
    const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;
    const localEnvironmentId = yield* identity.getEnvironmentId;
    const instances = yield* Effect.serviceOption(ProviderInstanceRegistry);
    const handlers = makeMeshSessionReplicaHttpHandlers({
      hasNativeProvider: Option.isSome(instances)
        ? Effect.suspend(() => instances.value.getInstance(MESH_CODEX.instanceId)).pipe(
            Effect.map((instance) => !!instance?.enabled && !!instance.workspaceTools),
            Effect.orElseSucceed(() => false),
          )
        : Effect.succeed(false),
      localEnvironmentId,
      store,
      ...(Option.isSome(serviceOpt) ? { service: serviceOpt.value } : {}),
    });
    return Layer.mergeAll(
      HttpRouter.add("POST", MESH_SESSION_REPLICA_CHUNK_PATH, handlers.receiveChunk),
      HttpRouter.add("POST", MESH_SESSION_REPLICA_HISTORY_PATH, handlers.receiveHistory),
      HttpRouter.add("GET", MESH_SESSION_REPLICA_STATUS_PATH, handlers.getStatus),
    ).pipe(Layer.provide(layerPeerTransferAuthMiddleware));
  }),
);

export const layer = layerMeshSessionReplicaHttp;
