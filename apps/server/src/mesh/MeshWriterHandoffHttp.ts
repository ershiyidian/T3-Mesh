import {
  AuthAccessWriteScope,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  EnvironmentId,
  NonNegativeInt,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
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
import {
  decodeDelegatedAssertionHeader,
  encodeDelegatedAssertionHeader,
  getClusterTrustState,
  MESH_DELEGATED_ASSERTION_HEADER,
  signDelegatedPrincipalAssertion,
  verifyDelegatedPrincipalAssertion,
  verifyNodeCertificate,
  type PersistedClusterTrustState,
} from "./ClusterTrust.ts";
import { readKnownNodeTrustGuard, resolveTrustedDirectEndpoints } from "./MeshKnownNodeStore.ts";
import {
  isHomeEnvironment,
  ReplicaBoundary,
  type ReplicaNodeRole,
} from "./MeshSessionReplicaProtocol.ts";
import * as MeshSessionReplicaStore from "./MeshSessionReplicaStore.ts";
import {
  ActivateHandoffTargetResponse,
  MeshWriterHandoffError,
  MeshWriterHandoffService,
  StageHandoffTargetRequest,
  StageHandoffTargetResponse,
  type MeshWriterHandoffTransport,
} from "./MeshWriterHandoffService.ts";
import {
  WriterHandoffRole,
  WriterHandoffState,
  WriterYieldRecord,
  type WriterHandoffRecord,
} from "./MeshWriterHandoffStore.ts";

export const MESH_WRITER_HANDOFF_STAGE_PATH = "/api/mesh/writer-handoffs/stage" as const;
export const MESH_WRITER_HANDOFF_ACTIVATE_PATH = "/api/mesh/writer-handoffs/activate" as const;
export const MESH_WRITER_HANDOFF_ABORT_PATH = "/api/mesh/writer-handoffs/abort" as const;
export const MESH_WRITER_HANDOFF_STATUS_PATH = "/api/mesh/writer-handoffs/status" as const;

const MAX_STAGE_BODY_BYTES = 16 * 1024 * 1024;
const MAX_CONTROL_BODY_BYTES = 256 * 1024;
const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
const HANDOFF_DELEGATED_SCOPES = [
  AuthOrchestrationReadScope,
  AuthOrchestrationOperateScope,
  AuthAccessWriteScope,
] as const;

const isHandoffError = Schema.is(MeshWriterHandoffError);

export const AbortHandoffTargetRequest = Schema.Struct({
  handoffId: TrimmedNonEmptyString,
  threadId: ThreadId,
  sourceEnvironmentId: EnvironmentId,
  targetEnvironmentId: EnvironmentId,
  writerGeneration: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
});
export type AbortHandoffTargetRequest = typeof AbortHandoffTargetRequest.Type;

export const AbortHandoffTargetResponse = Schema.Struct({
  ok: Schema.Literal(true),
  aborted: Schema.Literal(true),
  handoffId: TrimmedNonEmptyString,
  threadId: ThreadId,
  sourceEnvironmentId: EnvironmentId,
  targetEnvironmentId: EnvironmentId,
  writerGeneration: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
});
export type AbortHandoffTargetResponse = typeof AbortHandoffTargetResponse.Type;

export const WriterHandoffStatusSummary = Schema.Struct({
  threadId: ThreadId,
  handoffId: TrimmedNonEmptyString,
  role: WriterHandoffRole,
  state: WriterHandoffState,
  sourceEnvironmentId: EnvironmentId,
  targetEnvironmentId: EnvironmentId,
  writerGeneration: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  sourceFinalSequence: Schema.NullOr(NonNegativeInt),
  targetSnapshotSequence: Schema.NullOr(NonNegativeInt),
  boundary: Schema.NullOr(ReplicaBoundary),
  lastError: Schema.NullOr(Schema.String),
  createdAt: Schema.Int,
  updatedAt: Schema.Int,
  yieldedAt: Schema.NullOr(Schema.Int),
  activatedAt: Schema.NullOr(Schema.Int),
});
export type WriterHandoffStatusSummary = typeof WriterHandoffStatusSummary.Type;

export const WriterHandoffStatusResponse = Schema.Struct({
  ok: Schema.Literal(true),
  localEnvironmentId: EnvironmentId,
  isHomeRejected: Schema.Boolean,
  hasNativeProvider: Schema.optionalKey(Schema.Boolean),
  record: Schema.NullOr(WriterHandoffStatusSummary),
});
export type WriterHandoffStatusResponse = typeof WriterHandoffStatusResponse.Type;

const HandoffErrorStage = Schema.Literals([
  "prepare",
  "drain",
  "tail_replicate",
  "stage_target",
  "yield",
  "activate",
  "abort",
  "resume",
  "reconcile",
]);

const HandoffErrorCode = Schema.Literals([
  "invalid_state",
  "unconfirmed_in_flight_work",
  "unknown_side_effect",
  "source_mutated_during_handoff",
  "replica_failed",
  "native_resume_failed",
  "workspace_binding_failed",
  "cannot_abort_after_yield",
  "missing_or_invalid_yield_proof",
  "stale_generation",
  "transport_failed",
  "fault_injected",
]);

const WriterHandoffErrorPayload = Schema.Struct({
  ok: Schema.Literal(false),
  stage: HandoffErrorStage,
  code: HandoffErrorCode,
  error: Schema.String,
  threadId: Schema.optional(ThreadId),
  handoffId: Schema.optional(Schema.String),
});

const stageRequestJson = Schema.fromJsonString(StageHandoffTargetRequest);
const stageResponseJson = Schema.fromJsonString(StageHandoffTargetResponse);
const yieldRecordJson = Schema.fromJsonString(WriterYieldRecord);
const activateResponseJson = Schema.fromJsonString(ActivateHandoffTargetResponse);
const abortRequestJson = Schema.fromJsonString(AbortHandoffTargetRequest);
const abortResponseJson = Schema.fromJsonString(AbortHandoffTargetResponse);
const statusResponseJson = Schema.fromJsonString(WriterHandoffStatusResponse);
const errorPayloadJson = Schema.fromJsonString(WriterHandoffErrorPayload);

const encodeStageRequestJson = Schema.encodeEffect(stageRequestJson);
const decodeStageRequestJson = Schema.decodeUnknownEffect(stageRequestJson);
const decodeStageResponseJson = Schema.decodeUnknownEffect(stageResponseJson);
const encodeYieldRecordJson = Schema.encodeEffect(yieldRecordJson);
const decodeYieldRecordJson = Schema.decodeUnknownEffect(yieldRecordJson);
const decodeActivateResponseJson = Schema.decodeUnknownEffect(activateResponseJson);
const encodeAbortRequestJson = Schema.encodeEffect(abortRequestJson);
const decodeAbortRequestJson = Schema.decodeUnknownEffect(abortRequestJson);
const decodeAbortResponseJson = Schema.decodeUnknownEffect(abortResponseJson);
const decodeStatusResponseJson = Schema.decodeUnknownEffect(statusResponseJson);
const decodeErrorPayloadJson = Schema.decodeUnknownEffect(errorPayloadJson);

const jsonResponse = (value: unknown, status = 200) =>
  HttpServerResponse.jsonUnsafe(value, { status });

function toStatusSummary(record: WriterHandoffRecord | null): WriterHandoffStatusSummary | null {
  if (record === null) return null;
  return {
    threadId: record.threadId,
    handoffId: record.handoffId,
    role: record.role,
    state: record.state,
    sourceEnvironmentId: record.sourceEnvironmentId,
    targetEnvironmentId: record.targetEnvironmentId,
    writerGeneration: record.writerGeneration,
    sourceFinalSequence: record.sourceFinalSequence,
    targetSnapshotSequence: record.targetSnapshotSequence,
    boundary: record.boundary,
    lastError: record.lastError,
    createdAt: record.createdAt,
    updatedAt: record.updatedAt,
    yieldedAt: record.yieldedAt,
    activatedAt: record.activatedAt,
  };
}

function isDeclaredContentLengthOverLimit(raw: string | undefined, maxBytes: number): boolean {
  const trimmed = raw?.trim() ?? "";
  if (!/^\d+$/.test(trimmed)) return false;
  return BigInt(trimmed) > BigInt(maxBytes);
}

const readBoundedBodyText = Effect.fn("MeshWriterHandoffHttp.readBoundedBodyText")(function* (
  request: HttpServerRequest.HttpServerRequest,
  stage: MeshWriterHandoffError["stage"],
  maxBytes: number,
) {
  const contentLength = request.headers["content-length"];
  if (isDeclaredContentLengthOverLimit(contentLength, maxBytes)) {
    return yield* new MeshWriterHandoffError({
      stage,
      code: "transport_failed",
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
          new MeshWriterHandoffError({
            stage,
            code: "transport_failed",
            reason: `Payload exceeds maximum allowed size of ${maxBytes} bytes.`,
          }),
        );
      }
      chunks.push(chunk);
      return Effect.void;
    }),
  ).pipe(
    Effect.mapError((cause) =>
      isHandoffError(cause)
        ? cause
        : new MeshWriterHandoffError({
            stage,
            code: "transport_failed",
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

function domainErrorStatus(error: MeshWriterHandoffError): number {
  if (error.code === "transport_failed") return 502;
  return 409;
}

function errorToResponse(error: unknown) {
  if (isHandoffError(error)) {
    return jsonResponse(
      {
        ok: false,
        stage: error.stage,
        code: error.code,
        error: error.reason,
        ...(error.threadId === undefined ? {} : { threadId: error.threadId }),
        ...(error.handoffId === undefined ? {} : { handoffId: error.handoffId }),
      },
      domainErrorStatus(error),
    );
  }
  return jsonResponse(
    { ok: false, error: error instanceof Error ? error.message : String(error) },
    500,
  );
}

export interface MeshWriterHandoffPeerTransportOptions {
  readonly localEnvironmentId: EnvironmentId;
  readonly localRole?: ReplicaNodeRole;
  readonly isHomeNode?: boolean;
  readonly stateDir?: string;
  readonly homeEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
  readonly isHomeTarget?: (environmentId: EnvironmentId) => boolean;
  readonly getTrustState?: () => PersistedClusterTrustState | null;
  readonly timeoutMs?: number;
  readonly onNotifyHandoffComplete?: (
    ack: ActivateHandoffTargetResponse,
  ) => Effect.Effect<void, MeshWriterHandoffError>;
}

export interface PeerLinksWriterHandoffTransport extends MeshWriterHandoffTransport {
  readonly queryStatus: (
    targetEnvironmentId: EnvironmentId,
    query?: {
      readonly threadId?: ThreadId;
    },
  ) => Effect.Effect<WriterHandoffStatusResponse, MeshWriterHandoffError>;
}

export const makePeerLinksWriterHandoffTransport = Effect.fn(
  "MeshWriterHandoffHttp.makePeerLinksWriterHandoffTransport",
)(function* (
  options: MeshWriterHandoffPeerTransportOptions,
): Effect.fn.Return<
  PeerLinksWriterHandoffTransport,
  never,
  PeerLinks.PeerLinks | HttpClient.HttpClient
> {
  const peerLinks = yield* PeerLinks.PeerLinks;
  const http = HttpClient.transform(
    HttpClient.withScope(yield* HttpClient.HttpClient),
    (response) =>
      Effect.provideService(response, FetchHttpClient.RequestInit, { redirect: "manual" }),
  );
  const timeout = Duration.millis(Math.max(1_000, options.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS));

  const resolveTrustState = () =>
    options.getTrustState !== undefined
      ? options.getTrustState()
      : getClusterTrustState(options.stateDir);

  const assertTrustedComputeTarget = Effect.fnUntraced(function* (input: {
    readonly stage: MeshWriterHandoffError["stage"];
    readonly targetEnvironmentId: EnvironmentId;
    readonly threadId?: ThreadId;
    readonly handoffId?: string;
  }) {
    const makeTransportError = (reason: string, cause?: unknown) =>
      new MeshWriterHandoffError({
        stage: input.stage,
        code: "transport_failed",
        reason,
        ...(input.threadId === undefined ? {} : { threadId: input.threadId }),
        ...(input.handoffId === undefined ? {} : { handoffId: input.handoffId }),
        ...(cause === undefined ? {} : { cause }),
      });

    if (input.targetEnvironmentId === options.localEnvironmentId) {
      return yield* makeTransportError("Refused to send writer handoff to local environment.");
    }
    if (
      isHomeEnvironment({
        environmentId: options.localEnvironmentId,
        ...(options.localRole === undefined ? {} : { role: options.localRole }),
        ...(options.isHomeNode === undefined ? {} : { isHome: options.isHomeNode }),
        ...(options.homeEnvironmentIds === undefined
          ? {}
          : { homeEnvironmentIds: options.homeEnvironmentIds }),
      })
    ) {
      return yield* makeTransportError("Refused to initiate writer handoff from a Home node.");
    }
    if (
      options.isHomeTarget?.(input.targetEnvironmentId) === true ||
      isHomeEnvironment({
        environmentId: input.targetEnvironmentId,
        ...(options.homeEnvironmentIds === undefined
          ? {}
          : { homeEnvironmentIds: options.homeEnvironmentIds }),
      })
    ) {
      return yield* makeTransportError("Refused to transmit writer handoff to a Home node.");
    }
    const trustState = resolveTrustState();
    if (
      trustState === null ||
      trustState.caPublicKeyPem === null ||
      trustState.certificate === null ||
      trustState.clusterId.trim().length === 0
    ) {
      return yield* makeTransportError(
        "Refused writer handoff because cluster Ed25519 trust state is unavailable.",
      );
    }
    if (trustState.certificate.payload.environmentId !== options.localEnvironmentId) {
      return yield* makeTransportError(
        "Local node certificate identity does not match localEnvironmentId.",
      );
    }
    if (trustState.certificate.payload.maxAccess !== "full-access") {
      return yield* makeTransportError(
        "Local node certificate requires full-access for writer handoff.",
      );
    }
    const nowMs = yield* Clock.currentTimeMillis;
    const selfCertCheck = verifyNodeCertificate({
      caPublicKeyPem: trustState.caPublicKeyPem,
      clusterId: trustState.clusterId,
      cert: trustState.certificate,
      crl: trustState.crl,
      nowMs,
    });
    if (!selfCertCheck.ok) {
      return yield* makeTransportError(
        `Local node certificate verification failed (${selfCertCheck.reason ?? "invalid"}).`,
      );
    }
    if (trustState.crl?.payload.revokedEnvironmentIds.includes(input.targetEnvironmentId)) {
      return yield* makeTransportError("Refused writer handoff to a CRL-revoked peer.");
    }
    if (options.stateDir !== undefined) {
      const guard = readKnownNodeTrustGuard(options.stateDir);
      if (guard.revokedEnvironmentIds.has(input.targetEnvironmentId)) {
        return yield* makeTransportError("Refused writer handoff to a revoked peer.");
      }
    }
    const stored = yield* peerLinks
      .get(input.targetEnvironmentId)
      .pipe(
        Effect.mapError((cause) =>
          makeTransportError(
            `Could not verify PeerLink trust for ${input.targetEnvironmentId}.`,
            cause,
          ),
        ),
      );
    if (Option.isNone(stored)) {
      return yield* makeTransportError(
        `Target ${input.targetEnvironmentId} is not a trusted linked peer.`,
      );
    }
    if (stored.value.access !== "full-access") {
      return yield* makeTransportError(
        `PeerLink for ${input.targetEnvironmentId} requires full-access for writer handoff.`,
      );
    }
    if (stored.value.expiresAt !== null && stored.value.expiresAt !== undefined) {
      const now = yield* DateTime.now;
      const expiresAt = DateTime.isDateTime(stored.value.expiresAt)
        ? stored.value.expiresAt
        : DateTime.makeUnsafe(stored.value.expiresAt);
      if (!DateTime.isGreaterThan(expiresAt, now)) {
        return yield* makeTransportError(`PeerLink for ${input.targetEnvironmentId} has expired.`);
      }
    }
    const resolved = yield* peerLinks
      .resolve(input.targetEnvironmentId)
      .pipe(Effect.mapError((cause) => makeTransportError(cause.message, cause)));
    const directEndpoints =
      options.stateDir !== undefined
        ? resolveTrustedDirectEndpoints(options.stateDir, input.targetEnvironmentId, {
            peerLinkUrl: resolved.url,
          })
        : null;
    const baseUrls =
      directEndpoints?.status === "ok" && directEndpoints.endpoints.length > 0
        ? [resolved.url, ...directEndpoints.endpoints.filter((url) => url !== resolved.url)]
        : [resolved.url];
    const assertionHeader = encodeDelegatedAssertionHeader(
      signDelegatedPrincipalAssertion({
        originPrivateKeyPem: trustState.nodeKeyPair.privateKeyPem,
        originCertificate: trustState.certificate,
        targetEnvironmentId: input.targetEnvironmentId,
        principalSessionId: `writer-handoff:${options.localEnvironmentId}`,
        principalSubject: `node:${options.localEnvironmentId}`,
        delegatedScopes: HANDOFF_DELEGATED_SCOPES,
        nowMs,
      }),
    );
    return {
      token: resolved.token,
      assertionHeader,
      baseUrls,
    };
  });

  const postHandoff = Effect.fnUntraced(function* <A, E>(input: {
    readonly stage: MeshWriterHandoffError["stage"];
    readonly targetEnvironmentId: EnvironmentId;
    readonly pathname: string;
    readonly bodyJson: string;
    readonly decodeResponse: (raw: string) => Effect.Effect<A, E>;
    readonly threadId: ThreadId;
    readonly handoffId: string;
  }): Effect.fn.Return<A, MeshWriterHandoffError> {
    const resolved = yield* assertTrustedComputeTarget({
      stage: input.stage,
      targetEnvironmentId: input.targetEnvironmentId,
      threadId: input.threadId,
      handoffId: input.handoffId,
    });
    const headers = {
      authorization: `Bearer ${resolved.token}`,
      [McpInvocationContext.MODE_LIMIT_HEADER]: "full-access/default",
      [MESH_DELEGATED_ASSERTION_HEADER]: resolved.assertionHeader,
    };
    let lastError: MeshWriterHandoffError | null = null;
    for (const baseUrl of resolved.baseUrls) {
      const prefix = baseUrl.replace(/\/+$/u, "");
      const probe = HttpClientRequest.get(
        `${prefix}${MESH_WRITER_HANDOFF_STATUS_PATH}?identityOnly=1`,
      ).pipe(HttpClientRequest.setHeaders(headers));
      const confirmed = yield* http.execute(probe).pipe(
        Effect.flatMap((response) =>
          response.status === 200
            ? response.text.pipe(
                Effect.flatMap(decodeStatusResponseJson),
                Effect.map(
                  (status) =>
                    status.localEnvironmentId === input.targetEnvironmentId &&
                    !status.isHomeRejected,
                ),
              )
            : Effect.succeed(false),
        ),
        Effect.timeout(timeout),
        Effect.scoped,
        Effect.orElseSucceed(() => false),
      );
      if (!confirmed) {
        lastError = new MeshWriterHandoffError({
          stage: input.stage,
          code: "transport_failed",
          reason: "Writer handoff destination identity or role was not confirmed.",
          threadId: input.threadId,
          handoffId: input.handoffId,
        });
        continue;
      }
      const request = HttpClientRequest.post(prefix + input.pathname).pipe(
        HttpClientRequest.setHeaders(headers),
        HttpClientRequest.bodyText(input.bodyJson, "application/json"),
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
        lastError = new MeshWriterHandoffError({
          stage: input.stage,
          code: "transport_failed",
          reason:
            outcome.failure instanceof Error
              ? outcome.failure.message
              : "Peer writer handoff request failed.",
          threadId: input.threadId,
          handoffId: input.handoffId,
          cause: outcome.failure,
        });
        continue;
      }
      if (Option.isNone(outcome.success)) {
        lastError = new MeshWriterHandoffError({
          stage: input.stage,
          code: "transport_failed",
          reason: "Peer writer handoff request timed out.",
          threadId: input.threadId,
          handoffId: input.handoffId,
        });
        continue;
      }
      const { status, headers: responseHeaders, text } = outcome.success.value;
      const expires = DateTime.make(
        responseHeaders[McpInvocationContext.LINK_EXPIRES_AT_HEADER] ?? "",
      );
      if (Option.isSome(expires)) {
        yield* peerLinks.recordExpiry(input.targetEnvironmentId, expires.value);
      }
      if (status >= 200 && status < 300) {
        const decoded = yield* input.decodeResponse(text).pipe(Effect.result);
        if (Result.isSuccess(decoded)) {
          yield* peerLinks.recordOutcome(input.targetEnvironmentId, { error: null });
          return decoded.success;
        }
        lastError = new MeshWriterHandoffError({
          stage: input.stage,
          code: "transport_failed",
          reason: `Peer ${input.targetEnvironmentId} returned invalid writer handoff payload (HTTP ${status}).`,
          threadId: input.threadId,
          handoffId: input.handoffId,
        });
        continue;
      }
      const decodedError = yield* decodeErrorPayloadJson(text).pipe(Effect.result);
      if (Result.isSuccess(decodedError)) {
        const payload = decodedError.success;
        if (status === 401 || status === 403) {
          yield* peerLinks.recordOutcome(input.targetEnvironmentId, { error: payload.error });
        }
        return yield* new MeshWriterHandoffError({
          stage: payload.stage,
          code: payload.code,
          reason: payload.error,
          threadId: payload.threadId ?? input.threadId,
          handoffId: payload.handoffId ?? input.handoffId,
        });
      }
      if (status === 401 || status === 403) {
        const authReason = `Peer ${input.targetEnvironmentId} refused writer handoff request (HTTP ${status}).`;
        yield* peerLinks.recordOutcome(input.targetEnvironmentId, { error: authReason });
        return yield* new MeshWriterHandoffError({
          stage: input.stage,
          code: "transport_failed",
          reason: authReason,
          threadId: input.threadId,
          handoffId: input.handoffId,
        });
      }
      lastError = new MeshWriterHandoffError({
        stage: input.stage,
        code: "transport_failed",
        reason: `Peer ${input.targetEnvironmentId} returned HTTP ${status} for writer handoff.`,
        threadId: input.threadId,
        handoffId: input.handoffId,
      });
    }
    const finalError =
      lastError ??
      new MeshWriterHandoffError({
        stage: input.stage,
        code: "transport_failed",
        reason: `Could not reach writer handoff peer ${input.targetEnvironmentId}.`,
        threadId: input.threadId,
        handoffId: input.handoffId,
      });
    yield* peerLinks.recordOutcome(input.targetEnvironmentId, { error: finalError.reason });
    return yield* finalError;
  });

  const stageTarget: PeerLinksWriterHandoffTransport["stageTarget"] = Effect.fn(
    "MeshWriterHandoffHttp.stageTarget",
  )(function* (targetEnvironmentId, request) {
    if (
      request.sourceEnvironmentId !== options.localEnvironmentId ||
      request.targetEnvironmentId !== targetEnvironmentId ||
      request.t3History.sourceEnvironmentId !== options.localEnvironmentId
    ) {
      return yield* new MeshWriterHandoffError({
        stage: "stage_target",
        code: "invalid_state",
        reason: "Stage handoff payload source or target environment does not match transport.",
        threadId: request.threadId,
        handoffId: request.handoffId,
      });
    }
    const encoded = yield* encodeStageRequestJson(request).pipe(
      Effect.mapError(
        (cause) =>
          new MeshWriterHandoffError({
            stage: "stage_target",
            code: "transport_failed",
            reason: "Could not encode writer handoff stage request.",
            threadId: request.threadId,
            handoffId: request.handoffId,
            cause,
          }),
      ),
    );
    return yield* postHandoff({
      stage: "stage_target",
      targetEnvironmentId,
      pathname: MESH_WRITER_HANDOFF_STAGE_PATH,
      bodyJson: encoded,
      decodeResponse: decodeStageResponseJson,
      threadId: request.threadId,
      handoffId: request.handoffId,
    });
  });

  const activateTarget: PeerLinksWriterHandoffTransport["activateTarget"] = Effect.fn(
    "MeshWriterHandoffHttp.activateTarget",
  )(function* (targetEnvironmentId, yieldRecord) {
    if (
      yieldRecord.sourceEnvironmentId !== options.localEnvironmentId ||
      yieldRecord.targetEnvironmentId !== targetEnvironmentId
    ) {
      return yield* new MeshWriterHandoffError({
        stage: "activate",
        code: "missing_or_invalid_yield_proof",
        reason: "Yield proof source or target environment does not match transport.",
        threadId: yieldRecord.threadId,
        handoffId: yieldRecord.handoffId,
      });
    }
    const encoded = yield* encodeYieldRecordJson(yieldRecord).pipe(
      Effect.mapError(
        (cause) =>
          new MeshWriterHandoffError({
            stage: "activate",
            code: "transport_failed",
            reason: "Could not encode writer yield record.",
            threadId: yieldRecord.threadId,
            handoffId: yieldRecord.handoffId,
            cause,
          }),
      ),
    );
    return yield* postHandoff({
      stage: "activate",
      targetEnvironmentId,
      pathname: MESH_WRITER_HANDOFF_ACTIVATE_PATH,
      bodyJson: encoded,
      decodeResponse: decodeActivateResponseJson,
      threadId: yieldRecord.threadId,
      handoffId: yieldRecord.handoffId,
    });
  });

  const abortTarget: PeerLinksWriterHandoffTransport["abortTarget"] = Effect.fn(
    "MeshWriterHandoffHttp.abortTarget",
  )(function* (targetEnvironmentId, input) {
    if (input.sourceEnvironmentId !== options.localEnvironmentId) {
      return yield* new MeshWriterHandoffError({
        stage: "abort",
        code: "invalid_state",
        reason: "Abort handoff source environment does not match transport.",
        threadId: input.threadId,
        handoffId: input.handoffId,
      });
    }
    const payload: AbortHandoffTargetRequest = {
      handoffId: input.handoffId,
      threadId: input.threadId,
      sourceEnvironmentId: input.sourceEnvironmentId,
      targetEnvironmentId,
      writerGeneration: input.writerGeneration,
    };
    const encoded = yield* encodeAbortRequestJson(payload).pipe(
      Effect.mapError(
        (cause) =>
          new MeshWriterHandoffError({
            stage: "abort",
            code: "transport_failed",
            reason: "Could not encode writer handoff abort request.",
            threadId: input.threadId,
            handoffId: input.handoffId,
            cause,
          }),
      ),
    );
    yield* postHandoff({
      stage: "abort",
      targetEnvironmentId,
      pathname: MESH_WRITER_HANDOFF_ABORT_PATH,
      bodyJson: encoded,
      decodeResponse: decodeAbortResponseJson,
      threadId: input.threadId,
      handoffId: input.handoffId,
    });
  });

  const queryStatus: PeerLinksWriterHandoffTransport["queryStatus"] = Effect.fn(
    "MeshWriterHandoffHttp.queryStatus",
  )(function* (targetEnvironmentId, query) {
    const resolved = yield* assertTrustedComputeTarget({
      stage: "reconcile",
      targetEnvironmentId,
      ...(query?.threadId === undefined ? {} : { threadId: query.threadId }),
    });
    const search = new URLSearchParams();
    if (query?.threadId !== undefined) search.set("threadId", query.threadId);
    const suffix =
      search.size > 0
        ? `${MESH_WRITER_HANDOFF_STATUS_PATH}?${search.toString()}`
        : MESH_WRITER_HANDOFF_STATUS_PATH;
    const headers = {
      authorization: `Bearer ${resolved.token}`,
      [McpInvocationContext.MODE_LIMIT_HEADER]: "full-access/default",
      [MESH_DELEGATED_ASSERTION_HEADER]: resolved.assertionHeader,
    };
    let lastError: MeshWriterHandoffError | null = null;
    for (const baseUrl of resolved.baseUrls) {
      const request = HttpClientRequest.get(baseUrl.replace(/\/+$/u, "") + suffix).pipe(
        HttpClientRequest.setHeaders(headers),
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
        lastError = new MeshWriterHandoffError({
          stage: "reconcile",
          code: "transport_failed",
          reason:
            outcome.failure instanceof Error
              ? outcome.failure.message
              : "Peer handoff status query failed.",
          ...(query?.threadId === undefined ? {} : { threadId: query.threadId }),
          cause: outcome.failure,
        });
        continue;
      }
      if (Option.isNone(outcome.success)) {
        lastError = new MeshWriterHandoffError({
          stage: "reconcile",
          code: "transport_failed",
          reason: "Peer handoff status query timed out.",
          ...(query?.threadId === undefined ? {} : { threadId: query.threadId }),
        });
        continue;
      }
      const { status, headers: responseHeaders, text } = outcome.success.value;
      const expires = DateTime.make(
        responseHeaders[McpInvocationContext.LINK_EXPIRES_AT_HEADER] ?? "",
      );
      if (Option.isSome(expires)) {
        yield* peerLinks.recordExpiry(targetEnvironmentId, expires.value);
      }
      if (status === 401 || status === 403) {
        const reason = `Peer ${targetEnvironmentId} refused writer handoff status request (HTTP ${status}).`;
        yield* peerLinks.recordOutcome(targetEnvironmentId, { error: reason });
        return yield* new MeshWriterHandoffError({
          stage: "reconcile",
          code: "transport_failed",
          reason,
          ...(query?.threadId === undefined ? {} : { threadId: query.threadId }),
        });
      }
      if (status !== 200) {
        lastError = new MeshWriterHandoffError({
          stage: "reconcile",
          code: "transport_failed",
          reason: `Peer ${targetEnvironmentId} returned HTTP ${status} for writer handoff status.`,
          ...(query?.threadId === undefined ? {} : { threadId: query.threadId }),
        });
        continue;
      }
      const decoded = yield* decodeStatusResponseJson(text).pipe(
        Effect.mapError(
          (cause) =>
            new MeshWriterHandoffError({
              stage: "reconcile",
              code: "transport_failed",
              reason: `Peer ${targetEnvironmentId} returned invalid writer handoff status payload.`,
              ...(query?.threadId === undefined ? {} : { threadId: query.threadId }),
              cause,
            }),
        ),
      );
      if (decoded.localEnvironmentId !== targetEnvironmentId || decoded.isHomeRejected) {
        lastError = new MeshWriterHandoffError({
          stage: "reconcile",
          code: "transport_failed",
          reason: "Writer handoff status destination identity or role mismatch.",
          ...(query?.threadId === undefined ? {} : { threadId: query.threadId }),
        });
        continue;
      }
      yield* peerLinks.recordOutcome(targetEnvironmentId, { error: null });
      return decoded;
    }
    const finalError =
      lastError ??
      new MeshWriterHandoffError({
        stage: "reconcile",
        code: "transport_failed",
        reason: `Could not query writer handoff status from ${targetEnvironmentId}.`,
        ...(query?.threadId === undefined ? {} : { threadId: query.threadId }),
      });
    yield* peerLinks.recordOutcome(targetEnvironmentId, { error: finalError.reason });
    return yield* finalError;
  });

  return {
    stageTarget,
    activateTarget,
    abortTarget,
    queryStatus,
    ...(options.onNotifyHandoffComplete === undefined
      ? {}
      : { notifyHandoffComplete: options.onNotifyHandoffComplete }),
  };
});

export interface MeshWriterHandoffHttpDeps {
  readonly hasNativeProvider?: Effect.Effect<boolean>;
  readonly localEnvironmentId: EnvironmentId;
  readonly service: MeshWriterHandoffService["Service"];
  readonly localRole?: ReplicaNodeRole;
  readonly isHomeNode?: boolean;
  readonly isHomeRejected?: boolean;
  readonly stateDir?: string;
  readonly homeEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
  readonly isHomePeer?: (environmentId: EnvironmentId) => boolean;
  readonly getTrustState?: () => PersistedClusterTrustState | null;
}

type PeerVerificationResult =
  | { readonly ok: true; readonly sourceEnvironmentId: EnvironmentId }
  | { readonly ok: false; readonly response: HttpServerResponse.HttpServerResponse };

export function makeMeshWriterHandoffHttpHandlers(deps: MeshWriterHandoffHttpDeps) {
  const isLocalHome = () =>
    deps.isHomeRejected === true ||
    isHomeEnvironment({
      environmentId: deps.localEnvironmentId,
      ...(deps.localRole === undefined ? {} : { role: deps.localRole }),
      ...(deps.isHomeNode === undefined ? {} : { isHome: deps.isHomeNode }),
      ...(deps.homeEnvironmentIds === undefined
        ? {}
        : { homeEnvironmentIds: deps.homeEnvironmentIds }),
    });

  const resolveTrustState = () =>
    deps.getTrustState !== undefined ? deps.getTrustState() : getClusterTrustState(deps.stateDir);

  const verifyTrustedPeerRequest = Effect.fn("MeshWriterHandoffHttp.verifyTrustedPeerRequest")(
    function* (
      request: HttpServerRequest.HttpServerRequest,
    ): Effect.fn.Return<PeerVerificationResult, never, McpInvocationContext.McpInvocationContext> {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const limits = McpInvocationContext.clientModeCeiling(scope.client);
      if (
        scope.environmentId !== deps.localEnvironmentId ||
        scope.client?.linked !== true ||
        limits.runtimeMode !== "full-access" ||
        limits.interactionMode !== "default"
      ) {
        return {
          ok: false,
          response: jsonResponse({ ok: false, error: "forbidden_peer_scope" }, 403),
        };
      }
      if (isLocalHome()) {
        return {
          ok: false,
          response: jsonResponse({ ok: false, isHomeRejected: true, error: "rejected_home" }, 403),
        };
      }
      const rawAssertion = request.headers[MESH_DELEGATED_ASSERTION_HEADER];
      if (typeof rawAssertion !== "string" || rawAssertion.trim().length === 0) {
        return {
          ok: false,
          response: jsonResponse({ ok: false, error: "missing_delegated_assertion" }, 403),
        };
      }
      const assertion = decodeDelegatedAssertionHeader(rawAssertion);
      if (assertion === null) {
        return {
          ok: false,
          response: jsonResponse({ ok: false, error: "invalid_delegated_assertion" }, 403),
        };
      }
      if (assertion.scheme !== "ed25519-cert") {
        return {
          ok: false,
          response: jsonResponse({ ok: false, error: "ed25519_cert_required" }, 403),
        };
      }
      const trustState = resolveTrustState();
      if (
        trustState === null ||
        trustState.caPublicKeyPem === null ||
        trustState.clusterId.trim().length === 0
      ) {
        return {
          ok: false,
          response: jsonResponse({ ok: false, error: "unverifiable_cluster_trust" }, 403),
        };
      }
      if (
        assertion.originCertificate === undefined ||
        assertion.originCertificate.payload.maxAccess !== "full-access"
      ) {
        return {
          ok: false,
          response: jsonResponse({ ok: false, error: "insufficient_origin_access" }, 403),
        };
      }
      const nowMs = yield* Clock.currentTimeMillis;
      const verified = verifyDelegatedPrincipalAssertion({
        assertion,
        selfEnvironmentId: deps.localEnvironmentId,
        caPublicKeyPem: trustState.caPublicKeyPem,
        clusterId: trustState.clusterId,
        crl: trustState.crl,
        nowMs,
      });
      if (!verified.ok) {
        return {
          ok: false,
          response: jsonResponse(
            { ok: false, error: verified.reason ?? "invalid_delegated_assertion" },
            403,
          ),
        };
      }
      const effectiveScopes = new Set(verified.effectiveScopes ?? []);
      if (
        !effectiveScopes.has(AuthOrchestrationOperateScope) ||
        !effectiveScopes.has(AuthAccessWriteScope)
      ) {
        return {
          ok: false,
          response: jsonResponse({ ok: false, error: "insufficient_delegated_scopes" }, 403),
        };
      }
      const sourceEnvironmentId = EnvironmentId.make(assertion.payload.originEnvironmentId);
      if (sourceEnvironmentId === deps.localEnvironmentId) {
        return {
          ok: false,
          response: jsonResponse({ ok: false, error: "self_origin_rejected" }, 403),
        };
      }
      if (
        deps.isHomePeer?.(sourceEnvironmentId) === true ||
        isHomeEnvironment({
          environmentId: sourceEnvironmentId,
          ...(deps.homeEnvironmentIds === undefined
            ? {}
            : { homeEnvironmentIds: deps.homeEnvironmentIds }),
        })
      ) {
        return {
          ok: false,
          response: jsonResponse(
            { ok: false, isHomeRejected: true, error: "rejected_home_source" },
            403,
          ),
        };
      }
      if (deps.stateDir !== undefined) {
        const guard = readKnownNodeTrustGuard(deps.stateDir);
        if (guard.revokedEnvironmentIds.has(sourceEnvironmentId)) {
          return {
            ok: false,
            response: jsonResponse({ ok: false, error: "origin_revoked" }, 403),
          };
        }
      }
      return { ok: true, sourceEnvironmentId };
    },
  );

  const stageTarget = Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const auth = yield* verifyTrustedPeerRequest(request);
    if (!auth.ok) return auth.response;
    const rawBody = yield* readBoundedBodyText(request, "stage_target", MAX_STAGE_BODY_BYTES).pipe(
      Effect.result,
    );
    if (Result.isFailure(rawBody)) {
      return jsonResponse({ ok: false, error: rawBody.failure.reason }, 413);
    }
    const decoded = yield* decodeStageRequestJson(rawBody.success).pipe(Effect.result);
    if (Result.isFailure(decoded)) {
      return jsonResponse({ ok: false, error: "Invalid writer handoff stage payload." }, 400);
    }
    const body = decoded.success;
    if (
      body.sourceEnvironmentId !== auth.sourceEnvironmentId ||
      body.targetEnvironmentId !== deps.localEnvironmentId ||
      body.t3History.sourceEnvironmentId !== auth.sourceEnvironmentId
    ) {
      return jsonResponse({ ok: false, error: "source_or_target_mismatch" }, 403);
    }
    const response = yield* deps.service.stageHandoffTarget(body);
    return jsonResponse(response, 200);
  }).pipe(Effect.catch((error) => Effect.succeed(errorToResponse(error))));

  const activateTarget = Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const auth = yield* verifyTrustedPeerRequest(request);
    if (!auth.ok) return auth.response;
    const rawBody = yield* readBoundedBodyText(request, "activate", MAX_CONTROL_BODY_BYTES).pipe(
      Effect.result,
    );
    if (Result.isFailure(rawBody)) {
      return jsonResponse({ ok: false, error: rawBody.failure.reason }, 413);
    }
    const decoded = yield* decodeYieldRecordJson(rawBody.success).pipe(Effect.result);
    if (Result.isFailure(decoded)) {
      return jsonResponse({ ok: false, error: "Invalid writer yield record payload." }, 400);
    }
    const body = decoded.success;
    if (
      body.sourceEnvironmentId !== auth.sourceEnvironmentId ||
      body.targetEnvironmentId !== deps.localEnvironmentId
    ) {
      return jsonResponse({ ok: false, error: "source_or_target_mismatch" }, 403);
    }
    const response = yield* deps.service.activateHandoffTarget(body);
    return jsonResponse(response, 200);
  }).pipe(Effect.catch((error) => Effect.succeed(errorToResponse(error))));

  const abortTarget = Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const auth = yield* verifyTrustedPeerRequest(request);
    if (!auth.ok) return auth.response;
    const rawBody = yield* readBoundedBodyText(request, "abort", MAX_CONTROL_BODY_BYTES).pipe(
      Effect.result,
    );
    if (Result.isFailure(rawBody)) {
      return jsonResponse({ ok: false, error: rawBody.failure.reason }, 413);
    }
    const decoded = yield* decodeAbortRequestJson(rawBody.success).pipe(Effect.result);
    if (Result.isFailure(decoded)) {
      return jsonResponse({ ok: false, error: "Invalid writer handoff abort payload." }, 400);
    }
    const body = decoded.success;
    if (
      body.sourceEnvironmentId !== auth.sourceEnvironmentId ||
      body.targetEnvironmentId !== deps.localEnvironmentId
    ) {
      return jsonResponse({ ok: false, error: "source_or_target_mismatch" }, 403);
    }
    const existing = yield* deps.service.getHandoffRecord(body.threadId);
    if (
      existing !== null &&
      existing.handoffId === body.handoffId &&
      existing.sourceEnvironmentId !== auth.sourceEnvironmentId
    ) {
      return jsonResponse({ ok: false, error: "source_or_target_mismatch" }, 403);
    }
    yield* deps.service.abortHandoffTarget({
      handoffId: body.handoffId,
      threadId: body.threadId,
      sourceEnvironmentId: body.sourceEnvironmentId,
      writerGeneration: body.writerGeneration,
    });
    const payload: AbortHandoffTargetResponse = {
      ok: true,
      aborted: true,
      handoffId: body.handoffId,
      threadId: body.threadId,
      sourceEnvironmentId: body.sourceEnvironmentId,
      targetEnvironmentId: body.targetEnvironmentId,
      writerGeneration: body.writerGeneration,
    };
    return jsonResponse(payload, 200);
  }).pipe(Effect.catch((error) => Effect.succeed(errorToResponse(error))));

  const getStatus = Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const auth = yield* verifyTrustedPeerRequest(request);
    if (!auth.ok) return auth.response;
    const url = HttpServerRequest.toURL(request);
    if (Option.isNone(url)) {
      return jsonResponse({ ok: false, error: "Invalid status request URL." }, 400);
    }
    if (url.value.searchParams.get("identityOnly") === "1") {
      const payload: WriterHandoffStatusResponse = {
        ok: true,
        localEnvironmentId: deps.localEnvironmentId,
        isHomeRejected: false,
        hasNativeProvider: deps.hasNativeProvider ? yield* deps.hasNativeProvider : false,
        record: null,
      };
      return jsonResponse(payload, 200);
    }
    const threadIdParam = url.value.searchParams.get("threadId")?.trim() || undefined;
    if (threadIdParam === undefined) {
      const payload: WriterHandoffStatusResponse = {
        ok: true,
        localEnvironmentId: deps.localEnvironmentId,
        isHomeRejected: false,
        hasNativeProvider: deps.hasNativeProvider ? yield* deps.hasNativeProvider : false,
        record: null,
      };
      return jsonResponse(payload, 200);
    }
    const record = yield* deps.service.getHandoffRecord(ThreadId.make(threadIdParam));
    if (
      record !== null &&
      record.sourceEnvironmentId !== auth.sourceEnvironmentId &&
      record.targetEnvironmentId !== auth.sourceEnvironmentId
    ) {
      return jsonResponse({ ok: false, error: "forbidden_thread_handoff" }, 403);
    }
    const payload: WriterHandoffStatusResponse = {
      ok: true,
      localEnvironmentId: deps.localEnvironmentId,
      isHomeRejected: false,
      hasNativeProvider: deps.hasNativeProvider ? yield* deps.hasNativeProvider : false,
      record: toStatusSummary(record),
    };
    return jsonResponse(payload, 200);
  }).pipe(Effect.catch((error) => Effect.succeed(errorToResponse(error))));

  return {
    stageTarget,
    activateTarget,
    abortTarget,
    getStatus,
  };
}

export interface MeshWriterHandoffHttpLayerOptions {
  readonly hasNativeProvider?: Effect.Effect<boolean>;
  readonly localRole?: ReplicaNodeRole;
  readonly isHomeNode?: boolean;
  readonly isHomeRejected?: boolean;
  readonly stateDir?: string;
  readonly homeEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
  readonly isHomePeer?: (environmentId: EnvironmentId) => boolean;
  readonly getTrustState?: () => PersistedClusterTrustState | null;
}

export const makeLayerMeshWriterHandoffHttp = (options?: MeshWriterHandoffHttpLayerOptions) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const service = yield* MeshWriterHandoffService;
      const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;
      const localEnvironmentId = yield* identity.getEnvironmentId;
      const replicaStoreOpt = yield* Effect.serviceOption(
        MeshSessionReplicaStore.MeshSessionReplicaStore,
      );
      const storeHomeRejected = Option.isSome(replicaStoreOpt)
        ? replicaStoreOpt.value.isHomeRejected
        : false;
      const handlers = makeMeshWriterHandoffHttpHandlers({
        localEnvironmentId,
        service,
        ...(options?.hasNativeProvider ? { hasNativeProvider: options.hasNativeProvider } : {}),
        isHomeRejected: options?.isHomeRejected === true || storeHomeRejected,
        ...(options?.localRole === undefined ? {} : { localRole: options.localRole }),
        ...(options?.isHomeNode === undefined ? {} : { isHomeNode: options.isHomeNode }),
        ...(options?.stateDir === undefined ? {} : { stateDir: options.stateDir }),
        ...(options?.homeEnvironmentIds === undefined
          ? {}
          : { homeEnvironmentIds: options.homeEnvironmentIds }),
        ...(options?.isHomePeer === undefined ? {} : { isHomePeer: options.isHomePeer }),
        ...(options?.getTrustState === undefined ? {} : { getTrustState: options.getTrustState }),
      });
      return Layer.mergeAll(
        HttpRouter.add("POST", MESH_WRITER_HANDOFF_STAGE_PATH, handlers.stageTarget),
        HttpRouter.add("POST", MESH_WRITER_HANDOFF_ACTIVATE_PATH, handlers.activateTarget),
        HttpRouter.add("POST", MESH_WRITER_HANDOFF_ABORT_PATH, handlers.abortTarget),
        HttpRouter.add("GET", MESH_WRITER_HANDOFF_STATUS_PATH, handlers.getStatus),
      ).pipe(Layer.provide(layerPeerTransferAuthMiddleware));
    }),
  );

export const layerMeshWriterHandoffHttp = makeLayerMeshWriterHandoffHttp();

export const layer = layerMeshWriterHandoffHttp;
