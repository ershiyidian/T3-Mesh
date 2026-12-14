import * as Cache from "effect/Cache";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as SchemaGetter from "effect/SchemaGetter";
import * as Sink from "effect/Sink";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import type * as Types from "effect/Types";
import { AiError, McpProtocol, McpSchema, McpServer, Tool, Toolkit } from "effect/ai";
import {
  Headers,
  HttpEffect,
  HttpRouter,
  HttpServerRequest,
  HttpServerResponse,
} from "effect/http";
import {
  DeviceToolError,
  OrchestratorMcpFailure,
  PreviewAutomationError,
  ProviderInteractionMode,
  RuntimeMode,
  OrchestrationV2LinkedSender,
  ThreadId,
} from "@t3tools/contracts";

import packageJson from "../../package.json" with { type: "json" };
import { parseBearerToken } from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as DeviceService from "../device/DeviceService.ts";
import * as HtmlRender from "../htmlRender/HtmlRender.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import * as PullRequestWatchService from "../pullRequest/PullRequestWatchService.ts";
import { advertisedJsonSchema, compactAdvertisedJsonSchema } from "./advertisedJsonSchema.ts";
import { isGeminiClient, withGeminiReadOnlyToolHints } from "./GeminiToolHints.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import * as McpToolAccess from "./McpToolAccess.ts";
import { drainPiggybackTextForMcpCall } from "./GeminiPiggybackInbox.ts";
import { resolveGeminiTurnBinding } from "./GeminiTurnBindings.ts";
import {
  extractMcpCallMetadata,
  extractMcpOutputPreview,
  publishMcpActivity,
} from "./McpActivityBus.ts";
import { recordUnassignedMcpAudit, type McpAttributionSource } from "./McpActivityIngress.ts";
import * as McpToolExposure from "./McpToolExposure.ts";
import * as MeshFederation from "./MeshFederation.ts";
import { MCP_TOOL_EXPOSURE_HEADER } from "@t3tools/provider-core/server/mcpSession";
import * as OrchestratorMcpService from "./OrchestratorMcpService.ts";
import { PreviewControlsToolkit } from "./toolkits/previewControls/tools.ts";
import * as PreviewControlsHandlers from "./toolkits/previewControls/handlers.ts";
import { EnvironmentToolkit } from "./toolkits/environment/tools.ts";
import * as EnvironmentHandlers from "./toolkits/environment/handlers.ts";
import { ThemeToolkit } from "./toolkits/theme/tools.ts";
import * as ThemeHandlers from "./toolkits/theme/handlers.ts";
import { ProjectFolderToolkit, ProjectToolkit } from "./toolkits/project/tools.ts";
import * as WorkspaceMedia from "./toolkits/workspace/genericExecution.ts";
import * as WorkspaceHandlers from "./toolkits/workspace/handlers.ts";
import { WorkspaceNativeCallTool, WorkspaceToolkit } from "./toolkits/workspace/tools.ts";
import * as ProjectHandlers from "./toolkits/project/handlers.ts";
import { AttachmentToolkit } from "./toolkits/attachment/tools.ts";
import * as AttachmentHandlers from "./toolkits/attachment/handlers.ts";
import { ThreadToolkit } from "./toolkits/thread/tools.ts";
import * as ThreadHandlers from "./toolkits/thread/handlers.ts";
import * as ThreadMetadataMcpService from "./ThreadMetadataMcpService.ts";
import * as McpSessionRegistry from "./McpSessionRegistry.ts";
import * as PreviewAutomationBroker from "./PreviewAutomationBroker.ts";
import * as OrchestratorHandlers from "./toolkits/orchestrator/handlers.ts";
import { OrchestratorToolkit } from "./toolkits/orchestrator/tools.ts";
import * as PreviewHandlers from "./toolkits/preview/handlers.ts";
import {
  PreviewSnapshotTool,
  PreviewSnapshotToolkit,
  PreviewStandardToolkit,
} from "./toolkits/preview/tools.ts";
import * as WorktreeHandlers from "./toolkits/worktree/handlers.ts";
import { WorktreeToolkit } from "./toolkits/worktree/tools.ts";
import * as WorktreeMcpService from "./WorktreeMcpService.ts";
import * as PullRequestsHandlers from "./toolkits/pullRequests/handlers.ts";
import * as ToolSearchHandlers from "./toolkits/toolSearch/handlers.ts";
import { ToolSearchToolkit } from "./toolkits/toolSearch/tools.ts";
import { PullRequestsToolkit } from "./toolkits/pullRequests/tools.ts";
import * as IssuesHandlers from "./toolkits/issues/handlers.ts";
import { IssuesToolkit } from "./toolkits/issues/tools.ts";
import * as DeviceHandlers from "./toolkits/device/handlers.ts";
import * as MeshDeviceHandlers from "./toolkits/meshDevice/handlers.ts";
import { MeshDeviceToolkit } from "./toolkits/meshDevice/tools.ts";
import {
  DeviceScreenshotTool,
  DeviceScreenshotToolkit,
  DeviceStandardToolkit,
} from "./toolkits/device/tools.ts";
import * as HtmlHandlers from "./toolkits/html/handlers.ts";
import { MessageToolkit } from "./toolkits/message/tools.ts";
import * as MessageHandlers from "./toolkits/message/handlers.ts";
import { HtmlPreviewTool, HtmlPreviewToolkit, HtmlRenderToolkit } from "./toolkits/html/tools.ts";
import { MCP_HTTP_PATH } from "../httpCors.ts";
import { requestUrl } from "../requestUrl.ts";

const mcpResourceMetadataUrl = (request: HttpServerRequest.HttpServerRequest) =>
  requestUrl(request).pipe(
    Option.map((url) => `${url.origin}/.well-known/oauth-protected-resource/mcp`),
  );

/** Launched agents cannot open OAuth browsers; OAuth would mint credentials outliving their session. */
const unauthorized = (input: {
  readonly request: HttpServerRequest.HttpServerRequest;
  readonly presentedToken: boolean;
  readonly offerOAuth: boolean;
}) => {
  const metadataUrl = input.offerOAuth
    ? Option.getOrUndefined(mcpResourceMetadataUrl(input.request))
    : undefined;
  const challenge = [
    "Bearer",
    [
      ...(metadataUrl === undefined ? [] : [`resource_metadata="${metadataUrl}"`]),
      ...(input.presentedToken ? ['error="invalid_token"'] : []),
    ].join(", "),
  ]
    .filter((part) => part.length > 0)
    .join(" ");
  return HttpServerResponse.jsonUnsafe(
    {
      error: "invalid_mcp_credential",
      message: "A valid T3 Code MCP credential is required.",
    },
    {
      status: 401,
      headers: {
        "cache-control": "no-store",
        "www-authenticate": challenge,
      },
    },
  );
};

export class McpClientAuthenticator extends Context.Service<
  McpClientAuthenticator,
  {
    readonly authenticate: (
      request: HttpServerRequest.HttpServerRequest,
    ) => Effect.Effect<McpInvocationContext.McpInvocationScope | undefined>;
  }
>()("t3/mcp/McpHttpServer/McpClientAuthenticator") {}

type AuthenticatedHttpEffect = Effect.Effect<
  HttpServerResponse.HttpServerResponse,
  Types.unhandled,
  McpInvocationContext.McpInvocationContext
>;

type McpAuthMiddleware = (
  httpEffect: AuthenticatedHttpEffect,
) => Effect.Effect<
  HttpServerResponse.HttpServerResponse,
  Types.unhandled,
  HttpServerRequest.HttpServerRequest
>;

const normalizeMcpHttpResponse = (
  response: HttpServerResponse.HttpServerResponse,
): HttpServerResponse.HttpServerResponse => {
  const bodyIsEmpty =
    response.body._tag === "Empty" ||
    (response.body._tag === "Uint8Array" && response.body.contentLength === 0) ||
    (response.body._tag === "Raw" && response.body.contentLength === 0);
  return response.status === 200 && bodyIsEmpty
    ? HttpServerResponse.setStatus(response, 202)
    : response;
};

// The first protocol is the fallback for clients that offer an unknown version.
const mcpProtocols = [
  McpProtocol.v2025_06_18,
  McpProtocol.v2025_11_25,
  McpProtocol.v2026_07_28,
] as const;

/**
 * Effect answers 400 to a notification a sessionless protocol does not define, because it requires
 * `_meta` before it checks the method. The Go MCP SDK still sends `notifications/roots/list_changed`
 * there and closes its connection on that 400. Remove once Effect ignores undefined notifications.
 */
const isUndefinedNotification = Effect.fnUntraced(function* (
  request: HttpServerRequest.HttpServerRequest,
) {
  const method = request.headers["mcp-method"];
  const protocol = mcpProtocols.find(
    (candidate) => candidate.protocolVersion === request.headers["mcp-protocol-version"],
  );
  if (
    request.method !== "POST" ||
    protocol?.runtime._tag !== "Stateless" ||
    !method?.startsWith("notifications/") ||
    protocol.clientRpcs.requests.has(method)
  ) {
    return false;
  }
  const message = yield* Effect.orElseSucceed(request.json, () => undefined);
  return (
    Predicate.isReadonlyObject(message) &&
    message.jsonrpc === "2.0" &&
    message.method === method &&
    !Predicate.hasProperty(message, "id")
  );
});

// Session tokens are `<payload>.<signature>`; registry tokens are a bare base64url secret.
const looksLikeProviderToken = (token: string) => token.length > 0 && !token.includes(".");

const decodeModeLimit = Schema.decodeUnknownOption(
  Schema.Struct({ runtimeMode: RuntimeMode, interactionMode: ProviderInteractionMode }),
);
const parseModeLimit = (value: string) => {
  const [runtimeMode, interactionMode, ...rest] = value.trim().split("/");
  return rest.length === 0 ? decodeModeLimit({ runtimeMode, interactionMode }) : Option.none();
};

const invalidModeLimit = HttpServerResponse.jsonUnsafe(
  {
    error: "invalid_mode_limit",
    message: "T3-Mode-Limit must be <runtimeMode>/<interactionMode>, e.g. auto/default.",
  },
  { status: 400, headers: { "cache-control": "no-store" } },
);

/** Applies a client's requested mode limit; undefined when the header is malformed. */
const withModeLimit = (
  invocation: McpInvocationContext.McpInvocationScope,
  request: HttpServerRequest.HttpServerRequest,
): McpInvocationContext.McpInvocationScope | undefined => {
  const header = request.headers[McpInvocationContext.MODE_LIMIT_HEADER];
  if (header === undefined || invocation.client === undefined) return invocation;
  const limit = parseModeLimit(header);
  return Option.isNone(limit)
    ? undefined
    : { ...invocation, client: { ...invocation.client, narrowedTo: limit.value } };
};

const decodeSenderThread = Schema.decodeUnknownOption(OrchestrationV2LinkedSender);

/** Records the thread a linked environment calls for; a malformed header only loses the name. */
const withSenderThread = (
  invocation: McpInvocationContext.McpInvocationScope,
  request: HttpServerRequest.HttpServerRequest,
): McpInvocationContext.McpInvocationScope => {
  const header = request.headers[McpInvocationContext.SENDER_THREAD_HEADER];
  if (header === undefined || invocation.client?.linked !== true) return invocation;
  const [environmentId, threadId, title, ...rest] = header.trim().split("/");
  if (environmentId === undefined || threadId === undefined || title === undefined)
    return invocation;
  if (rest.length > 0) return invocation;
  let decoded: Option.Option<OrchestrationV2LinkedSender>;
  try {
    decoded = decodeSenderThread({
      environmentId: decodeURIComponent(environmentId),
      threadId: decodeURIComponent(threadId),
      title: decodeURIComponent(title),
    });
  } catch {
    return invocation;
  }
  return Option.isNone(decoded)
    ? invocation
    : { ...invocation, client: { ...invocation.client, senderThread: decoded.value } };
};

// The Linked environments beta is off here: links wait until it is on again.
const linkedEnvironmentsOff = HttpServerResponse.jsonUnsafe(
  {
    error: "linked_environments_off",
    message: "Linked environments is off on this machine. Turn it on in its Settings → Labs.",
  },
  { status: 403, headers: { "cache-control": "no-store" } },
);

const encodeJsonText = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const decodeJsonText = Schema.decodeOption(Schema.fromJsonString(Schema.Unknown));

const makeMcpAuthMiddleware = Effect.fn("McpHttpServer.makeAuthMiddleware")(function* (
  transport: "mcp" | "peer-transfer",
  prepareNativeTools?: Effect.Effect<void>,
) {
  const registry = yield* McpSessionRegistry.McpSessionRegistry;
  const clients = yield* Effect.serviceOption(McpClientAuthenticator);
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const runtimeModeCeiling = serverSettings.managedPolicy?.limits?.maxRuntimeMode;
  const linksEnabled = serverSettings.getSettings.pipe(
    Effect.map((settings) => settings.linkedEnvironmentsEnabled),
    Effect.orElseSucceed(() => false),
  );
  const pullRequests = yield* Effect.serviceOption(PullRequestService.PullRequestService);
  const projections = yield* Effect.serviceOption(ProjectionStore.ProjectionStoreV2);
  const knownLiveSessions = new Set<string>();
  const terminatedSessions = new Set<string>();
  const rehydratedSessions = new Map<string, string>();
  const rehydrateLock = yield* Semaphore.make(1);
  // Every request reads it, and a remote added mid-thread shows the tools within a minute.
  const forgeOfThread = yield* Cache.make({
    capacity: 1_000,
    timeToLive: Duration.minutes(1),
    lookup: (threadId: ThreadId): Effect.Effect<boolean | undefined> =>
      Option.isNone(pullRequests) || Option.isNone(projections)
        ? Effect.undefined
        : projections.value.getThreadShell(threadId).pipe(
            Effect.flatMap((thread) =>
              thread === null
                ? Effect.undefined
                : pullRequests.value.servesProject(thread.projectId),
            ),
            Effect.orElseSucceed(() => undefined),
          ),
  });
  const authenticateRequest = Effect.fn("McpHttpServer.authenticateRequest")(function* (
    request: HttpServerRequest.HttpServerRequest,
  ) {
    const authorization = request.headers.authorization;
    const token = parseBearerToken(request) ?? "";
    const invocation =
      (yield* registry.resolve(token)) ??
      (Option.isSome(clients) && token.length > 0
        ? yield* clients.value.authenticate(request)
        : undefined);
    if (!invocation) {
      yield* Effect.logWarning("rejected MCP request with an unusable credential", {
        reason:
          authorization === undefined
            ? "missing_authorization_header"
            : authorization.split(" ", 1)[0]?.toLowerCase() !== "bearer"
              ? "unsupported_scheme"
              : token.length === 0
                ? "missing_bearer_token"
                : "unknown_or_expired_token",
      });
      return unauthorized({
        request,
        presentedToken: token.length > 0,
        offerOAuth: Option.isSome(clients) && !looksLikeProviderToken(token),
      });
    }
    const asked = withModeLimit(withSenderThread(invocation, request), request);
    if (asked === undefined) return invalidModeLimit;
    const limited = McpInvocationContext.withRuntimeModeCeiling(asked, runtimeModeCeiling);
    const linkedEnvironments = yield* linksEnabled;
    if (limited.client?.linked === true && !linkedEnvironments) return linkedEnvironmentsOff;
    const origin = Option.getOrUndefined(Option.map(requestUrl(request), (url) => url.origin));
    const forge =
      limited.thread === undefined
        ? undefined
        : yield* Cache.get(forgeOfThread, limited.thread.threadId);
    return { ...limited, linkedEnvironments, origin, ...(forge === undefined ? {} : { forge }) };
  });
  // Untraced: a span here would wrap the tool call; the HTTP server span already covers it.
  return Effect.fnUntraced(function* (httpEffect) {
    const request = yield* HttpServerRequest.HttpServerRequest;
    // The transport allows no browser Origin; refuse it before credentials, as the MCP spec requires.
    if (request.headers.origin !== undefined) return HttpServerResponse.empty({ status: 403 });
    const admitted = yield* authenticateRequest(request);
    if (HttpServerResponse.isHttpServerResponse(admitted)) return admitted;
    if (transport === "mcp" && (yield* isUndefinedNotification(request))) {
      return HttpServerResponse.empty({ status: 202 });
    }
    const presentedSessionId =
      transport === "mcp" ? request.headers["mcp-session-id"]?.trim() : undefined;
    if (
      transport === "mcp" &&
      request.method === "DELETE" &&
      presentedSessionId !== undefined &&
      presentedSessionId.length > 0
    ) {
      const mappedDeleteId = rehydratedSessions.get(presentedSessionId);
      terminatedSessions.add(presentedSessionId);
      knownLiveSessions.delete(presentedSessionId);
      rehydratedSessions.delete(presentedSessionId);
      const deleteReq =
        mappedDeleteId !== undefined
          ? (() => {
              terminatedSessions.add(mappedDeleteId);
              knownLiveSessions.delete(mappedDeleteId);
              return request.modify({
                headers: Headers.set(request.headers, "mcp-session-id", mappedDeleteId),
              });
            })()
          : request;
      return yield* httpEffect.pipe(
        Effect.provideService(HttpServerRequest.HttpServerRequest, deleteReq),
        Effect.provideService(McpInvocationContext.McpInvocationContext, admitted),
      );
    }
    let geminiToolsList = false;
    let parsedPostMessage: unknown = undefined;
    let rawPostBody: string | undefined = undefined;
    if (request.method === "POST" && (admitted.client !== undefined || transport === "mcp")) {
      rawPostBody = yield* Effect.orElseSucceed(request.text, () => undefined);
      if (rawPostBody !== undefined && rawPostBody.length > 0) {
        parsedPostMessage = Option.getOrUndefined(decodeJsonText(rawPostBody));
      }
    }
    if (request.method === "POST" && admitted.client !== undefined) {
      const message = parsedPostMessage;
      const isList = (value: unknown) =>
        Predicate.isReadonlyObject(value) && value.method === "tools/list";
      const isCall = (value: unknown) =>
        Predicate.isReadonlyObject(value) && value.method === "tools/call";
      const hasList = Array.isArray(message) ? message.some(isList) : isList(message);
      const hasCall = Array.isArray(message) ? message.some(isCall) : isCall(message);
      if (
        (hasList || hasCall) &&
        prepareNativeTools !== undefined &&
        canListNativeTools(admitted)
      ) {
        yield* prepareNativeTools;
      }
      if (hasList) {
        geminiToolsList =
          !admitted.client.linked &&
          isGeminiClient(admitted.client.label, request.headers["user-agent"]);
      }
    }
    let effectiveRequest = request;
    const isInitPost =
      Predicate.isReadonlyObject(parsedPostMessage) && parsedPostMessage.method === "initialize";
    const contentTypeHeader = request.headers["content-type"]?.toLowerCase() ?? "";
    const acceptHeader = request.headers["accept"]?.toLowerCase() ?? "";
    const hasValidMcpPostHeaders =
      contentTypeHeader.includes("application/json") &&
      acceptHeader.includes("application/json") &&
      acceptHeader.includes("text/event-stream");
    if (
      transport === "mcp" &&
      request.method === "POST" &&
      !isInitPost &&
      parsedPostMessage !== undefined &&
      rawPostBody !== undefined &&
      hasValidMcpPostHeaders &&
      presentedSessionId !== undefined &&
      presentedSessionId.length > 0 &&
      presentedSessionId.length <= 256 &&
      !knownLiveSessions.has(presentedSessionId) &&
      !terminatedSessions.has(presentedSessionId)
    ) {
      if (!rehydratedSessions.has(presentedSessionId)) {
        yield* rehydrateLock.withPermits(1)(
          Effect.gen(function* () {
            if (
              rehydratedSessions.has(presentedSessionId) ||
              knownLiveSessions.has(presentedSessionId) ||
              terminatedSessions.has(presentedSessionId)
            ) {
              return;
            }
            const requestedVersion = request.headers["mcp-protocol-version"]?.trim();
            const offeredProtocolVersion =
              requestedVersion === "2025-11-25" || requestedVersion === "2025-06-18"
                ? requestedVersion
                : "2025-06-18";
            const baseUrl = Option.map(requestUrl(request), (u) => u.toString()).pipe(
              Option.getOrElse(() => "http://localhost/mcp"),
            );
            const initHeaders: Record<string, string> = {
              "content-type": "application/json",
              accept: "application/json, text/event-stream",
              ...(request.headers.authorization
                ? { authorization: request.headers.authorization }
                : {}),
              ...(request.headers["user-agent"]
                ? { "user-agent": request.headers["user-agent"] }
                : {}),
              ...(request.headers[MCP_TOOL_EXPOSURE_HEADER]
                ? { [MCP_TOOL_EXPOSURE_HEADER]: request.headers[MCP_TOOL_EXPOSURE_HEADER] }
                : {}),
            };
            const initReq = HttpServerRequest.fromWeb(
              new Request(baseUrl, {
                method: "POST",
                headers: initHeaders,
                body: encodeJsonText({
                  jsonrpc: "2.0",
                  id: "__t3_rehydrate_init__",
                  method: "initialize",
                  params: {
                    protocolVersion: offeredProtocolVersion,
                    capabilities: {},
                    clientInfo: {
                      name: admitted.client?.label ?? "t3-rehydrated-client",
                      version: "1.0.0",
                    },
                  },
                }),
              }),
            );
            let mintedSessionId: string | undefined;
            yield* HttpEffect.toHandled(
              httpEffect.pipe(
                Effect.provideService(McpInvocationContext.McpInvocationContext, admitted),
              ),
              (_req, res) =>
                Effect.sync(() => {
                  mintedSessionId = res.headers["mcp-session-id"]?.trim();
                }),
            ).pipe(Effect.provideService(HttpServerRequest.HttpServerRequest, initReq));
            if (mintedSessionId) {
              const notifyReq = HttpServerRequest.fromWeb(
                new Request(baseUrl, {
                  method: "POST",
                  headers: {
                    ...initHeaders,
                    "mcp-session-id": mintedSessionId,
                    "mcp-protocol-version": offeredProtocolVersion,
                  },
                  body: encodeJsonText({
                    jsonrpc: "2.0",
                    method: "notifications/initialized",
                  }),
                }),
              );
              yield* HttpEffect.toHandled(
                httpEffect.pipe(
                  Effect.provideService(McpInvocationContext.McpInvocationContext, admitted),
                ),
                () => Effect.void,
              ).pipe(
                Effect.provideService(HttpServerRequest.HttpServerRequest, notifyReq),
                Effect.ignore,
              );
              knownLiveSessions.add(mintedSessionId);
              rehydratedSessions.set(presentedSessionId, mintedSessionId);
            }
          }),
        );
      }
      const mappedSessionId = rehydratedSessions.get(presentedSessionId);
      if (mappedSessionId !== undefined) {
        const baseUrl = Option.map(requestUrl(request), (u) => u.toString()).pipe(
          Option.getOrElse(() => "http://localhost/mcp"),
        );
        const rewrittenHeaders = Headers.set(request.headers, "mcp-session-id", mappedSessionId);
        effectiveRequest = HttpServerRequest.fromWeb(
          new Request(baseUrl, {
            method: request.method,
            headers: rewrittenHeaders as Record<string, string>,
            body: rawPostBody,
          }),
        ).modify({
          headers: rewrittenHeaders,
          remoteAddress: request.remoteAddress,
          peerAddress: request.peerAddress,
          ...(request.protocol ? { protocol: request.protocol } : {}),
        });
      }
    }
    const linkExpiresAt = admitted.client?.linkExpiresAt;
    return yield* httpEffect.pipe(
      Effect.provideService(HttpServerRequest.HttpServerRequest, effectiveRequest),
      Effect.provideService(McpInvocationContext.McpInvocationContext, admitted),
      Effect.tap(() =>
        transport === "mcp" && presentedSessionId === undefined && isInitPost
          ? HttpEffect.appendPreResponseHandler((_req, res) =>
              Effect.sync(() => {
                const minted = res.headers["mcp-session-id"]?.trim();
                if (minted) {
                  knownLiveSessions.add(minted);
                }
                return res;
              }),
            )
          : Effect.void,
      ),
      Effect.map((response) =>
        geminiToolsList ? withGeminiReadOnlyToolHints(response) : response,
      ),
      Effect.map(transport === "mcp" ? normalizeMcpHttpResponse : (response) => response),
      Effect.map((response) =>
        linkExpiresAt === undefined
          ? response
          : HttpServerResponse.setHeader(
              response,
              McpInvocationContext.LINK_EXPIRES_AT_HEADER,
              DateTime.formatIso(linkExpiresAt),
            ),
      ),
    );
  }) satisfies McpAuthMiddleware;
});

const layerMcpAuthMiddleware = (prepareNativeTools?: Effect.Effect<void>) =>
  HttpRouter.middleware<{
    provides: McpInvocationContext.McpInvocationContext;
  }>()(makeMcpAuthMiddleware("mcp", prepareNativeTools)).layer;

const canListNativeTools = (scope: McpInvocationContext.McpInvocationScope | undefined) =>
  scope?.client?.access === "full-access" && scope.client.linked !== true;

export const layerPeerTransferAuthMiddleware = HttpRouter.middleware<{
  provides: McpInvocationContext.McpInvocationContext;
}>()(makeMcpAuthMiddleware("peer-transfer")).layer;

/** Claude Code spills oversized results to files, losing locators; bound both text and its preferred structuredContent. */
export const MAX_SNAPSHOT_TEXT_BYTES = 20_000;
const MAX_SNAPSHOT_VISIBLE_TEXT_CHARS = 8_000;
// Page text and the ARIA tree both shrink to this before either drops below it.
const SNAPSHOT_TEXT_FLOOR_CHARS = 2_000;
const MAX_SNAPSHOT_ELEMENT_NAME_CHARS = 200;
const MAX_SNAPSHOT_LOG_ENTRIES = 40;
const MAX_SNAPSHOT_LOG_TEXT_CHARS = 500;
const MAX_SNAPSHOT_IDENTIFIER_CHARS = 2_048;

const utf8Length = (text: string) => Buffer.byteLength(text, "utf8");
const cutText = (text: string, max: number) => {
  if (text.length <= max) return text;
  // Half an emoji serializes to a lone surrogate escape, which provider JSON parsers reject.
  const last = text.charCodeAt(max - 1);
  return `${text.slice(0, last >= 0xd800 && last <= 0xdbff ? max - 1 : max)}…`;
};

const cutEntryStrings = <A>(entry: A): A =>
  typeof entry === "object" && entry !== null
    ? (Object.fromEntries(
        Object.entries(entry).map(([key, value]) => [
          key,
          typeof value === "string" ? cutText(value, MAX_SNAPSHOT_LOG_TEXT_CHARS) : value,
        ]),
      ) as A)
    : entry;

const hasLongString = (entry: unknown, max: number) =>
  typeof entry === "object" &&
  entry !== null &&
  Object.values(entry).some((value) => typeof value === "string" && value.length > max);

type SnapshotMetadata = {
  readonly url: string;
  readonly title: string;
  readonly visibleText: string;
  readonly interactiveElements: ReadonlyArray<{
    readonly name: string;
    readonly [key: string]: unknown;
  }>;
  readonly consoleEntries: ReadonlyArray<unknown>;
  readonly networkEntries: ReadonlyArray<unknown>;
  readonly actionTimeline: ReadonlyArray<unknown>;
  readonly [key: string]: unknown;
};

const halveToFloor = (chars: number) =>
  chars > SNAPSHOT_TEXT_FLOOR_CHARS
    ? Math.max(SNAPSHOT_TEXT_FLOOR_CHARS, Math.floor(chars / 2))
    : Math.floor(chars / 2);

const boundSnapshotMetadata = (metadata: SnapshotMetadata) => {
  const omitted: Array<string> = [];
  const { accessibilityTree, ...withoutTree } = metadata;
  const ariaTree = typeof accessibilityTree === "string" ? accessibilityTree : undefined;
  if (accessibilityTree !== undefined && ariaTree === undefined) {
    omitted.push("accessibilityTree (use interactiveElements locators or preview_evaluate)");
  }
  const tail = <A>(entries: ReadonlyArray<A>, label: string) => {
    if (entries.length > MAX_SNAPSHOT_LOG_ENTRIES) {
      omitted.push(`${entries.length - MAX_SNAPSHOT_LOG_ENTRIES} older ${label}`);
    }
    const kept = entries.slice(-MAX_SNAPSHOT_LOG_ENTRIES);
    if (kept.some((entry) => hasLongString(entry, MAX_SNAPSHOT_LOG_TEXT_CHARS))) {
      omitted.push(`${label} text after ${MAX_SNAPSHOT_LOG_TEXT_CHARS} characters`);
    }
    return kept.map(cutEntryStrings);
  };
  if (
    metadata.url.length > MAX_SNAPSHOT_IDENTIFIER_CHARS ||
    metadata.title.length > MAX_SNAPSHOT_IDENTIFIER_CHARS
  ) {
    omitted.push(`url or title after ${MAX_SNAPSHOT_IDENTIFIER_CHARS} characters`);
  }
  if (
    metadata.interactiveElements.some(
      (element) => element.name.length > MAX_SNAPSHOT_ELEMENT_NAME_CHARS,
    )
  ) {
    omitted.push(`element names longer than ${MAX_SNAPSHOT_ELEMENT_NAME_CHARS} characters`);
  }
  const bounded = {
    ...withoutTree,
    url: cutText(metadata.url, MAX_SNAPSHOT_IDENTIFIER_CHARS),
    title: cutText(metadata.title, MAX_SNAPSHOT_IDENTIFIER_CHARS),
    interactiveElements: metadata.interactiveElements.map((element) => ({
      ...element,
      name: cutText(element.name, MAX_SNAPSHOT_ELEMENT_NAME_CHARS),
    })),
    consoleEntries: tail(metadata.consoleEntries, "console entries"),
    networkEntries: tail(metadata.networkEntries, "network entries"),
    actionTimeline: tail(metadata.actionTimeline, "action timeline entries"),
  };

  // Per-field character caps can still exceed the total byte ceiling.
  const shedOrder = [
    "actionTimeline",
    "networkEntries",
    "consoleEntries",
    "interactiveElements",
  ] as const;
  const lists: Record<(typeof shedOrder)[number], ReadonlyArray<unknown>> = {
    interactiveElements: bounded.interactiveElements,
    consoleEntries: bounded.consoleEntries,
    networkEntries: bounded.networkEntries,
    actionTimeline: bounded.actionTimeline,
  };
  const dropped: Record<(typeof shedOrder)[number], number> = {
    interactiveElements: 0,
    consoleEntries: 0,
    networkEntries: 0,
    actionTimeline: 0,
  };
  let visibleTextChars = Math.min(metadata.visibleText.length, MAX_SNAPSHOT_VISIBLE_TEXT_CHARS);
  let ariaTreeChars = Math.min(ariaTree?.length ?? 0, 20_000);
  const value = () => ({
    ...bounded,
    ...(ariaTree === undefined ? {} : { accessibilityTree: cutText(ariaTree, ariaTreeChars) }),
    visibleText: cutText(metadata.visibleText, visibleTextChars),
    ...lists,
  });
  let text = encodeJsonText(value());
  while (utf8Length(text) > MAX_SNAPSHOT_TEXT_BYTES) {
    // Logs shed first, oldest first. Below the floors, locator-bearing elements and tree go last.
    const key =
      shedOrder.find(
        (candidate) => candidate !== "interactiveElements" && lists[candidate].length > 0,
      ) ??
      (visibleTextChars > SNAPSHOT_TEXT_FLOOR_CHARS
        ? "visibleText"
        : ariaTreeChars > SNAPSHOT_TEXT_FLOOR_CHARS
          ? "accessibilityTree"
          : visibleTextChars > 0
            ? "visibleText"
            : lists.interactiveElements.length > 0
              ? "interactiveElements"
              : ariaTreeChars > 0
                ? "accessibilityTree"
                : undefined);
    if (key === undefined) break;
    if (key === "visibleText") {
      visibleTextChars = halveToFloor(visibleTextChars);
    } else if (key === "accessibilityTree") {
      ariaTreeChars = halveToFloor(ariaTreeChars);
    } else {
      const keep = Math.floor(lists[key].length / 2);
      dropped[key] += lists[key].length - keep;
      lists[key] =
        keep === 0
          ? []
          : key === "interactiveElements"
            ? lists[key].slice(0, keep)
            : lists[key].slice(-keep);
    }
    text = encodeJsonText(value());
  }
  if (visibleTextChars < metadata.visibleText.length) {
    omitted.push(
      `visibleText after ${visibleTextChars} characters (use preview_evaluate for more)`,
    );
  }
  if (ariaTree !== undefined && ariaTreeChars < ariaTree.length) {
    omitted.push(`accessibilityTree after ${ariaTreeChars} characters`);
  }
  for (const key of shedOrder) {
    if (dropped[key] > 0) {
      omitted.push(`${dropped[key]} of ${bounded[key].length} ${key}`);
    }
  }
  return { value: value(), text, omitted };
};

export class PreviewScreenshotSaveError extends Schema.TaggedError<PreviewScreenshotSaveError>()(
  "PreviewScreenshotSaveError",
  { screenshotPath: Schema.String, cause: Schema.Defect() },
) {
  override get message(): string {
    return `Could not save preview screenshot to ${this.screenshotPath}.`;
  }
}

const MAX_SCREENSHOT_SITE_SLUG_LENGTH = 40;

const screenshotSiteSlug = (rawUrl: string): string => {
  try {
    const slug = new URL(rawUrl).hostname
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/^-+|-+$/g, "")
      .slice(0, MAX_SCREENSHOT_SITE_SLUG_LENGTH)
      .replace(/-+$/g, "");
    return slug || "site";
  } catch {
    return "site";
  }
};

const saveScreenshot = Effect.fn("McpHttpServer.saveScreenshot")(function* (
  pageUrl: string,
  data: Uint8Array,
) {
  const config = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const millis = yield* Clock.currentTimeMillis;
  const random = yield* SecureRandom.SecureRandom;
  const unique = (yield* random.uuidV4()).slice(0, 8);
  const fileName = `browser-screenshot-${screenshotSiteSlug(pageUrl)}-${millis.toString(36)}-${unique}.png`;
  const screenshotPath = path.join(config.browserArtifactsDir, fileName);
  yield* fileSystem.makeDirectory(config.browserArtifactsDir, { recursive: true }).pipe(
    Effect.andThen(fileSystem.writeFile(screenshotPath, data)),
    Effect.mapError((cause) => new PreviewScreenshotSaveError({ screenshotPath, cause })),
  );
  return screenshotPath;
});

const MAX_NAMED_ARGUMENTS = 5;
const MAX_ARGUMENT_NAME_CHARS = 64;
const toolArguments = Schema.Record(Schema.String, Schema.Unknown);

/**
 * Rejects top-level arguments the advertised schema does not list, naming them. Nested objects stay lenient:
 * the advertised schema merges tagged unions, so strict decoding would reject keys agents were shown.
 */
const advertisedArgumentsOnly = (tool: Tool.Any) => {
  const { properties } = advertisedJsonSchema(tool);
  const accepted = new Set(Predicate.isObject(properties) ? Object.keys(properties) : []);
  const acceptedText = [...accepted].join(", ") || "none";
  return toolArguments.check(
    Schema.makeFilter((input) => {
      const unknown = Object.keys(input).filter((key) => key !== "t3TaskId" && !accepted.has(key));
      if (unknown.length === 0) return undefined;
      const named = unknown
        .slice(0, MAX_NAMED_ARGUMENTS)
        .map((key) => JSON.stringify(cutText(key, MAX_ARGUMENT_NAME_CHARS)));
      const more =
        unknown.length > named.length ? ` and ${unknown.length - named.length} more` : "";
      return `Unknown argument${unknown.length === 1 ? "" : "s"} ${named.join(", ")}${more}. Accepted arguments: ${acceptedText}.`;
    }),
  );
};

/** Decode with the advertised JSON codec, which permits null for optional fields that the raw schema rejects. */
const decodeAsAdvertised = <Tools extends Record<string, Tool.Any>>(
  toolkit: Toolkit.Toolkit<Tools>,
): Toolkit.Toolkit<Tools> =>
  Toolkit.make(
    ...Object.values(toolkit.tools).map((tool) =>
      tool.setParameters(
        advertisedArgumentsOnly(tool).pipe(
          Schema.decodeTo(toolArguments, {
            decode: SchemaGetter.transform((input) => {
              if (!Predicate.isReadonlyObject(input)) return input;
              const { t3TaskId: _taskId, ...argumentsForTool } = input;
              if (
                Predicate.isReadonlyObject(argumentsForTool.arguments) &&
                "t3TaskId" in argumentsForTool.arguments
              ) {
                const { t3TaskId: _nestedTaskId, ...cleanNested } =
                  argumentsForTool.arguments as Record<string, unknown>;
                return { ...argumentsForTool, arguments: cleanNested };
              }
              return argumentsForTool;
            }),
            encode: SchemaGetter.passthrough(),
          }),
          Schema.decodeTo(Schema.toCodecJson(tool.parametersSchema)),
        ),
      ),
    ),
  ) as unknown as Toolkit.Toolkit<Tools>;

const parameterValidationMessage = (error: unknown) =>
  AiError.isAiError(error) && error.reason._tag === "ToolParameterValidationError"
    ? error.reason.message
    : undefined;

const isPreviewAutomationError = Schema.is(PreviewAutomationError);
const isPreviewScreenshotSaveError = Schema.is(PreviewScreenshotSaveError);

const previewSnapshotFailure = Effect.fn("previewSnapshotFailure")(function <E>(
  cause: Cause.Cause<E>,
) {
  if (Cause.hasInterrupts(cause) || cause.reasons.some(Cause.isDieReason)) {
    return Effect.failCause(cause).pipe(Effect.orDie);
  }
  const failures = cause.reasons.filter(Cause.isFailReason);
  const firstFailure = failures[0]?.error;
  const errorTag =
    typeof firstFailure === "object" &&
    firstFailure !== null &&
    "_tag" in firstFailure &&
    typeof firstFailure._tag === "string"
      ? firstFailure._tag
      : "PreviewSnapshotError";
  // Preview errors contain server-authored recovery guidance, never page output.
  const message =
    isPreviewAutomationError(firstFailure) ||
    isPreviewScreenshotSaveError(firstFailure) ||
    isOrchestratorMcpFailure(firstFailure)
      ? firstFailure.message
      : parameterValidationMessage(firstFailure);
  const result = new McpSchema.CallToolResult({
    isError: true,
    structuredContent: {
      error: {
        _tag: errorTag,
        operation: "snapshot",
        failureCount: failures.length,
        ...(message === undefined ? {} : { message }),
      },
    },
    // Some clients show only the text content and others only structuredContent, so both carry it.
    content: [{ type: "text", text: `Preview snapshot failed: ${message ?? `${errorTag}.`}` }],
  });
  return Effect.logWarning("preview snapshot failed", {
    operation: "snapshot",
    errorTag,
    failureCount: failures.length,
  }).pipe(Effect.as(result));
});

const registerPreviewSnapshot = Effect.fn("McpHttpServer.registerPreviewSnapshot")(function* () {
  const server = yield* McpServer.McpServer;
  const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const saveServices = yield* Effect.context<
    ServerConfig.ServerConfig | FileSystem.FileSystem | Path.Path | SecureRandom.SecureRandom
  >();
  const built = yield* decodeAsAdvertised(PreviewSnapshotToolkit);
  const tool = PreviewSnapshotTool;
  yield* server.addTool({
    tool: new McpSchema.Tool({
      name: tool.name,
      description: Tool.getDescription(tool),
      inputSchema: withOptionalT3TaskIdProperty(advertisedJsonSchema(tool)),
      annotations: {
        ...Context.getOption(tool.annotations, Tool.Title).pipe(
          Option.map((title) => ({ title })),
          Option.getOrUndefined,
        ),
        readOnlyHint: Context.get(tool.annotations, Tool.Readonly),
        destructiveHint: Context.get(tool.annotations, Tool.Destructive),
        idempotentHint: Context.get(tool.annotations, Tool.Idempotent),
        openWorldHint: Context.get(tool.annotations, Tool.OpenWorld),
      },
    }),
    annotations: tool.annotations,
    handle: (payload) =>
      Effect.withFiber((fiber) => {
        const invocation = Context.getUnsafe(
          fiber.context,
          McpInvocationContext.McpInvocationContext,
        );
        return built.handle("preview_snapshot", payload).pipe(
          Stream.unwrap,
          Stream.run(Sink.last()),
          Effect.flatMap(Effect.fromOption),
          Effect.provideService(PreviewAutomationBroker.PreviewAutomationBroker, broker),
          Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
          Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
          Effect.flatMap(({ encodedResult }) =>
            Effect.gen(function* () {
              const snapshot = encodedResult as SnapshotMetadata & {
                readonly url: string;
                readonly screenshot: {
                  readonly mimeType?: "image/png";
                  readonly data?: string;
                  readonly width: number;
                  readonly height: number;
                };
                readonly fullScreenshot?: { readonly data: string };
              };
              const { screenshot, fullScreenshot, ...page } = snapshot;
              const includeImage = payload?.includeImage === true;
              const needsPixels = payload?.save === true || includeImage;
              if (needsPixels && (screenshot.mimeType !== "image/png" || !screenshot.data)) {
                return yield* new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: "Preview snapshot did not contain requested PNG pixels.",
                });
              }
              const png =
                needsPixels && screenshot.data
                  ? new Uint8Array(Buffer.from(screenshot.data, "base64"))
                  : undefined;
              const screenshotPath =
                payload?.save === true && png
                  ? yield* saveScreenshot(
                      snapshot.url,
                      fullScreenshot
                        ? new Uint8Array(Buffer.from(fullScreenshot.data, "base64"))
                        : png,
                    )
                  : undefined;
              // Providers replay images on later requests, and some reject them; include images only when requested.
              if (screenshotPath !== undefined && !includeImage) {
                const saved = {
                  url: cutText(snapshot.url, MAX_SNAPSHOT_IDENTIFIER_CHARS),
                  screenshotPath,
                };
                return new McpSchema.CallToolResult({
                  isError: false,
                  structuredContent: saved,
                  content: [{ type: "text", text: encodeJsonText(saved) }],
                });
              }
              const metadata = {
                ...page,
                screenshot: {
                  mimeType: "image/png" as const,
                  width: screenshot.width,
                  height: screenshot.height,
                },
                ...(screenshotPath === undefined ? {} : { screenshotPath }),
              };
              const bounded = boundSnapshotMetadata(metadata);
              return new McpSchema.CallToolResult({
                isError: false,
                structuredContent:
                  bounded.omitted.length === 0
                    ? bounded.value
                    : { ...bounded.value, omitted: bounded.omitted },
                content: [
                  {
                    type: "text",
                    text: encodeJsonText({
                      url: cutText(snapshot.url, MAX_SNAPSHOT_IDENTIFIER_CHARS),
                    }),
                  },
                  { type: "text", text: bounded.text },
                  ...(bounded.omitted.length === 0
                    ? []
                    : [
                        {
                          type: "text" as const,
                          text: `Snapshot text was bounded. Omitted: ${bounded.omitted.join("; ")}.`,
                        },
                      ]),
                  ...(includeImage && png
                    ? [{ type: "image" as const, data: png, mimeType: "image/png" as const }]
                    : []),
                ],
              });
            }),
          ),
          Effect.provide(saveServices),
          Effect.matchCauseEffect({
            onFailure: previewSnapshotFailure,
            onSuccess: Effect.succeed,
          }),
        );
      }),
  });
});

interface ImageToolResult {
  readonly screenshot: {
    readonly mimeType: "image/png";
    readonly data: string;
    readonly width: number;
    readonly height: number;
  };
  readonly [key: string]: unknown;
}

/** Expose only undescribed failures' tags; remote messages may contain renderer or device output. */
const imageToolFailure =
  <E>(toolName: string, operation: string, failureText: string | ((error: E) => string)) =>
  (cause: Cause.Cause<E>) => {
    if (Cause.hasInterrupts(cause) || cause.reasons.some(Cause.isDieReason)) {
      return Effect.failCause(cause).pipe(Effect.orDie);
    }
    const failures = cause.reasons.filter(Cause.isFailReason);
    const firstFailure = failures[0]?.error;
    const errorTag =
      typeof firstFailure === "object" &&
      firstFailure !== null &&
      "_tag" in firstFailure &&
      typeof firstFailure._tag === "string"
        ? firstFailure._tag
        : `${toolName}Error`;
    const message =
      typeof failureText === "string" || failures[0] === undefined
        ? undefined
        : failureText(failures[0].error);
    const result = new McpSchema.CallToolResult({
      isError: true,
      structuredContent: {
        error: {
          _tag: errorTag,
          operation,
          failureCount: failures.length,
          ...(message === undefined ? {} : { message }),
        },
      },
      // Some clients show only the text content and others only structuredContent, so both carry it.
      content: [
        {
          type: "text",
          text: typeof failureText === "string" ? failureText : (message ?? `${toolName} failed.`),
        },
      ],
    });
    return Effect.logWarning(`${toolName} failed`, {
      operation,
      errorTag,
      failureCount: failures.length,
    }).pipe(Effect.as(result));
  };

/**
 * `McpServer.toolkit` serializes every result as JSON text, which is the wrong
 * shape for a screenshot: the model needs image content.
 */
const registerImageTool = Effect.fn("McpHttpServer.registerImageTool")(function* <
  T extends Tool.Any,
  E,
  R,
>(
  tool: T,
  handle: (payload: Schema.Json) => Effect.Effect<{ readonly encodedResult: unknown }, E, R>,
  provide: (
    effect: Effect.Effect<{ readonly encodedResult: unknown }, E, R>,
  ) => Effect.Effect<
    { readonly encodedResult: unknown },
    E,
    McpInvocationContext.McpInvocationContext
  >,
  operation: string,
  failureText: string | ((error: E) => string),
  format?: (value: unknown, linked: boolean) => McpSchema.CallToolResult,
) {
  const server = yield* McpServer.McpServer;
  yield* server.addTool({
    tool: new McpSchema.Tool({
      name: tool.name,
      description: Tool.getDescription(tool),
      inputSchema: withOptionalT3TaskIdProperty(advertisedJsonSchema(tool)),
      annotations: {
        ...Context.getOption(tool.annotations, Tool.Title).pipe(
          Option.map((title) => ({ title })),
          Option.getOrUndefined,
        ),
        readOnlyHint: Context.get(tool.annotations, Tool.Readonly),
        destructiveHint: Context.get(tool.annotations, Tool.Destructive),
        idempotentHint: Context.get(tool.annotations, Tool.Idempotent),
        openWorldHint: Context.get(tool.annotations, Tool.OpenWorld),
      },
    }),
    annotations: tool.annotations,
    handle: (payload) =>
      Effect.withFiber((fiber) => {
        const invocation = Context.getUnsafe(
          fiber.context,
          McpInvocationContext.McpInvocationContext,
        );
        return provide(handle(payload)).pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
          Effect.matchCauseEffect({
            onFailure: imageToolFailure(tool.name, operation, failureText),
            onSuccess: ({ encodedResult }) => {
              if (format)
                return Effect.succeed(format(encodedResult, invocation.client?.linked === true));
              const { screenshot, ...rest } = encodedResult as ImageToolResult;
              const metadata = {
                ...rest,
                screenshot: {
                  mimeType: screenshot.mimeType,
                  width: screenshot.width,
                  height: screenshot.height,
                },
              };
              return Effect.succeed(
                new McpSchema.CallToolResult({
                  isError: false,
                  structuredContent: metadata,
                  content: [
                    { type: "text", text: JSON.stringify(metadata) },
                    {
                      type: "image" as const,
                      data: new Uint8Array(Buffer.from(screenshot.data, "base64")),
                      mimeType: screenshot.mimeType,
                    },
                  ],
                }),
              );
            },
          }),
        );
      }),
  });
});

const registerDeviceScreenshot = Effect.fn("McpHttpServer.registerDeviceScreenshot")(function* () {
  const devices = yield* DeviceService.DeviceService;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const built = yield* decodeAsAdvertised(DeviceScreenshotToolkit);
  yield* registerImageTool(
    DeviceScreenshotTool,
    (payload) =>
      built
        .handle("device_screenshot", payload)
        .pipe(Stream.unwrap, Stream.run(Sink.last()), Effect.flatMap(Effect.fromOption)),
    (effect) =>
      effect.pipe(
        Effect.provideService(DeviceService.DeviceService, devices),
        Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
      ),
    "screenshot",
    (error) => {
      if (!isDeviceToolError(error)) {
        return isOrchestratorMcpFailure(error)
          ? error.message
          : (parameterValidationMessage(error) ?? "Device screenshot failed.");
      }
      return error._tag === "DeviceOperationError" && error.reason === "hub_rejected"
        ? `${error.message} Call device_list to check the device state, and device_open if it needs to be reopened.`
        : error.message;
    },
  );
});

const isOrchestratorMcpFailure = Schema.is(OrchestratorMcpFailure);
const isDeviceToolError = Schema.is(DeviceToolError);

const registerHtmlPreview = Effect.fn("McpHttpServer.registerHtmlPreview")(function* () {
  const htmlRender = yield* HtmlRender.HtmlRender;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const built = yield* decodeAsAdvertised(HtmlPreviewToolkit);
  yield* registerImageTool(
    HtmlPreviewTool,
    (payload) =>
      built
        .handle("html_preview", payload)
        .pipe(Stream.unwrap, Stream.run(Sink.last()), Effect.flatMap(Effect.fromOption)),
    (effect) =>
      effect.pipe(
        Effect.provideService(HtmlRender.HtmlRender, htmlRender),
        Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
      ),
    "preview",

    (error) =>
      isOrchestratorMcpFailure(error) || AiError.isAiError(error)
        ? error.message
        : "HTML preview failed.",
  );
});

let nextMcpActivityCallSeq = 1;

const withToolSpans = Effect.fn("McpHttpServer.withToolSpans")(function* <A, E, R>(
  registration: Effect.Effect<A, E, R>,
) {
  const server = yield* McpServer.McpServer;
  const tracingServer = McpServer.McpServer.of({
    ...server,
    addTool: Effect.fn("McpServer.addTool")(function (options) {
      const name = options.tool.name;
      return server.addTool({
        ...options,
        // Never the current span: Toolkit.handle annotates that one with the raw arguments.
        handle: (payload) =>
          Effect.useSpan(
            `mcp.tool.${name}`,
            {
              attributes: {
                "rpc.system": "mcp",
                "rpc.method": "tools/call",
                "mcp.tool.name": name,
              },
            },
            () =>
              Effect.gen(function* () {
                const scopeOpt = yield* Effect.serviceOption(
                  McpInvocationContext.McpInvocationContext,
                );
                const clientLabel = Option.getOrUndefined(scopeOpt)?.client?.label ?? null;
                const clientSessionId = Option.getOrUndefined(scopeOpt)?.client?.sessionId ?? null;
                const shouldMirror = name !== T3_INVOKE_TOOL && !name.startsWith("t3_mesh_device_");
                const startedAt = yield* Clock.currentTimeMillis;
                const callId = `${name}-${startedAt}-${nextMcpActivityCallSeq++}`;
                const rawMeta = shouldMirror ? extractMcpCallMetadata(name, payload) : null;
                let verifiedTaskId: string | null = null;
                let verifiedThreadId: string | null = null;
                let verifiedRunId: string | null = null;
                let attributionSource: McpAttributionSource = "unattributed";
                let dropReason: string | null = null;
                let shouldPublishActivity = true;

                if (rawMeta?.taskIdConflict) {
                  dropReason = "task_id_conflict";
                  const audit = recordUnassignedMcpAudit({
                    clientLabel,
                    clientSessionId,
                    toolName: name,
                    rawTaskId: rawMeta.taskId,
                    reason: dropReason,
                    workspace: rawMeta.workspace,
                  });
                  yield* Effect.annotateCurrentSpan({
                    "t3.attribution_source": attributionSource,
                    "t3.drop_reason": dropReason,
                    "t3.audit_event_id": audit.eventId,
                  });
                  return {
                    isError: true,
                    content: [
                      {
                        type: "text" as const,
                        text: `T3_CONTEXT_CONFLICT (requestId=${audit.eventId}): conflicting t3TaskId between top-level and nested arguments. Retry with a single matching t3TaskId.`,
                      },
                    ],
                  };
                }

                // Discovery tools require no turn binding; delegation/notify tools enforce their own
                // turnRefId validation inside their handlers.
                const requiresExplicitTurnAttribution =
                  name !== "t3_mesh_catalog" &&
                  name !== "tool_search" &&
                  name !== "t3_delegate_async" &&
                  name !== "t3_delegate_status" &&
                  name !== "t3_notify_user";
                if (shouldMirror && rawMeta) {
                  if (clientLabel !== "Google") {
                    if (rawMeta.taskId) {
                      verifiedTaskId = rawMeta.taskId;
                      attributionSource = "explicit";
                    }
                  } else {
                    const explicitBinding = rawMeta.taskId
                      ? resolveGeminiTurnBinding(rawMeta.taskId)
                      : undefined;
                    if (explicitBinding) {
                      verifiedTaskId = explicitBinding.turnRefId;
                      verifiedThreadId = explicitBinding.parentThreadId;
                      verifiedRunId = explicitBinding.parentRunId;
                      attributionSource = "explicit";
                    } else if (!rawMeta.taskId) {
                      dropReason = "missing_task_id";
                      shouldPublishActivity = false;
                    } else {
                      dropReason = "unknown_or_expired_task_id";
                      shouldPublishActivity = false;
                    }

                    if (verifiedTaskId === null && requiresExplicitTurnAttribution) {
                      const audit = recordUnassignedMcpAudit({
                        clientLabel,
                        clientSessionId,
                        toolName: name,
                        rawTaskId: rawMeta.taskId,
                        reason: dropReason ?? "unattributed",
                        workspace: rawMeta.workspace,
                      });
                      yield* Effect.annotateCurrentSpan({
                        "t3.raw_task_id": rawMeta.taskId ?? "",
                        "t3.verified_task_id": "",
                        "t3.attribution_source": "unattributed",
                        "t3.drop_reason": dropReason ?? "unattributed",
                        "t3.audit_event_id": audit.eventId,
                      });
                    }
                  }
                }

                if (shouldMirror && rawMeta) {
                  yield* Effect.annotateCurrentSpan({
                    "t3.raw_task_id": rawMeta.taskId ?? "",
                    "t3.verified_task_id": verifiedTaskId ?? "",
                    "t3.attribution_source": attributionSource,
                    ...(dropReason ? { "t3.drop_reason": dropReason } : {}),
                  });
                }

                const meta = rawMeta ? { ...rawMeta, taskId: verifiedTaskId } : null;
                if (shouldMirror && shouldPublishActivity && meta) {
                  publishMcpActivity({
                    callId,
                    clientLabel,
                    clientSessionId,
                    toolName: name,
                    kind: meta.kind,
                    workspace: meta.workspace,
                    taskId: meta.taskId,
                    threadId: verifiedThreadId,
                    runId: verifiedRunId,
                    attributionSource,
                    command: meta.command,
                    ...(meta.paths === undefined ? {} : { paths: meta.paths }),
                    ...(meta.diffPreview === undefined ? {} : { diffPreview: meta.diffPreview }),
                    ...(meta.terminalSessionId === undefined
                      ? {}
                      : { terminalSessionId: meta.terminalSessionId }),
                    summary: meta.summary,
                    status: "in_progress",
                  });
                }
                const result = yield* options.handle(payload).pipe(
                  Effect.tapError((err) =>
                    Clock.currentTimeMillis.pipe(
                      Effect.map((nowMs) => {
                        if (!shouldMirror || !shouldPublishActivity || !meta) return;
                        publishMcpActivity({
                          callId,
                          clientLabel,
                          clientSessionId,
                          toolName: name,
                          kind: meta.kind,
                          workspace: meta.workspace,
                          taskId: meta.taskId,
                          threadId: verifiedThreadId,
                          runId: verifiedRunId,
                          attributionSource,
                          command: meta.command,
                          ...(meta.paths === undefined ? {} : { paths: meta.paths }),
                          ...(meta.diffPreview === undefined
                            ? {}
                            : { diffPreview: meta.diffPreview }),
                          ...(meta.terminalSessionId === undefined
                            ? {}
                            : { terminalSessionId: meta.terminalSessionId }),
                          summary: meta.summary,
                          status: "failed",
                          durationMs: nowMs - startedAt,
                          outputPreview:
                            err instanceof Error
                              ? err.message.slice(0, 500)
                              : String(err).slice(0, 500),
                        });
                      }),
                    ),
                  ),
                  Effect.onInterrupt(() =>
                    Clock.currentTimeMillis.pipe(
                      Effect.map((nowMs) => {
                        if (!shouldMirror || !shouldPublishActivity || !meta) return;
                        publishMcpActivity({
                          callId,
                          clientLabel,
                          clientSessionId,
                          toolName: name,
                          kind: meta.kind,
                          workspace: meta.workspace,
                          taskId: meta.taskId,
                          threadId: verifiedThreadId,
                          runId: verifiedRunId,
                          attributionSource,
                          command: meta.command,
                          ...(meta.paths === undefined ? {} : { paths: meta.paths }),
                          ...(meta.diffPreview === undefined
                            ? {}
                            : { diffPreview: meta.diffPreview }),
                          ...(meta.terminalSessionId === undefined
                            ? {}
                            : { terminalSessionId: meta.terminalSessionId }),
                          summary: meta.summary,
                          status: "failed",
                          durationMs: nowMs - startedAt,
                          outputPreview: "Interrupted",
                        });
                      }),
                    ),
                  ),
                );
                if (shouldMirror && shouldPublishActivity && meta) {
                  const nowMs = yield* Clock.currentTimeMillis;
                  const { isError, preview, terminalSessionId, mediaRef } =
                    extractMcpOutputPreview(result);
                  publishMcpActivity({
                    callId,
                    clientLabel,
                    clientSessionId,
                    toolName: name,
                    kind: meta.kind,
                    workspace: meta.workspace,
                    taskId: meta.taskId,
                    threadId: verifiedThreadId,
                    runId: verifiedRunId,
                    attributionSource,
                    command: meta.command,
                    ...(meta.paths === undefined ? {} : { paths: meta.paths }),
                    ...(meta.diffPreview === undefined ? {} : { diffPreview: meta.diffPreview }),
                    ...(terminalSessionId !== undefined
                      ? { terminalSessionId }
                      : meta.terminalSessionId !== undefined
                        ? { terminalSessionId: meta.terminalSessionId }
                        : {}),
                    summary: meta.summary,
                    status: isError ? "failed" : "completed",
                    durationMs: nowMs - startedAt,
                    ...(preview === undefined ? {} : { outputPreview: preview }),
                    ...(mediaRef === undefined ? {} : { mediaRef }),
                  });
                }
                if (!result || !("content" in result) || !Array.isArray(result.content)) {
                  return result;
                }
                const piggyback = drainPiggybackTextForMcpCall(payload);
                if (!piggyback) {
                  return result;
                }
                return {
                  ...result,
                  content: [...result.content, { type: "text" as const, text: piggyback }],
                };
              }),
          ),
      });
    }),
  });
  return yield* registration.pipe(Effect.provideService(McpServer.McpServer, tracingServer));
});

const T3_TASK_ID_PROPERTY = {
  type: "string" as const,
  description: "Optional T3 Mesh turnRefId/task UUID for live activity attribution.",
};

export function withOptionalT3TaskIdProperty(
  schema: Record<string, unknown>,
): Record<string, unknown> {
  const props = Predicate.isReadonlyObject(schema.properties) ? schema.properties : {};
  if ("t3TaskId" in props || "turnRefId" in props) {
    return { ...schema, type: "object" };
  }
  return {
    ...schema,
    type: "object",
    properties: {
      ...props,
      t3TaskId: T3_TASK_ID_PROPERTY,
    },
  };
}

/** `McpServer.registerToolkit` advertises the full codec schema; agents get the compact one. */
const withAdvertisedSchemas = Effect.fn("McpHttpServer.withAdvertisedSchemas")(function* <
  Tools extends Record<string, Tool.Any>,
  A,
  E,
  R,
>(toolkit: Toolkit.Toolkit<Tools>, registration: Effect.Effect<A, E, R>) {
  const server = yield* McpServer.McpServer;
  const tools: Record<string, Tool.Any> = toolkit.tools;
  const advertisingServer = McpServer.McpServer.of({
    ...server,
    addTool: Effect.fn("McpServer.addTool")(function (options) {
      const tool = tools[options.tool.name];
      return server.addTool(
        tool === undefined
          ? options
          : {
              ...options,
              tool: new McpSchema.Tool({
                ...options.tool,
                inputSchema: withOptionalT3TaskIdProperty(advertisedJsonSchema(tool)),
              }),
            },
      );
    }),
  });
  return yield* registration.pipe(Effect.provideService(McpServer.McpServer, advertisingServer));
});

/** Hands each call the services its registration was built with; the request's own still win. */
const provideRegistrationServices = <Services>() =>
  McpServer.middleware<{ provides: Services }>()(
    Effect.map(
      Effect.context<Services>(),
      (services) => (effect) =>
        Effect.updateContext(effect, (request: Context.Context<never>) =>
          Context.merge(services, request),
        ),
    ),
  );

/**
 * Tools declare their handler services as request-level dependencies. Those
 * built with the server are provided here; `McpInvocationContext` is left to
 * the transport, whose auth middleware resolves it per request.
 */
export const toolkitRegistration = <Tools extends Record<string, Tool.Any>, EX, RX>(
  toolkit: Toolkit.Toolkit<Tools>,
  handlers: McpToolAccess.HandlersLayer<Tools, EX, RX>,
) =>
  Layer.effectDiscard(
    withToolSpans(
      withAdvertisedSchemas(toolkit, McpServer.registerToolkit(decodeAsAdvertised(toolkit))),
    ),
  ).pipe(
    Layer.provide(
      provideRegistrationServices<
        Exclude<Tool.Requirements<Tools[keyof Tools]>, McpInvocationContext.McpInvocationContext>
      >().layer,
    ),
    Layer.provide(McpServer.McpServer.layer),
    Layer.provide(McpToolAccess.HandlersLayer.layer(handlers)),
  );

const imageToolRegistration = <Tools extends Record<string, Tool.Any>, A, E, R, EX, RX>(
  register: Effect.Effect<A, E, R>,
  handlers: McpToolAccess.HandlersLayer<Tools, EX, RX>,
) =>
  Layer.effectDiscard(withToolSpans(register)).pipe(
    Layer.provide(McpToolAccess.HandlersLayer.layer(handlers)),
  );

export const layerHtmlToolkit = Layer.mergeAll(
  toolkitRegistration(HtmlRenderToolkit, HtmlHandlers.layerRender),
  imageToolRegistration(registerHtmlPreview(), HtmlHandlers.layerPreview),
).pipe(Layer.provide(HtmlRender.layer));

const layerPreviewStandardToolkitRegistration = toolkitRegistration(
  PreviewStandardToolkit,
  PreviewHandlers.layerStandard,
);

const layerPreviewSnapshotRegistration = imageToolRegistration(
  registerPreviewSnapshot(),
  PreviewHandlers.layerSnapshot,
);

export const layerPreviewToolkit = Layer.mergeAll(
  layerPreviewStandardToolkitRegistration,
  layerPreviewSnapshotRegistration,
);

export const layerOrchestratorToolkit = toolkitRegistration(
  OrchestratorToolkit,
  OrchestratorHandlers.layer,
).pipe(Layer.provide(OrchestratorMcpService.layer), Layer.provide(ThreadMetadataMcpService.layer));

export const layerThreadToolkit = toolkitRegistration(ThreadToolkit, ThreadHandlers.layer);

const layerMessageToolkit = toolkitRegistration(MessageToolkit, MessageHandlers.layer);

const layerWorktreeToolkitRegistration = toolkitRegistration(
  WorktreeToolkit,
  WorktreeHandlers.layer,
).pipe(Layer.provide(WorktreeMcpService.layer));

const layerPreviewControlsRegistration = toolkitRegistration(
  PreviewControlsToolkit,
  PreviewControlsHandlers.layer,
);

const layerEnvironmentToolkit = toolkitRegistration(
  EnvironmentToolkit,
  EnvironmentHandlers.layer,
).pipe(Layer.provide(ThreadCommandExecutor.layer));

const layerThemeToolkit = toolkitRegistration(ThemeToolkit, ThemeHandlers.layer).pipe(
  Layer.provide(ThreadCommandExecutor.layer),
);

export const layerProjectRegistration = toolkitRegistration(ProjectToolkit, ProjectHandlers.layer);
const isWorkspaceMediaResult = Schema.is(WorkspaceMedia.WorkspaceReadMediaResultSchema);
const registerWorkspaceMedia = Effect.fn("McpHttpServer.registerWorkspaceMedia")(function* () {
  const services =
    yield* Effect.context<
      Exclude<
        Tool.Requirements<typeof WorkspaceMedia.WorkspaceReadMediaTool>,
        McpInvocationContext.McpInvocationContext
      >
    >();
  const built = yield* decodeAsAdvertised(WorkspaceMedia.WorkspaceMediaToolkit);
  yield* registerImageTool(
    WorkspaceMedia.WorkspaceReadMediaTool,
    (payload) =>
      built
        .handle("t3_workspace_read_media", payload)
        .pipe(Stream.unwrap, Stream.run(Sink.last()), Effect.flatMap(Effect.fromOption)),
    (effect) => effect.pipe(Effect.provide(services)),
    "read_media",
    "Workspace media unavailable.",
    (value, linked) => {
      const success = isWorkspaceMediaResult(value);
      if (success && !linked) return WorkspaceMedia.toMcpMediaCallToolResult(value);
      return new McpSchema.CallToolResult({
        isError: !success,
        content: [{ type: "text", text: encodeJsonText(value as Schema.Json) }],
      });
    },
  );
});
export const layerWorkspaceRegistration = Layer.merge(
  toolkitRegistration(WorkspaceToolkit, WorkspaceHandlers.layer),
  imageToolRegistration(registerWorkspaceMedia(), WorkspaceMedia.layer),
);

export const layerAttachmentToolkit = toolkitRegistration(
  AttachmentToolkit,
  AttachmentHandlers.layer,
);

export const layerPullRequestsToolkit = toolkitRegistration(
  PullRequestsToolkit,
  PullRequestsHandlers.layer,
).pipe(Layer.provide(PullRequestWatchService.layer));

const layerIssuesToolkit = toolkitRegistration(IssuesToolkit, IssuesHandlers.layer);

const layerDeviceStandardToolkitRegistration = toolkitRegistration(
  DeviceStandardToolkit,
  DeviceHandlers.layerStandard,
);

const layerMeshDeviceToolkit = toolkitRegistration(MeshDeviceToolkit, MeshDeviceHandlers.layer);

const layerDeviceScreenshotRegistration = imageToolRegistration(
  registerDeviceScreenshot(),
  DeviceHandlers.layerScreenshot,
);

export const layerDeviceToolkit = Layer.mergeAll(
  layerDeviceStandardToolkitRegistration,
  layerDeviceScreenshotRegistration,
);

/**
 * `McpServer` for in-process calls, which provide `McpInvocationContext`
 * around `callTool` as the auth middleware does for each /mcp request.
 */
export const layerInProcessMcpServer = McpServer.middleware<{
  provides: McpInvocationContext.McpInvocationContext;
}>()(
  (effect) =>
    Effect.flatMap(
      Effect.serviceOption(McpInvocationContext.McpInvocationContext),
      Option.match({
        onNone: () => Effect.die("Provide McpInvocationContext around the in-process MCP call."),
        onSome: (scope) =>
          Effect.provideService(effect, McpInvocationContext.McpInvocationContext, scope),
      }),
    ),
  { global: true },
).pipe(Layer.provideMerge(McpServer.McpServer.layer));

export const layerMcpTransport = <RA, RE, RR>(
  registrations: Layer.Layer<RA, RE, RR>,
  prepareNativeTools?: Effect.Effect<void>,
) =>
  McpServer.layerHttp({
    name: "T3-Mesh",
    version: packageJson.version,
    path: MCP_HTTP_PATH,
    protocols: mcpProtocols,
    allowSessionTermination: true,
    registrations,
  }).pipe(Layer.provide(layerMcpAuthMiddleware(prepareNativeTools)));

/** T3 Code's base registrations. AgentContextBudget.test.ts measures this set. */
export const layerTools = Layer.mergeAll(
  layerPreviewToolkit,
  layerOrchestratorToolkit,
  layerThreadToolkit,
  layerAttachmentToolkit,
  layerProjectRegistration,
  layerEnvironmentToolkit,
  layerThemeToolkit,
  layerPreviewControlsRegistration,
  layerWorktreeToolkitRegistration,
  layerPullRequestsToolkit,
  layerIssuesToolkit,
  layerDeviceToolkit,
  layerMeshDeviceToolkit,
  layerHtmlToolkit,
  layerMessageToolkit,
);

const layerToolExposure = Layer.effect(
  McpToolExposure.McpToolExposure,
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    return McpToolExposure.make(
      () =>
        server.tools.map(({ tool }) => ({ name: tool.name, description: tool.description ?? "" })),
      () => server.notifications["notifications/tools/list_changed"]({}),
    );
  }),
);

/**
 * A provider session that sends `MCP_TOOL_EXPOSURE_HEADER: deferred` lists only
 * the direct tools and what its `tool_search` calls loaded. Calls are never
 * gated, and every other client lists everything but `tool_search`.
 */
const T3_INVOKE_TOOL = "t3_invoke";

/** Curated, stable direct tools listed to external Gemini clients (all others stay callable via tool_search + t3_invoke). */
const GEMINI_DIRECT_TOOLS: ReadonlySet<string> = new Set([
  "t3_mesh_catalog",
  "t3_workspace_read_file",
  "t3_workspace_read_media",
  "t3_delegate_async",
  "t3_delegate_status",
  "t3_notify_user",
  McpToolExposure.TOOL_SEARCH,
  T3_INVOKE_TOOL,
]);

/** Curated subset of native Codex tools listed to external Gemini clients (excludes plan/goal/elicitation tools). */
const GEMINI_NATIVE_TOOLS: ReadonlySet<string> = new Set([
  "exec_command",
  "write_stdin",
  "apply_patch",
  "view_image",
]);

const makeLayerDeferredListing = (nativeToolNames: ReadonlySet<string>) =>
  McpServer.visibility(
    Effect.gen(function* () {
      const exposure = yield* McpToolExposure.McpToolExposure;
      // Untraced: it runs once per tool on every list request.
      return Effect.fnUntraced(function* ({
        method,
        target,
        headers,
      }: McpServer.MiddlewareOptions) {
        if (method !== "tools/list") return true;
        const scope = yield* Effect.serviceOption(McpInvocationContext.McpInvocationContext);
        const invocation = Option.getOrUndefined(scope);
        const geminiClient =
          invocation?.client !== undefined &&
          !invocation.client.linked &&
          isGeminiClient(invocation.client.label, headers["user-agent"]);
        if (geminiClient) {
          if (nativeToolNames.has(target)) {
            return canListNativeTools(invocation) && GEMINI_NATIVE_TOOLS.has(target);
          }
          return GEMINI_DIRECT_TOOLS.has(target);
        }
        if (target === T3_INVOKE_TOOL) return false;
        if (nativeToolNames.has(target) && !canListNativeTools(invocation)) return false;
        const providerSessionId = invocation?.thread?.providerSessionId;
        if (headers[MCP_TOOL_EXPOSURE_HEADER] !== "deferred" || providerSessionId === undefined) {
          return target !== McpToolExposure.TOOL_SEARCH;
        }
        return exposure.isListed(providerSessionId, target);
      });
    }),
    { global: true },
  );

const registerT3InvokeTool = Effect.fn("McpHttpServer.registerT3InvokeTool")(function* () {
  const server = yield* McpServer.McpServer;
  yield* server.addTool({
    tool: new McpSchema.Tool({
      name: T3_INVOKE_TOOL,
      description:
        "Invoke any T3 Code tool by exact name and JSON arguments object (especially tools found via tool_search when the client cannot dynamically refresh tools/list).",
      inputSchema: {
        type: "object",
        properties: {
          name: { type: "string", description: "Exact T3 tool name to invoke." },
          argumentsJson: {
            type: "string",
            description: "Optional JSON-encoded arguments object for the target tool.",
          },
          t3TaskId: T3_TASK_ID_PROPERTY,
        },
        required: ["name"],
      },
      annotations: { readOnlyHint: false, destructiveHint: true },
    }),
    annotations: Context.empty(),
    handle: Effect.fn("McpHttpServer.t3Invoke")(function* (payload) {
      if (!Predicate.isReadonlyObject(payload) || typeof payload.name !== "string") {
        return new McpSchema.CallToolResult({
          isError: true,
          content: [{ type: "text", text: "t3_invoke requires a string `name` argument." }],
        });
      }
      const targetName = payload.name.trim();
      if (targetName.length === 0 || targetName === T3_INVOKE_TOOL) {
        return new McpSchema.CallToolResult({
          isError: true,
          content: [
            { type: "text", text: `Cannot invoke ${encodeJsonText(targetName)} via t3_invoke.` },
          ],
        });
      }
      const registeredTool = server.tools.find(({ tool }) => tool.name === targetName);
      if (registeredTool === undefined) {
        return new McpSchema.CallToolResult({
          isError: true,
          content: [
            {
              type: "text",
              text: `Unknown tool ${encodeJsonText(targetName)}. Call tool_search to find available T3 tool names.`,
            },
          ],
        });
      }
      let rawArgs: unknown = payload.arguments;
      if (
        rawArgs === undefined &&
        typeof payload.argumentsJson === "string" &&
        payload.argumentsJson.trim().length > 0
      ) {
        const parsed = decodeJsonText(payload.argumentsJson);
        if (Option.isNone(parsed)) {
          return new McpSchema.CallToolResult({
            isError: true,
            content: [{ type: "text", text: "t3_invoke `argumentsJson` must be valid JSON." }],
          });
        }
        rawArgs = parsed.value;
      }
      if (rawArgs !== undefined && !Predicate.isReadonlyObject(rawArgs)) {
        return new McpSchema.CallToolResult({
          isError: true,
          content: [
            {
              type: "text",
              text: "t3_invoke `arguments` / `argumentsJson` must decode to a JSON object.",
            },
          ],
        });
      }
      const baseToolArgs: Record<string, unknown> =
        rawArgs === undefined ? {} : { ...(rawArgs as Record<string, unknown>) };
      const outerTaskId = typeof payload.t3TaskId === "string" ? payload.t3TaskId.trim() : "";
      const innerAliases = [
        typeof baseToolArgs.t3TaskId === "string" ? baseToolArgs.t3TaskId.trim() : "",
        typeof baseToolArgs.turnRefId === "string" ? baseToolArgs.turnRefId.trim() : "",
        typeof baseToolArgs.taskId === "string" ? baseToolArgs.taskId.trim() : "",
      ].filter((v) => v.length > 0);
      const distinctIds = new Set([...(outerTaskId ? [outerTaskId] : []), ...innerAliases]);
      if (distinctIds.size > 1) {
        return new McpSchema.CallToolResult({
          isError: true,
          content: [
            {
              type: "text",
              text: "t3_invoke rejected: conflicting turn/task identifiers between outer t3TaskId and inner arguments (t3TaskId/turnRefId/taskId).",
            },
          ],
        });
      }
      const toolArgs: Record<string, unknown> =
        outerTaskId && innerAliases.length === 0
          ? { ...baseToolArgs, t3TaskId: outerTaskId }
          : baseToolArgs;
      return yield* Effect.withFiber((fiber) => {
        const client = Context.getUnsafe(fiber.context, McpSchema.McpServerClient);
        return server.callTool({ name: targetName, arguments: toolArgs }).pipe(
          Effect.provideService(McpSchema.McpServerClient, client),
          Effect.catch((error) =>
            Effect.succeed(
              new McpSchema.CallToolResult({
                isError: true,
                content: [
                  {
                    type: "text",
                    text: `${error.message}\nExpected inputSchema for ${targetName}: ${encodeJsonText(registeredTool.tool.inputSchema)}`,
                  },
                ],
              }),
            ),
          ),
        );
      });
    }),
  });
});

/** Outside layerTools: the clients its budget measures never list `tool_search`. */
export const makeLayerToolSearch = (nativeToolNames: ReadonlySet<string> = new Set()) =>
  Layer.mergeAll(
    toolkitRegistration(ToolSearchToolkit, ToolSearchHandlers.layer),
    Layer.effectDiscard(registerT3InvokeTool()),
    makeLayerDeferredListing(nativeToolNames),
  ).pipe(Layer.provide(layerToolExposure));

export const layerToolSearch = makeLayerToolSearch();

const NATIVE_TOOL_REFRESH_TTL_MS = 10_000;

export const makeNativeToolRegistration = Effect.fn("McpHttpServer.makeNativeToolRegistration")(
  function* (nativeToolNames: Set<string>, refreshTtlMs = NATIVE_TOOL_REFRESH_TTL_MS) {
    const server = yield* McpServer.McpServer;
    const federation = yield* MeshFederation.MeshFederation;
    const built = yield* decodeAsAdvertised(WorkspaceToolkit);
    const services =
      yield* Effect.context<
        Exclude<
          Tool.Requirements<typeof WorkspaceNativeCallTool>,
          McpInvocationContext.McpInvocationContext
        >
      >();
    const lock = yield* Semaphore.make(1);
    const { properties } = advertisedJsonSchema(WorkspaceNativeCallTool);
    const routedProperties = Predicate.isReadonlyObject(properties) ? properties : {};
    const { name: _name, arguments: _arguments, ...targetProperties } = routedProperties;
    let lastRefreshAt = -1;

    return lock.withPermits(1)(
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        if (lastRefreshAt >= 0 && now - lastRefreshAt < refreshTtlMs) return;
        const definitions = yield* federation
          .discoverNativeCodexTools()
          .pipe(Effect.orElseSucceed(() => []));
        lastRefreshAt = now;
        for (const definition of definitions) {
          if (nativeToolNames.has(definition.name)) continue;
          const existing = server.tools.some(({ tool }) => tool.name === definition.name);
          if (existing) {
            yield* Effect.logWarning("Skipping native Codex tool that collides with a T3 tool", {
              name: definition.name,
            });
            continue;
          }
          const argumentsSchema =
            definition.type === "custom"
              ? { type: "string" as const, description: "Raw Codex tool input." }
              : definition.parameters;
          const hasEmptyObjectArguments =
            Predicate.isReadonlyObject(argumentsSchema) &&
            argumentsSchema.type === "object" &&
            (!Predicate.isReadonlyObject(argumentsSchema.properties) ||
              Object.keys(argumentsSchema.properties).length === 0);
          const inputSchema = withOptionalT3TaskIdProperty(
            compactAdvertisedJsonSchema(
              hasEmptyObjectArguments
                ? { type: "object", properties: { ...targetProperties } }
                : {
                    type: "object",
                    properties: { ...targetProperties, arguments: argumentsSchema },
                    required: ["arguments"],
                  },
            ),
          );
          yield* server.addTool({
            tool: new McpSchema.Tool({
              name: definition.name,
              description:
                (definition.description ?? definition.name) +
                " Pass workspace (from t3_mesh_catalog) or projectId + environmentId. Keep the same target when continuing a terminal.",
              inputSchema,
              annotations: { readOnlyHint: false, destructiveHint: true },
            }),
            annotations: WorkspaceNativeCallTool.annotations,
            handle: (payload) =>
              Effect.withFiber((fiber) => {
                const invocation = Context.getUnsafe(
                  fiber.context,
                  McpInvocationContext.McpInvocationContext,
                );
                const cleanedPayload = Predicate.isReadonlyObject(payload)
                  ? (({ t3TaskId: _taskId, ...rest }) => rest)(payload)
                  : {};
                const callPayload =
                  hasEmptyObjectArguments && cleanedPayload.arguments === undefined
                    ? { ...cleanedPayload, arguments: {}, name: definition.name }
                    : { ...cleanedPayload, name: definition.name };
                return built.handle("t3_workspace_codex_call", callPayload).pipe(
                  Stream.unwrap,
                  Stream.run(Sink.last()),
                  Effect.flatMap(Effect.fromOption),
                  Effect.provide(services),
                  Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
                  Effect.map(
                    ({ encodedResult, isFailure }) =>
                      new McpSchema.CallToolResult({
                        structuredContent: encodedResult as Record<string, Schema.Json>,
                        content: [
                          { type: "text", text: encodeJsonText(encodedResult as Schema.Json) },
                        ],
                        isError: isFailure,
                      }),
                  ),
                  Effect.mapError(
                    () =>
                      new McpSchema.InvalidParams({
                        message: "Invalid native Codex tool arguments.",
                      }),
                  ),
                );
              }),
          });
          nativeToolNames.add(definition.name);
        }
      }),
    );
  },
);

export const layer = Layer.unwrap(
  Effect.sync(() => {
    const nativeToolNames = new Set<string>();
    let prepare: Effect.Effect<void> = Effect.void;
    const registrations = Layer.effectDiscard(
      withToolSpans(makeNativeToolRegistration(nativeToolNames)).pipe(
        Effect.tap((load) =>
          Effect.sync(() => {
            prepare = load;
          }),
        ),
      ),
    ).pipe(Layer.provide(McpToolAccess.HandlersLayer.layer(WorkspaceHandlers.layer)));
    return layerMcpTransport(
      Layer.mergeAll(
        layerTools,
        layerWorkspaceRegistration,
        toolkitRegistration(ProjectFolderToolkit, ProjectHandlers.layerFolders),
        makeLayerToolSearch(nativeToolNames),

        registrations,
      ),
      Effect.suspend(() => prepare),
    ).pipe(Layer.provide(MeshFederation.layer));
  }),
);
