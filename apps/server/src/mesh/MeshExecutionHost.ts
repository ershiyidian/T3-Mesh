import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as NodeSocket from "@effect/platform-node/NodeSocket";
import type { AuthSessionId, EnvironmentId, ProjectId, RuntimeMode } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Socket from "effect/socket/Socket";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { LINK_EXPIRES_AT_HEADER, MODE_LIMIT_HEADER } from "../mcp/McpInvocationContext.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as CodexExecServer from "../provider/CodexExecServer.ts";
import { requestUrl } from "../requestUrl.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  MESH_EXECUTION_DEFAULT_TICKET_TTL_MS,
  MESH_EXECUTION_RESOLVE_PATH,
  MESH_EXECUTION_TICKET_REUSE_MARGIN_MS,
  MESH_EXECUTION_WS_PATH,
  MeshExecutionResolveRequest,
  type MeshExecutionResolveResponse,
  resolveEffectiveExecutionAccess,
} from "./MeshExecutionProtocol.ts";

const TICKET_BYTES = 32;
const DEFAULT_UPSTREAM_OPEN_TIMEOUT = Duration.seconds(5);

export interface MeshExecutionHostOptions {
  readonly ticketClock?: Effect.Effect<number>;
  readonly ticketTtl?: Duration.Input;
  readonly ticketReuseMargin?: Duration.Input;
  readonly upstreamOpenTimeout?: Duration.Input;
}

interface IssuedExecutionTicket {
  readonly ticket: string;
  readonly peerSessionId: AuthSessionId;
  readonly environmentId: EnvironmentId;
  readonly grantedAccess: RuntimeMode;
  readonly execServerGeneration: number;
  readonly allowedProjectIds: ReadonlySet<ProjectId>;
  readonly expiresAtMillis: number;
}

const decodeResolveRequest = Schema.decodeUnknownEffect(MeshExecutionResolveRequest);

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

const jsonResponse = (value: unknown, status = 200, headers?: Readonly<Record<string, string>>) =>
  HttpServerResponse.jsonUnsafe(value, {
    status,
    ...(headers === undefined ? {} : { headers }),
  });

function parseBearerHeader(request: HttpServerRequest.HttpServerRequest): string | null {
  const raw = request.headers.authorization;
  if (typeof raw !== "string") {
    return null;
  }
  const match = /^Bearer\s+(\S+)$/iu.exec(raw.trim());
  if (match === null) {
    return null;
  }
  const token = match[1]?.trim() ?? "";
  return token.length > 0 ? token : null;
}

function isLoopbackExecEndpoint(endpoint: CodexExecServer.CodexExecServerEndpoint): boolean {
  if (!CodexExecServer.isLoopbackHost(endpoint.host)) {
    return false;
  }
  try {
    const parsed = new URL(endpoint.url);
    return parsed.protocol === "ws:" && CodexExecServer.isLoopbackHost(parsed.hostname);
  } catch {
    return false;
  }
}

const pumpReaderToWriter = Effect.fnUntraced(function* (
  reader: Effect.Success<Socket.Socket["reader"]>,
  sink: Socket.Writer,
) {
  while (true) {
    yield* sink.writeAll(yield* reader.pull);
  }
});

export const makeMeshExecutionRoutes = (options: MeshExecutionHostOptions = {}) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const auth = yield* EnvironmentAuth.EnvironmentAuth;
      const serverEnvironment = yield* ServerEnvironment.ServerEnvironment;
      const projects = yield* ProjectService.ProjectService;
      const execServer = yield* CodexExecServer.CodexExecServer;
      const secureRandom = yield* SecureRandom.SecureRandom;
      const serverSettingsOpt = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
      const sessionStoreOpt = yield* Effect.serviceOption(SessionStore.SessionStore);

      const ticketTtlMillis = Math.max(
        1,
        Duration.toMillis(
          Duration.fromInputUnsafe(options.ticketTtl ?? MESH_EXECUTION_DEFAULT_TICKET_TTL_MS),
        ),
      );
      const ticketReuseMarginMillis = Math.min(
        Math.max(
          0,
          Duration.toMillis(
            Duration.fromInputUnsafe(
              options.ticketReuseMargin ?? MESH_EXECUTION_TICKET_REUSE_MARGIN_MS,
            ),
          ),
        ),
        ticketTtlMillis,
      );
      const upstreamOpenTimeout = Duration.fromInputUnsafe(
        options.upstreamOpenTimeout ?? DEFAULT_UPSTREAM_OPEN_TIMEOUT,
      );

      const ticketGate = yield* Semaphore.make(1);
      const ticketsRef = yield* Ref.make(new Map<string, IssuedExecutionTicket>());
      const revokedSessionsRef = yield* Ref.make(new Set<AuthSessionId>());

      if (Option.isSome(sessionStoreOpt)) {
        yield* sessionStoreOpt.value.streamChanges.pipe(
          Stream.runForEach((change) =>
            change.type !== "clientRemoved"
              ? Effect.void
              : ticketGate.withPermits(1)(
                  Effect.gen(function* () {
                    yield* Ref.update(revokedSessionsRef, (current) => {
                      const next = new Set(current);
                      next.add(change.sessionId);
                      return next;
                    });
                    yield* Ref.update(ticketsRef, (current) => {
                      const next = new Map(current);
                      for (const [key, entry] of next.entries()) {
                        if (entry.peerSessionId === change.sessionId) {
                          next.delete(key);
                        }
                      }
                      return next;
                    });
                  }),
                ),
          ),
          Effect.ignoreCause,
          Effect.forkScoped,
        );
      }

      const areLinkedEnvironmentsEnabled = Option.isSome(serverSettingsOpt)
        ? serverSettingsOpt.value.getSettings.pipe(
            Effect.map((settings) => settings.linkedEnvironmentsEnabled),
            Effect.orElseSucceed(() => false),
          )
        : Effect.succeed(true);

      const managedCeiling = Option.isSome(serverSettingsOpt)
        ? serverSettingsOpt.value.managedPolicy?.limits?.maxRuntimeMode
        : undefined;

      const issueOrReuseTicket = Effect.fn("MeshExecutionHost.issueOrReuseTicket")(
        function* (input: {
          readonly peerSessionId: AuthSessionId;
          readonly environmentId: EnvironmentId;
          readonly grantedAccess: RuntimeMode;
          readonly execServerGeneration: number;
          readonly projectId: ProjectId;
          readonly forbiddenToken: string;
        }) {
          return yield* ticketGate.withPermits(1)(
            Effect.gen(function* () {
              const now = yield* options.ticketClock ?? Clock.currentTimeMillis;
              const current = yield* Ref.get(ticketsRef);
              const next = new Map<string, IssuedExecutionTicket>();
              let reusable: IssuedExecutionTicket | undefined;
              for (const [key, entry] of current.entries()) {
                if (entry.expiresAtMillis <= now) {
                  continue;
                }
                next.set(key, entry);
                if (
                  reusable === undefined &&
                  entry.peerSessionId === input.peerSessionId &&
                  entry.environmentId === input.environmentId &&
                  entry.grantedAccess === input.grantedAccess &&
                  entry.execServerGeneration === input.execServerGeneration &&
                  entry.expiresAtMillis - now >= ticketReuseMarginMillis
                ) {
                  reusable = entry;
                }
              }
              if (reusable !== undefined) {
                const updatedProjects = new Set(reusable.allowedProjectIds);
                updatedProjects.add(input.projectId);
                const updated: IssuedExecutionTicket = {
                  ...reusable,
                  allowedProjectIds: updatedProjects,
                };
                next.set(updated.ticket, updated);
                yield* Ref.set(ticketsRef, next);
                return updated;
              }
              let token = Hex.encode(
                yield* secureRandom.randomBytes(TICKET_BYTES).pipe(Effect.orDie),
              );
              while (token === input.forbiddenToken || next.has(token)) {
                token = Hex.encode(
                  yield* secureRandom.randomBytes(TICKET_BYTES).pipe(Effect.orDie),
                );
              }
              const issued: IssuedExecutionTicket = {
                ticket: token,
                peerSessionId: input.peerSessionId,
                environmentId: input.environmentId,
                grantedAccess: input.grantedAccess,
                execServerGeneration: input.execServerGeneration,
                allowedProjectIds: new Set([input.projectId]),
                expiresAtMillis: now + ticketTtlMillis,
              };
              next.set(issued.ticket, issued);
              yield* Ref.set(ticketsRef, next);
              return issued;
            }),
          );
        },
      );

      const handleResolve = Effect.fn("MeshExecutionHost.handleResolve")(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        if (!(yield* areLinkedEnvironmentsEnabled)) {
          return jsonResponse({ error: "Linked environments is disabled on this node." }, 403);
        }

        const authenticated = yield* auth.authenticateMcpClient(request).pipe(Effect.result);
        if (authenticated._tag === "Failure") {
          return jsonResponse({ error: "Authentication required." }, 401);
        }
        const client = authenticated.success;
        if (client.peerLink !== true) {
          return jsonResponse(
            { error: "Only linked peer environments may resolve execution targets." },
            403,
          );
        }

        const rawBody = yield* request.json.pipe(Effect.option);
        if (Option.isNone(rawBody)) {
          return jsonResponse({ error: "Invalid JSON body." }, 400);
        }
        const parsed = yield* decodeResolveRequest(rawBody.value).pipe(Effect.option);
        if (Option.isNone(parsed)) {
          return jsonResponse({ error: "Invalid execution resolve request." }, 400);
        }
        const payload = parsed.value;

        const selfEnvironmentId = yield* serverEnvironment.getEnvironmentId;
        if (payload.expectedEnvironmentId !== selfEnvironmentId) {
          return jsonResponse({ error: "Target environment identity mismatch." }, 409);
        }

        const accessDecision = resolveEffectiveExecutionAccess({
          linkAccess: client.access,
          ...(request.headers[MODE_LIMIT_HEADER] === undefined
            ? {}
            : { modeLimitHeader: request.headers[MODE_LIMIT_HEADER] }),
          ...(managedCeiling === undefined ? {} : { managedCeiling }),
          ...(payload.requestedRuntimeMode === undefined
            ? {}
            : { requestedRuntimeMode: payload.requestedRuntimeMode }),
        });
        if (!accessDecision.ok) {
          return jsonResponse({ error: accessDecision.reason }, accessDecision.status);
        }

        const projectResult = yield* projects.getById(payload.projectId).pipe(Effect.result);
        if (projectResult._tag === "Failure") {
          return jsonResponse({ error: "Failed to query target project." }, 500);
        }
        if (
          Option.isNone(projectResult.success) ||
          projectResult.success.value.workspaceRoot.trim().length === 0
        ) {
          return jsonResponse({ error: "Project not found on target environment." }, 404);
        }

        const endpointResult = yield* execServer.ensureRunning.pipe(Effect.result);
        if (endpointResult._tag === "Failure") {
          return jsonResponse({ error: "Target Codex exec-server is unavailable." }, 503);
        }
        const endpoint = endpointResult.success;
        if (!isLoopbackExecEndpoint(endpoint)) {
          return jsonResponse({ error: "Target Codex exec-server is not bound to loopback." }, 503);
        }

        const issued = yield* issueOrReuseTicket({
          peerSessionId: client.sessionId,
          environmentId: selfEnvironmentId,
          grantedAccess: accessDecision.grantedAccess,
          execServerGeneration: endpoint.generation,
          projectId: payload.projectId,
          forbiddenToken: endpoint.authBearerToken,
        });

        const responseBody: MeshExecutionResolveResponse = {
          environmentId: selfEnvironmentId,
          projectId: payload.projectId,
          cwd: projectResult.success.value.workspaceRoot,
          wsPath: MESH_EXECUTION_WS_PATH,
          ticket: issued.ticket,
          expiresAtMillis: issued.expiresAtMillis,
          grantedAccess: issued.grantedAccess,
          execServerGeneration: endpoint.generation,
        };
        const headers =
          client.linkExpiresAt === undefined
            ? undefined
            : { [LINK_EXPIRES_AT_HEADER]: DateTime.formatIso(client.linkExpiresAt) };
        return jsonResponse(responseBody, 200, headers);
      });

      const handleWebSocket = Effect.fn("MeshExecutionHost.handleWebSocket")(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        if (request.headers.upgrade?.toLowerCase() !== "websocket") {
          return HttpServerResponse.text("WebSocket upgrade required", {
            status: 426,
            headers: { upgrade: "websocket" },
          });
        }
        if (!(yield* areLinkedEnvironmentsEnabled)) {
          return HttpServerResponse.text("Linked environments is disabled on this node.", {
            status: 403,
          });
        }

        const bearer = parseBearerHeader(request);
        if (bearer === null) {
          return HttpServerResponse.text("Execution ticket required.", { status: 401 });
        }

        const selfEnvironmentId = yield* serverEnvironment.getEnvironmentId;
        const parsedUrl = requestUrl(request);
        const queryEnvironmentId = Option.isSome(parsedUrl)
          ? parsedUrl.value.searchParams.get("environmentId")
          : null;
        if (queryEnvironmentId !== null && queryEnvironmentId !== selfEnvironmentId) {
          return HttpServerResponse.text("Target environment identity mismatch.", { status: 409 });
        }

        const now = yield* options.ticketClock ?? Clock.currentTimeMillis;
        const ticket = yield* ticketGate.withPermits(1)(
          Effect.gen(function* () {
            const current = yield* Ref.get(ticketsRef);
            const found = current.get(bearer);
            if (found === undefined) {
              return undefined;
            }
            const revoked = yield* Ref.get(revokedSessionsRef);
            if (found.expiresAtMillis <= now || revoked.has(found.peerSessionId)) {
              yield* Ref.update(ticketsRef, (map) => {
                const next = new Map(map);
                next.delete(bearer);
                return next;
              });
              return undefined;
            }
            return found;
          }),
        );
        if (ticket === undefined) {
          return HttpServerResponse.text("Invalid or expired execution ticket.", { status: 401 });
        }
        if (ticket.environmentId !== selfEnvironmentId) {
          return HttpServerResponse.text("Target environment identity mismatch.", { status: 409 });
        }

        const endpointResult = yield* execServer.ensureRunning.pipe(Effect.result);
        if (endpointResult._tag === "Failure") {
          return HttpServerResponse.text("Target Codex exec-server is unavailable.", {
            status: 503,
          });
        }
        const endpoint = endpointResult.success;
        if (!isLoopbackExecEndpoint(endpoint)) {
          return HttpServerResponse.text("Target Codex exec-server is not bound to loopback.", {
            status: 503,
          });
        }
        if (endpoint.generation !== ticket.execServerGeneration) {
          return HttpServerResponse.text("Execution ticket is stale for current exec-server.", {
            status: 401,
          });
        }

        const upstreamScope = yield* Scope.make();
        const upstreamOpened = yield* Socket.makeWebSocket(endpoint.url, {
          openTimeout: upstreamOpenTimeout,
          headers: {
            authorization: `Bearer ${endpoint.authBearerToken}`,
          },
        }).pipe(
          Effect.provide(upstreamWebSocketConstructor),
          Effect.flatMap((upstream) =>
            Effect.all({
              reader: upstream.reader,
              writer: upstream.writer,
            }).pipe(
              Scope.provide(upstreamScope),
              Effect.map(({ reader, writer }) => ({ upstream, reader, writer })),
            ),
          ),
          Effect.option,
        );
        if (Option.isNone(upstreamOpened)) {
          yield* Scope.close(upstreamScope, Exit.void).pipe(Effect.ignore);
          return HttpServerResponse.text("Failed to connect to local Codex exec-server.", {
            status: 502,
          });
        }

        const transport = NodeHttpServerRequest.toIncomingMessage(request).socket;
        const client = yield* request.upgrade.pipe(
          Effect.onError(() => Scope.close(upstreamScope, Exit.void).pipe(Effect.ignore)),
        );

        const remainingMillis = Math.max(
          1,
          ticket.expiresAtMillis - (yield* options.ticketClock ?? Clock.currentTimeMillis),
        );
        const invalidationWatch = Option.isSome(sessionStoreOpt)
          ? sessionStoreOpt.value.awaitInvalidation(ticket.peerSessionId).pipe(Effect.ignore)
          : Effect.never;

        yield* Effect.scoped(
          Effect.gen(function* () {
            const clientReader = yield* client.reader;
            const clientWriter = yield* client.writer;
            return yield* Effect.raceFirst(
              Effect.raceFirst(
                pumpReaderToWriter(upstreamOpened.value.reader, clientWriter),
                pumpReaderToWriter(clientReader, upstreamOpened.value.writer),
              ),
              Effect.raceFirst(Effect.sleep(Duration.millis(remainingMillis)), invalidationWatch),
            );
          }),
        ).pipe(
          Effect.ensuring(Scope.close(upstreamScope, Exit.void).pipe(Effect.ignore)),
          Effect.onInterrupt(() => Effect.sync(() => transport.destroy())),
          Effect.ignoreCause,
        );

        return HttpServerResponse.empty();
      });

      return Layer.mergeAll(
        HttpRouter.add("POST", MESH_EXECUTION_RESOLVE_PATH, handleResolve()),
        HttpRouter.add("GET", MESH_EXECUTION_WS_PATH, handleWebSocket()),
      );
    }),
  );

export const layerRoutes = makeMeshExecutionRoutes();
