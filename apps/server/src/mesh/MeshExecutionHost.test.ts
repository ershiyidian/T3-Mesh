import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeWS from "@effect/platform-node/NodeWS";
import {
  type AuthMcpClientAccess,
  AuthSessionId,
  EnvironmentId,
  IsoDateTime,
  ProjectId,
  type Project,
} from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import type * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as CodexExecServer from "../provider/CodexExecServer.ts";
import * as ServerSettings from "../serverSettings.ts";
import { makeMeshExecutionRoutes } from "./MeshExecutionHost.ts";
import { MESH_EXECUTION_RESOLVE_PATH, MESH_EXECUTION_WS_PATH } from "./MeshExecutionProtocol.ts";

const targetEnvId = EnvironmentId.make("s1");
const projectId = ProjectId.make("proj-1");

const makeProject = (id: ProjectId, workspaceRoot: string): Project => ({
  id,
  title: id,
  workspaceRoot,
  defaultModelSelection: null,
  scripts: [],
  createdAt: IsoDateTime.make("2026-12-14T00:00:00.000Z"),
  updatedAt: IsoDateTime.make("2026-12-14T00:00:00.000Z"),
  deletedAt: null,
});

const startMockHost = (options?: {
  readonly peerToken?: string;
  readonly peerLink?: boolean;
  readonly peerAccess?: AuthMcpClientAccess;
  readonly linkedEnvironmentsEnabled?: boolean;
  readonly execUrlOverride?: string;
  readonly execHostOverride?: string;
  readonly ticketClock?: Effect.Effect<number>;
  readonly ticketTtl?: Duration.Input;
}) =>
  Effect.gen(function* () {
    const peerToken = options?.peerToken ?? "long-lived-peer-token";
    const capabilityToken = "local-loopback-capability-token";
    const sessionId = AuthSessionId.make("peer-session-host");
    const changePubSub = yield* PubSub.unbounded<SessionStore.SessionCredentialChange>();
    const invalidated = yield* Deferred.make<void>();

    const wss = yield* Effect.acquireRelease(
      Effect.promise(async () => {
        const server = new NodeWS.WebSocketServer({ host: "127.0.0.1", port: 0 });
        await new Promise<void>((resolve) => server.once("listening", () => resolve()));
        server.on("connection", (ws, req) => {
          if (req.headers.authorization !== `Bearer ${capabilityToken}`) {
            ws.close(1008, "bad-token");
            return;
          }
          ws.on("message", (data) => {
            ws.send(`loopback:${String(data)}`);
          });
        });
        return server;
      }),
      (server) =>
        Effect.promise(() => new Promise<void>((resolve) => server.close(() => resolve()))),
    );
    const addr = wss.address();
    if (!addr || typeof addr === "string") {
      throw new Error("Expected TCP address");
    }

    const endpoint: CodexExecServer.CodexExecServerEndpoint = {
      url: options?.execUrlOverride ?? `ws://127.0.0.1:${addr.port}`,
      host: options?.execHostOverride ?? "127.0.0.1",
      port: addr.port,
      authBearerToken: capabilityToken,
      pid: 9999,
      executablePath: "/mock/codex",
      version: "0.177.4",
      generation: 3,
      startedAtMillis: 1_700_000_000_000,
    };

    const authLayer = Layer.succeed(
      EnvironmentAuth.EnvironmentAuth,
      EnvironmentAuth.EnvironmentAuth.of({
        authenticateMcpClient: (request: HttpServerRequest.HttpServerRequest) => {
          if (request.headers.authorization !== `Bearer ${peerToken}`) {
            return Effect.fail(new EnvironmentAuth.ServerAuthInvalidCredentialError({}));
          }
          return Effect.succeed({
            sessionId,
            label: "laptop",
            access: options?.peerAccess ?? "auto",
            peerLink: options?.peerLink ?? true,
          });
        },
      } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
    );

    const serverEnvLayer = Layer.succeed(
      ServerEnvironment.ServerEnvironment,
      ServerEnvironment.ServerEnvironment.of({
        getEnvironmentId: Effect.succeed(targetEnvId),
        getDescriptor: Effect.die("unused"),
      }),
    );

    const projectsLayer = Layer.succeed(
      ProjectService.ProjectService,
      ProjectService.ProjectService.of({
        create: () => Effect.die("unused"),
        bootstrap: () => Effect.die("unused"),
        update: () => Effect.die("unused"),
        delete: () => Effect.die("unused"),
        getById: (id) =>
          Effect.succeed(
            id === projectId
              ? Option.some(makeProject(projectId, "/srv/s1/proj-1"))
              : Option.none(),
          ),
        getByWorkspaceRoot: () => Effect.succeedNone,
        workspaceScanDirectory: (cwd) => Effect.succeed(cwd),
        snapshot: Effect.die("unused"),
        listPage: () => Effect.die("unused"),
        getShell: () => Effect.succeedNone,
        listShells: () => Effect.succeed([]),
      }),
    );

    const execLayer = Layer.succeed(
      CodexExecServer.CodexExecServer,
      CodexExecServer.CodexExecServer.of({
        ensureRunning: Effect.succeed(endpoint),
        inspect: Effect.succeed({ status: "running", endpoint, restartCount: 0 }),
        restart: Effect.succeed(endpoint),
        stop: Effect.void,
        changes: Stream.empty,
      }),
    );

    const sessionStoreLayer = Layer.succeed(
      SessionStore.SessionStore,
      SessionStore.SessionStore.of({
        streamChanges: Stream.fromPubSub(changePubSub),
        awaitInvalidation: () => Deferred.await(invalidated),
      } as unknown as SessionStore.SessionStore["Service"]),
    );

    const settingsLayer = ServerSettings.layerTest({
      linkedEnvironmentsEnabled: options?.linkedEnvironmentsEnabled ?? true,
    });

    const routeLayer = makeMeshExecutionRoutes(
      options?.ticketTtl === undefined
        ? {}
        : {
            ticketTtl: options.ticketTtl,
            ...(options.ticketClock && { ticketClock: options.ticketClock }),
          },
    ).pipe(
      Layer.provide(authLayer),
      Layer.provide(serverEnvLayer),
      Layer.provide(projectsLayer),
      Layer.provide(execLayer),
      Layer.provide(sessionStoreLayer),
      Layer.provide(settingsLayer),
      Layer.provide(NodeCrypto.layer),
    );

    const serverLayer = HttpRouter.serve(routeLayer).pipe(
      Layer.provideMerge(NodeHttpServer.layerTest),
    );

    const scope = yield* Effect.scope;
    const context = yield* Layer.buildWithScope(serverLayer, scope);
    const server = context.mapUnsafe.get(
      HttpServer.HttpServer.key,
    ) as HttpServer.HttpServer["Service"];
    const address = server.address;
    if (typeof address === "string" || !("port" in address)) {
      throw new Error("Expected TCP address");
    }

    const revokeSession = Effect.gen(function* () {
      yield* PubSub.publish(changePubSub, { type: "clientRemoved", sessionId });
      yield* Deferred.succeed(invalidated, undefined).pipe(Effect.ignore);
    });

    return {
      origin: `http://127.0.0.1:${address.port}`,
      wsOrigin: `ws://127.0.0.1:${address.port}`,
      peerToken,
      capabilityToken,
      revokeSession,
    };
  });

const postResolve = (origin: string, body: unknown, token?: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    let request = HttpClientRequest.post(`${origin}${MESH_EXECUTION_RESOLVE_PATH}`).pipe(
      HttpClientRequest.bodyJsonUnsafe(body),
    );
    if (token !== undefined) {
      request = HttpClientRequest.setHeader(request, "authorization", `Bearer ${token}`);
    }
    return yield* client.execute(request);
  });

const openRawWs = (url: string, bearerToken: string) =>
  Effect.promise(
    () =>
      new Promise<{ readonly status?: number; readonly ws?: NodeWS.WebSocket }>((resolve) => {
        const ws = new NodeWS.WebSocket(url, {
          headers: { authorization: `Bearer ${bearerToken}` },
        });
        ws.once("open", () => resolve({ ws }));
        ws.once("unexpected-response", (_req, res) => {
          resolve({ status: res.statusCode ?? 0 });
        });
        ws.once("error", () => undefined);
      }),
  );

it.live(
  "enforces auth, peerLink, permissions, identity, 426, and rejects long-lived tokens on WS",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const host = yield* startMockHost({ peerAccess: "auto" });
        const client = yield* HttpClient.HttpClient;

        const nonWsRes = yield* client.execute(
          HttpClientRequest.get(`${host.origin}${MESH_EXECUTION_WS_PATH}`),
        );
        assert.equal(nonWsRes.status, 426);

        const unauthRes = yield* postResolve(host.origin, {
          expectedEnvironmentId: targetEnvId,
          projectId,
        });
        assert.equal(unauthRes.status, 401);

        const mismatchRes = yield* postResolve(
          host.origin,
          { expectedEnvironmentId: "other-env", projectId },
          host.peerToken,
        );
        assert.equal(mismatchRes.status, 409);

        const missingProjRes = yield* postResolve(
          host.origin,
          { expectedEnvironmentId: targetEnvId, projectId: "nope" },
          host.peerToken,
        );
        assert.equal(missingProjRes.status, 404);

        const escalatedRes = yield* postResolve(
          host.origin,
          {
            expectedEnvironmentId: targetEnvId,
            projectId,
            requestedRuntimeMode: "full-access",
          },
          host.peerToken,
        );
        assert.equal(escalatedRes.status, 403);

        const wsWithLongLivedToken = yield* openRawWs(
          `${host.wsOrigin}${MESH_EXECUTION_WS_PATH}?environmentId=${targetEnvId}`,
          host.peerToken,
        );
        assert.equal(wsWithLongLivedToken.status, 401);

        const okRes = yield* postResolve(
          host.origin,
          {
            expectedEnvironmentId: targetEnvId,
            projectId,
            requestedRuntimeMode: "auto",
          },
          host.peerToken,
        );
        assert.equal(okRes.status, 200);
        const body = (yield* okRes.json) as {
          readonly ticket: string;
          readonly cwd: string;
        };
        assert.equal(body.cwd, "/srv/s1/proj-1");
        assert.notEqual(body.ticket, host.peerToken);
        assert.notEqual(body.ticket, host.capabilityToken);

        const wsMismatch = yield* openRawWs(
          `${host.wsOrigin}${MESH_EXECUTION_WS_PATH}?environmentId=wrong-env`,
          body.ticket,
        );
        assert.equal(wsMismatch.status, 409);

        const wsOk = yield* openRawWs(
          `${host.wsOrigin}${MESH_EXECUTION_WS_PATH}?environmentId=${targetEnvId}`,
          body.ticket,
        );
        assert.isDefined(wsOk.ws);
        const echoed = yield* Effect.promise(
          () =>
            new Promise<string>((resolve, reject) => {
              wsOk.ws!.once("message", (data) => resolve(String(data)));
              wsOk.ws!.once("error", reject);
              wsOk.ws!.send("hello-target");
            }),
        ).pipe(Effect.timeout(Duration.seconds(5)));
        assert.equal(echoed, "loopback:hello-target");

        const closed = Effect.promise(
          () =>
            new Promise<boolean>((resolve) => {
              wsOk.ws!.once("close", () => resolve(true));
            }),
        );
        yield* host.revokeSession;
        const didClose = yield* closed.pipe(Effect.timeout(Duration.seconds(5)));
        assert.isTrue(didClose);

        const wsAfterRevoke = yield* openRawWs(
          `${host.wsOrigin}${MESH_EXECUTION_WS_PATH}?environmentId=${targetEnvId}`,
          body.ticket,
        );
        assert.equal(wsAfterRevoke.status, 401);
      }).pipe(Effect.provide(FetchHttpClient.layer)),
    ),
);

it.live(
  "rejects non-peer MCP clients, disabled linked environments, non-loopback exec-server, and expired tickets",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const nonPeerHost = yield* startMockHost({ peerLink: false });
        const nonPeerRes = yield* postResolve(
          nonPeerHost.origin,
          { expectedEnvironmentId: targetEnvId, projectId },
          nonPeerHost.peerToken,
        );
        assert.equal(nonPeerRes.status, 403);

        const disabledHost = yield* startMockHost({ linkedEnvironmentsEnabled: false });
        const disabledRes = yield* postResolve(
          disabledHost.origin,
          { expectedEnvironmentId: targetEnvId, projectId },
          disabledHost.peerToken,
        );
        assert.equal(disabledRes.status, 403);

        const nonLoopbackHost = yield* startMockHost({
          execUrlOverride: "ws://10.0.0.5:49999",
          execHostOverride: "10.0.0.5",
        });
        const nonLoopbackRes = yield* postResolve(
          nonLoopbackHost.origin,
          { expectedEnvironmentId: targetEnvId, projectId },
          nonLoopbackHost.peerToken,
        );
        assert.equal(nonLoopbackRes.status, 503);

        let millis = 0;
        const shortTtlHost = yield* startMockHost({
          ticketTtl: "120 millis",
          ticketClock: Effect.sync(() => millis),
        });
        const ticketRes = yield* postResolve(
          shortTtlHost.origin,
          { expectedEnvironmentId: targetEnvId, projectId },
          shortTtlHost.peerToken,
        );
        assert.equal(ticketRes.status, 200);
        const { ticket } = (yield* ticketRes.json) as {
          readonly ticket: string;
        };
        millis = 120;
        const expiredWs = yield* openRawWs(
          `${shortTtlHost.wsOrigin}${MESH_EXECUTION_WS_PATH}?environmentId=${targetEnvId}`,
          ticket,
        );
        assert.equal(expiredWs.status, 401);
      }).pipe(Effect.provide(FetchHttpClient.layer)),
    ),
);
