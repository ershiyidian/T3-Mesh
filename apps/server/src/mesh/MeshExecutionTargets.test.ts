import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeSocket from "@effect/platform-node/NodeSocket";
import * as NodeWS from "@effect/platform-node/NodeWS";
import {
  type AuthMcpClientAccess,
  AuthSessionId,
  EnvironmentId,
  IsoDateTime,
  PeerLinkError,
  ProjectId,
  type Project,
} from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import type * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Socket from "effect/socket/Socket";
import * as Stream from "effect/Stream";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { compileCodexMeshEnvironments } from "../orchestration-v2/Adapters/CodexMeshEnvironments.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as CodexExecServer from "../provider/CodexExecServer.ts";
import { makeMeshExecutionRoutes } from "./MeshExecutionHost.ts";
import {
  MeshExecutionTargets,
  WorkspaceUnavailable,
  layer as meshExecutionTargetsLayer,
  resolveExecutionTargets,
} from "./MeshExecutionTargets.ts";

const owner = EnvironmentId.make("laptop");
const projectId = ProjectId.make("work");
const s1 = { environmentId: EnvironmentId.make("s1"), projectId };
const s2 = { environmentId: EnvironmentId.make("s2"), projectId };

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

const makeProjectServiceLayer = (projects: ReadonlyArray<Project>) => {
  const byId = new Map(projects.map((project) => [project.id, project]));
  return Layer.succeed(
    ProjectService.ProjectService,
    ProjectService.ProjectService.of({
      create: () => Effect.die("unused"),
      bootstrap: () => Effect.die("unused"),
      update: () => Effect.die("unused"),
      delete: () => Effect.die("unused"),
      getById: (id) => Effect.succeed(Option.fromNullishOr(byId.get(id))),
      getByWorkspaceRoot: () => Effect.succeedNone,
      workspaceScanDirectory: (cwd) => Effect.succeed(cwd),
      snapshot: Effect.die("unused"),
      listPage: () => Effect.die("unused"),
      getShell: () => Effect.succeedNone,
      listShells: () => Effect.succeed([]),
    }),
  );
};

const makeServerEnvironmentLayer = (environmentId: EnvironmentId) =>
  Layer.succeed(
    ServerEnvironment.ServerEnvironment,
    ServerEnvironment.ServerEnvironment.of({
      getEnvironmentId: Effect.succeed(environmentId),
      getDescriptor: Effect.die("unused"),
    }),
  );

const makeMockExecServer = (input: {
  readonly expectedBearerToken: string;
  readonly generation?: number;
}) =>
  Effect.gen(function* () {
    const receivedAuthHeaders: Array<string | undefined> = [];
    const wss = yield* Effect.acquireRelease(
      Effect.promise(async () => {
        const server = new NodeWS.WebSocketServer({ host: "127.0.0.1", port: 0 });
        await new Promise<void>((resolve) => server.once("listening", () => resolve()));
        server.on("connection", (ws, req) => {
          receivedAuthHeaders.push(req.headers.authorization);
          if (req.headers.authorization !== `Bearer ${input.expectedBearerToken}`) {
            ws.close(1008, "unauthorized");
            return;
          }
          ws.on("message", (data) => {
            ws.send(`exec:${String(data)}`);
          });
        });
        return server;
      }),
      (server) => Effect.promise(() => new Promise<void>((resolve) => server.close(() => resolve()))),
    );
    const address = wss.address();
    if (!address || typeof address === "string") {
      throw new Error("Expected TCP address");
    }
    const endpoint: CodexExecServer.CodexExecServerEndpoint = {
      url: `ws://127.0.0.1:${address.port}`,
      host: "127.0.0.1",
      port: address.port,
      authBearerToken: input.expectedBearerToken,
      pid: 4242,
      executablePath: "/mock/codex",
      version: "0.177.4",
      generation: input.generation ?? 1,
      startedAtMillis: 1_700_000_000_000,
    };
    const layer = Layer.succeed(
      CodexExecServer.CodexExecServer,
      CodexExecServer.CodexExecServer.of({
        ensureRunning: Effect.succeed(endpoint),
        inspect: Effect.succeed({ status: "running", endpoint, restartCount: 0 }),
        restart: Effect.succeed(endpoint),
        stop: Effect.void,
        changes: Stream.empty,
      }),
    );
    return { endpoint, layer, receivedAuthHeaders };
  });

const makeRemoteHostServer = (input: {
  readonly environmentId: EnvironmentId;
  readonly projects: ReadonlyArray<Project>;
  readonly peerToken: string;
  readonly peerAccess: AuthMcpClientAccess;
  readonly execCapabilityToken: string;
}) =>
  Effect.gen(function* () {
    const exec = yield* makeMockExecServer({ expectedBearerToken: input.execCapabilityToken });
    const sessionId = AuthSessionId.make("peer-session-1");
    const authLayer = Layer.succeed(
      EnvironmentAuth.EnvironmentAuth,
      EnvironmentAuth.EnvironmentAuth.of({
        authenticateMcpClient: (request: HttpServerRequest.HttpServerRequest) => {
          const authHeader = request.headers.authorization;
          if (authHeader !== `Bearer ${input.peerToken}`) {
            return Effect.fail(new EnvironmentAuth.ServerAuthInvalidCredentialError({}));
          }
          return Effect.succeed({
            sessionId,
            label: "laptop",
            access: input.peerAccess,
            peerLink: true,
          });
        },
      } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
    );

    const routeLayer = makeMeshExecutionRoutes().pipe(
      Layer.provide(authLayer),
      Layer.provide(makeServerEnvironmentLayer(input.environmentId)),
      Layer.provide(makeProjectServiceLayer(input.projects)),
      Layer.provide(exec.layer),
      Layer.provide(NodeCrypto.layer),
    );
    const serverLayer = HttpRouter.serve(routeLayer).pipe(
      Layer.provideMerge(NodeHttpServer.layerTest),
    );
    const scope = yield* Effect.scope;
    const context = yield* Layer.buildWithScope(serverLayer, scope);
    const server = context.mapUnsafe.get(HttpServer.HttpServer.key) as HttpServer.HttpServer["Service"];
    const address = server.address;
    if (typeof address === "string" || !("port" in address)) {
      throw new Error("Expected TCP address");
    }
    return {
      origin: `http://127.0.0.1:${address.port}`,
      exec,
    };
  });

const makePeerLinksLayer = (
  peers: Readonly<
    Record<
      string,
      {
        readonly url: string;
        readonly token: string;
        readonly access: AuthMcpClientAccess;
      }
    >
  >,
) =>
  Layer.succeed(
    PeerLinks.PeerLinks,
    PeerLinks.PeerLinks.of({
      enabled: Effect.succeed(true),
      link: () => Effect.die("unused"),
      linkUnlessLinked: () => Effect.die("unused"),
      list: Effect.succeed([]),
      listStored: Effect.succeed([]),
      get: () => Effect.succeedNone,
      unlink: () => Effect.succeed(false),
      resolve: (environmentId) => {
        const peer = peers[environmentId];
        if (peer === undefined) {
          return Effect.fail(
            new PeerLinkError({
              reason: "unknown_link",
              message: `Unknown peer ${environmentId}`,
            }),
          );
        }
        return Effect.succeed({
          link: {
            environmentId,
            label: environmentId,
            urls: [peer.url],
            access: peer.access,
            linkedAt: DateTime.makeUnsafe("2026-12-14T00:00:00.000Z"),
            expiresAt: DateTime.makeUnsafe("2027-01-14T00:00:00.000Z"),
            lastReachedAt: null,
            lastError: null,
          },
          url: peer.url,
          token: peer.token,
        });
      },
      recordOutcome: () => Effect.void,
      recordExpiry: () => Effect.void,
    }),
  );

it.effect("orders by explicit primary and keeps remote paths scoped even when names collide", () =>
  Effect.gen(function* () {
    const result = yield* resolveExecutionTargets(
      {
        owner,
        resolve: (ref) => Effect.succeed({ environmentId: ref.environmentId, cwd: "/work" }),
      },
      { projectId, primaryWorkspace: s2, additionalWorkspaces: [s1, s2, s1] },
      "E:/tree",
    );
    assert.deepEqual(result, [
      { environmentId: "s2", cwd: "/work" },
      { environmentId: owner, cwd: "E:/tree" },
      { environmentId: "s1", cwd: "/work" },
    ]);
  }),
);

it.effect("does not substitute the host for an offline or stale primary", () =>
  Effect.gen(function* () {
    for (const selected of [[s1], [s2]]) {
      const error = yield* Effect.flip(
        resolveExecutionTargets(
          { owner, resolve: () => Effect.fail(new WorkspaceUnavailable({ message: "offline" })) },
          { projectId, primaryWorkspace: s2, additionalWorkspaces: selected },
          "E:/tree",
        ),
      );
      assert.equal(
        error.message,
        selected.includes(s2) ? "offline" : "The primary workspace is no longer selected.",
      );
    }
  }),
);

it.effect("keeps the primary usable when an additional node is offline", () =>
  Effect.gen(function* () {
    const targets = yield* resolveExecutionTargets(
      {
        owner,
        resolve: (ref) =>
          ref.environmentId === s1.environmentId
            ? Effect.fail(new WorkspaceUnavailable({ message: "offline" }))
            : Effect.succeed({ environmentId: ref.environmentId, cwd: "/work" }),
      },
      { projectId, primaryWorkspace: s2, additionalWorkspaces: [s1, s2] },
      "E:/tree",
    );
    assert.deepEqual(
      targets.map((t) => t.environmentId),
      ["s2", owner],
    );
  }),
);

it.live(
  "resolves local projects via ProjectService and remote projects via PeerLinks without leaking long-lived credentials",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const peerToken = "peer-long-lived-oauth-token-secret";
        const execCapabilityToken = "loopback-exec-server-capability-secret";
        const localSecondProject = ProjectId.make("local-extra");
        const remoteP1 = ProjectId.make("repo-a");
        const remoteP2 = ProjectId.make("repo-b");

        const remoteHost = yield* makeRemoteHostServer({
          environmentId: s1.environmentId,
          projects: [
            makeProject(remoteP1, "/srv/s1/repo-a"),
            makeProject(remoteP2, "/srv/s1/repo-b"),
          ],
          peerToken,
          peerAccess: "auto",
          execCapabilityToken,
        });

        const targetsLayer = meshExecutionTargetsLayer.pipe(
          Layer.provide(makeServerEnvironmentLayer(owner)),
          Layer.provide(
            makeProjectServiceLayer([
              makeProject(projectId, "E:/main"),
              makeProject(localSecondProject, "E:/extra"),
            ]),
          ),
          Layer.provide(
            makePeerLinksLayer({
              [s1.environmentId]: {
                url: remoteHost.origin,
                token: peerToken,
                access: "auto",
              },
            }),
          ),
          Layer.provide(FetchHttpClient.layer),
        );

        yield* Effect.gen(function* () {
          const directory = yield* MeshExecutionTargets;
          const localResolved = yield* directory.resolve({
            environmentId: owner,
            projectId: localSecondProject,
          });
          assert.deepEqual(localResolved, {
            environmentId: owner,
            cwd: "E:/extra",
          });

          const missingLocal = yield* Effect.flip(
            directory.resolve({
              environmentId: owner,
              projectId: ProjectId.make("missing"),
            }),
          );
          assert.equal(missingLocal._tag, "WorkspaceUnavailable");

          const targets = yield* resolveExecutionTargets(
            directory,
            {
              projectId,
              primaryWorkspace: { environmentId: s1.environmentId, projectId: remoteP1 },
              additionalWorkspaces: [
                { environmentId: s1.environmentId, projectId: remoteP1 },
                { environmentId: s1.environmentId, projectId: remoteP2 },
                { environmentId: owner, projectId: localSecondProject },
              ],
            },
            "E:/main",
            { requestedRuntimeMode: "auto" },
          );

          assert.equal(targets.length, 4);
          const remoteFirst = targets[0]!;
          const remoteSecond = targets[2]!;
          assert.equal(remoteFirst.environmentId, s1.environmentId);
          assert.equal(remoteFirst.cwd, "/srv/s1/repo-a");
          assert.equal(remoteSecond.environmentId, s1.environmentId);
          assert.equal(remoteSecond.cwd, "/srv/s1/repo-b");

          assert.isDefined(remoteFirst.execServerUrl);
          assert.isDefined(remoteFirst.authBearerToken);
          assert.equal(remoteFirst.execServerUrl, remoteSecond.execServerUrl);
          assert.equal(remoteFirst.authBearerToken, remoteSecond.authBearerToken);
          assert.notEqual(remoteFirst.authBearerToken, peerToken);
          assert.notEqual(remoteFirst.authBearerToken, execCapabilityToken);

          const compiled = yield* compileCodexMeshEnvironments(targets);
          assert.isDefined(compiled);
          assert.equal(compiled!.registrations.length, 1);
          assert.deepEqual(compiled!.turnEnvironments[0], {
            environmentId: s1.environmentId,
            cwd: "/srv/s1/repo-a",
            runtimeWorkspaceRoots: ["/srv/s1/repo-a", "/srv/s1/repo-b"],
          });

          const reply = yield* Socket.makeWebSocket(remoteFirst.execServerUrl!, {
            openTimeout: Duration.seconds(5),
            headers: {
              authorization: `Bearer ${remoteFirst.authBearerToken!}`,
            },
          }).pipe(
            Effect.provide(NodeSocket.layerWebSocketConstructor),
            Effect.flatMap((socket) =>
              Effect.scoped(
                Effect.gen(function* () {
                  const reader = yield* socket.reader;
                  const writer = yield* socket.writer;
                  yield* writer.write("ping-exec");
                  const frames = yield* reader.pull;
                  return String(frames[0]);
                }),
              ),
            ),
            Effect.timeout(Duration.seconds(5)),
          );
          assert.equal(reply, "exec:ping-exec");
          assert.deepEqual(remoteHost.exec.receivedAuthHeaders, [
            `Bearer ${execCapabilityToken}`,
          ]);
        }).pipe(Effect.provide(targetsLayer));
      }),
    ),
);

it.live("blocks read-only peer links, privilege escalation, and mismatched target identities", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const peerToken = "peer-token-restricted";
      const execCapabilityToken = "loopback-exec-token-restricted";
      const remoteP1 = ProjectId.make("repo-a");

      const hostS2 = yield* makeRemoteHostServer({
        environmentId: s2.environmentId,
        projects: [makeProject(remoteP1, "/srv/s2/repo-a")],
        peerToken,
        peerAccess: "approval-required",
        execCapabilityToken,
      });

      const targetsLayer = meshExecutionTargetsLayer.pipe(
        Layer.provide(makeServerEnvironmentLayer(owner)),
        Layer.provide(makeProjectServiceLayer([])),
        Layer.provide(
          makePeerLinksLayer({
            [s1.environmentId]: {
              url: hostS2.origin,
              token: peerToken,
              access: "approval-required",
            },
            [s2.environmentId]: {
              url: hostS2.origin,
              token: peerToken,
              access: "approval-required",
            },
            "ro-node": {
              url: hostS2.origin,
              token: peerToken,
              access: "read-only",
            },
          }),
        ),
        Layer.provide(FetchHttpClient.layer),
      );

      yield* Effect.gen(function* () {
        const directory = yield* MeshExecutionTargets;

        const readOnlyError = yield* Effect.flip(
          directory.resolve({
            environmentId: EnvironmentId.make("ro-node"),
            projectId: remoteP1,
          }),
        );
        assert.include(readOnlyError.message, "read-only");

        const escalationError = yield* Effect.flip(
          directory.resolve(
            { environmentId: s2.environmentId, projectId: remoteP1 },
            { requestedRuntimeMode: "full-access" },
          ),
        );
        assert.include(escalationError.message, "exceeds allowed execution ceiling");

        const mismatchError = yield* Effect.flip(
          directory.resolve(
            { environmentId: s1.environmentId, projectId: remoteP1 },
            { requestedRuntimeMode: "approval-required" },
          ),
        );
        assert.include(mismatchError.message, "identity mismatch");

        const allowed = yield* directory.resolve(
          { environmentId: s2.environmentId, projectId: remoteP1 },
          { requestedRuntimeMode: "approval-required" },
        );
        assert.equal(allowed.environmentId, s2.environmentId);
        assert.equal(allowed.cwd, "/srv/s2/repo-a");
      }).pipe(Effect.provide(targetsLayer));
    }),
  ),
);