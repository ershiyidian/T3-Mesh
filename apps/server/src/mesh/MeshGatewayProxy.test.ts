// @effect-diagnostics nodeBuiltinImport:off globalFetchInEffect:off globalErrorInEffectFailure:off
import { AuthSessionId, EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import * as NodeWS from "@effect/platform-node/NodeWS";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as DateTime from "effect/DateTime";
import * as Redacted from "effect/Redacted";
import {
  FetchHttpClient,
  HttpClient,
  HttpClientResponse,
  HttpRouter,
  HttpServer,
} from "effect/http";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as SqlClient from "effect/sql/SqlClient";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeZlib from "node:zlib";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import {
  configureClusterTrustRuntime,
  decodeDelegatedAssertionHeader,
  generateClusterRootCa,
  generateNodeKeyPair,
  issueNodeCertificate,
  issueRevocationList,
  MESH_DELEGATED_ASSERTION_HEADER,
  verifyDelegatedPrincipalAssertion,
} from "./ClusterTrust.ts";
import {
  buildDeliveryId,
  ingestHomeQaDelta,
  listHomeQaThreads,
  readHomeQaThread,
  readHomeQaThreadByLegacyRef,
  resolveClusterThreadRef,
} from "./MeshHomeQaArchive.ts";
import {
  clearThreadOwnershipFenceCacheForTests,
  getFencedOutThreadOwner,
  recordThreadOwnershipInMemory,
} from "./MeshThreadOwnershipFence.ts";
import * as MeshEventReplication from "./MeshEventReplication.ts";
import { loadPersistedKnownNodes, upsertPersistedKnownNode } from "./MeshKnownNodeStore.ts";
import * as MeshGatewayProxy from "./MeshGatewayProxy.ts";

const targetEnvironmentId = EnvironmentId.make("gateway-target");
const entryEnvironmentId = EnvironmentId.make("gateway-entry");
const session = {
  sessionId: AuthSessionId.make("entry-session"),
  subject: "tester",
  method: "bearer-access-token" as const,
  scopes: ["orchestration:read" as const],
};

function fixture(options: { readonly unauthenticated?: boolean } = {}) {
  const requests: Array<{
    readonly url: string;
    readonly headers: Readonly<Record<string, string>>;
  }> = [];
  const client = HttpClient.make((request) => {
    requests.push({ url: request.url, headers: request.headers });
    const response = request.url.endsWith("/.well-known/t3/environment")
      ? Response.json({
          environmentId: targetEnvironmentId,
          label: "Remote node",
          platform: { os: "linux", arch: "x64" },
          serverVersion: "0.0.0-test",
          capabilities: { repositoryIdentity: true },
        })
      : new Response("partial-body", {
          status: 206,
          headers: {
            "content-range": "bytes 4-15/32",
            "accept-ranges": "bytes",
            etag: '"asset-v1"',
            "content-type": "application/octet-stream",
          },
        });
    return Effect.succeed(HttpClientResponse.fromWeb(request, response));
  });
  const { handler, dispose } = HttpRouter.toWebHandler(
    MeshGatewayProxy.layer.pipe(
      Layer.provideMerge(
        Layer.mock(SessionStore.SessionStore, {
          cookieName: "test-cookie",
          legacyCookieName: undefined,
          awaitInvalidation: () => Effect.never,
        }),
      ),
      Layer.provideMerge(
        Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
          authenticateHttpRequest: () =>
            options.unauthenticated
              ? Effect.fail(
                  new EnvironmentAuth.ServerAuthInvalidCredentialError({ diagnostic: "invalid" }),
                )
              : Effect.succeed(session),
          issueWebSocketTicket: () =>
            Effect.succeed({
              ticket: Redacted.make("entry-ticket"),
              expiresAt: DateTime.makeUnsafe(1_900_000_000_000),
            }),
        } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
      ),
      Layer.provideMerge(
        Layer.succeed(PeerLinks.PeerLinks, {
          resolve: () =>
            Effect.succeed({
              url: "https://target.example.test/",
              token: "peer-token",
              link: { environmentId: targetEnvironmentId, access: "full-access" },
            }),
        } as unknown as PeerLinks.PeerLinks["Service"]),
      ),
      Layer.provideMerge(Layer.succeed(HttpClient.HttpClient, client)),
      Layer.provideMerge(
        Layer.succeed(ServerConfig.ServerConfig, {
          stateDir: "C:/test-state",
          port: 3773,
        } as ServerConfig.ServerConfig["Service"]),
      ),
      Layer.provideMerge(
        Layer.succeed(ServerEnvironment.ServerEnvironment, {
          getEnvironmentId: Effect.succeed(entryEnvironmentId),
        } as ServerEnvironment.ServerEnvironment["Service"]),
      ),
    ),
    { disableLogger: true },
  );
  return { handler, dispose, requests };
}

it.live("preserves signed asset Range requests and partial response headers", () =>
  Effect.promise(async () => {
    const proxy = fixture({ unauthenticated: true });
    try {
      const response = await proxy.handler(
        new Request(
          `https://entry.example.test/api/mesh/proxy/${targetEnvironmentId}/api/assets/file?signature=signed`,
          { headers: { range: "bytes=4-15", "if-range": '"asset-v1"' } },
        ),
        Context.empty() as never,
      );

      expect(response.status).toBe(206);
      expect(response.headers.get("content-range")).toBe("bytes 4-15/32");
      expect(response.headers.get("accept-ranges")).toBe("bytes");
      expect(response.headers.get("etag")).toBe('"asset-v1"');
      expect(await response.text()).toBe("partial-body");
      expect(proxy.requests[0]?.url).toBe(
        "https://target.example.test/api/assets/file?signature=signed",
      );
      expect(proxy.requests[0]?.headers.range).toBe("bytes=4-15");
      expect(proxy.requests[0]?.headers["if-range"]).toBe('"asset-v1"');
      expect(proxy.requests[0]?.headers.authorization).toBeUndefined();
    } finally {
      proxy.dispose();
    }
  }),
);

it.live("issues an entry-node ticket for an RPC gateway connection", () =>
  Effect.promise(async () => {
    const proxy = fixture();
    try {
      const response = await proxy.handler(
        new Request(
          `https://entry.example.test/api/mesh/proxy/${targetEnvironmentId}/api/auth/websocket-ticket/rpc`,
          { method: "POST" },
        ),
        Context.empty() as never,
      );

      expect(response.status).toBe(200);
      expect(await response.json()).toEqual({
        ticket: "entry-ticket",
        expiresAt: DateTime.formatIso(DateTime.makeUnsafe(1_900_000_000_000)),
      });
      expect(proxy.requests).toEqual([]);
    } finally {
      proxy.dispose();
    }
  }),
);

it.live("proxies the target's public environment descriptor", () =>
  Effect.promise(async () => {
    const proxy = fixture({ unauthenticated: true });
    try {
      const response = await proxy.handler(
        new Request(
          `https://entry.example.test/api/mesh/proxy/${targetEnvironmentId}/.well-known/t3/environment`,
        ),
        Context.empty() as never,
      );

      expect(response.status).toBe(200);
      expect(await response.json()).toMatchObject({
        environmentId: targetEnvironmentId,
        label: "Remote node",
      });
      expect(proxy.requests[0]?.url).toBe("https://target.example.test/.well-known/t3/environment");
    } finally {
      proxy.dispose();
    }
  }),
);

it.effect(
  "bridges direct RPC WebSockets in both directions and preserves text and binary frames",
  () =>
    Effect.gen(function* () {
      const upstream = yield* Effect.acquireRelease(
        Effect.sync(() => new NodeWS.WebSocketServer({ port: 0 })),
        (server) =>
          Effect.promise(
            () =>
              new Promise<void>((resolve) => {
                for (const client of server.clients) client.terminate();
                server.close(() => resolve());
              }),
          ),
      );
      if (!upstream.address()) {
        yield* Effect.promise(
          () => new Promise<void>((resolve) => upstream.once("listening", resolve)),
        );
      }
      const address = upstream.address();
      if (typeof address !== "object" || address === null) throw new Error("Missing upstream port");
      upstream.on("connection", (socket) => {
        socket.send("target-ready");
        socket.on("message", (data, isBinary) =>
          socket.send(isBinary ? data : data.toString("utf8"), { binary: isBinary }),
        );
      });

      const layer = HttpRouter.serve(MeshGatewayProxy.layer, { disableListenLog: true }).pipe(
        Layer.provideMerge(NodeHttpServer.layerTest),
        Layer.provide(
          Layer.succeed(ServerConfig.ServerConfig, {
            stateDir: "C:/test-state",
            port: 3773,
          } as ServerConfig.ServerConfig["Service"]),
        ),
        Layer.provide(
          Layer.succeed(ServerEnvironment.ServerEnvironment, {
            getEnvironmentId: Effect.succeed(EnvironmentId.make("gateway-entry")),
          } as ServerEnvironment.ServerEnvironment["Service"]),
        ),
        Layer.provide(
          Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
            authenticateWebSocketUpgrade: () => Effect.succeed(session),
          } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
        ),
        Layer.provide(
          Layer.succeed(PeerLinks.PeerLinks, {
            resolve: () =>
              Effect.succeed({
                url: `http://127.0.0.1:${address.port}/`,
                token: "peer-token",
                link: { environmentId: targetEnvironmentId, access: "full-access" },
              }),
          } as unknown as PeerLinks.PeerLinks["Service"]),
        ),
        Layer.provide(
          Layer.mock(SessionStore.SessionStore, {
            cookieName: "test-cookie",
            legacyCookieName: undefined,
            awaitInvalidation: () => Effect.never,
          }),
        ),
      );
      const services = yield* Layer.build(layer);
      const origin = HttpServer.formatAddress(
        Context.get(services, HttpServer.HttpServer).address,
      ).replace(/^http/, "ws");
      const client = yield* Effect.acquireRelease(
        Effect.sync(
          () => new WebSocket(`${origin}/ws/env/${targetEnvironmentId}?orchestrationProtocol=2`),
        ),
        (socket) => Effect.sync(() => socket.close()),
      );
      const received = Promise.withResolvers<void>();
      const frames: Array<string | Array<number>> = [];
      client.binaryType = "arraybuffer";
      client.addEventListener("message", ({ data }) => {
        if (typeof data === "string") {
          frames.push(data);
          if (data === "target-ready") {
            client.send("text-frame");
            client.send(Uint8Array.of(0x00, 0x7f, 0xff));
          }
        } else {
          frames.push(Array.from(new Uint8Array(data as ArrayBuffer)));
          received.resolve();
        }
      });
      client.addEventListener("error", () => received.reject(new Error("Gateway socket failed")));
      yield* Effect.promise(() => received.promise);
      expect(frames).toEqual(["target-ready", "text-frame", [0x00, 0x7f, 0xff]]);
    }).pipe(Effect.scoped),
);

it.live(
  "serves offline replicated thread and shell snapshots when target node is unreachable",
  () =>
    Effect.promise(async () => {
      const offlineEnvId = EnvironmentId.make("offline-node-s2");
      const offlineStateDir = "C:/test-state-offline-s2";
      configureClusterTrustRuntime(offlineStateDir, {
        environmentId: offlineEnvId,
        label: "s2",
        descriptor: {
          environmentId: offlineEnvId,
          label: "s2",
          platform: { os: "linux", arch: "x64", machine: "cloud" },
          serverVersion: "0.1.10",
          orchestrationProtocolVersion: 2,
          capabilities: {
            repositoryIdentity: true,
            threadSettlement: true,
          },
        },
      });
      const fakeShell = {
        schemaVersion: 1 as const,
        snapshotSequence: 42,
        projects: [
          {
            id: "proj-1",
            title: "Offline Project",
            workspaceRoot: "/data/offline-proj",
            createdAt: "2026-12-01T00:00:00.000Z",
            updatedAt: "2026-12-01T00:00:00.000Z",
            scripts: [],
          },
        ],
        threads: [],
        archivedThreads: [],
      };
      const { handler, dispose } = HttpRouter.toWebHandler(
        MeshGatewayProxy.layer.pipe(
          Layer.provideMerge(
            Layer.mock(SessionStore.SessionStore, {
              cookieName: "test-cookie",
              legacyCookieName: undefined,
              awaitInvalidation: () => Effect.never,
            }),
          ),
          Layer.provideMerge(
            Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
              authenticateHttpRequest: () => Effect.succeed(session),
            } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
          ),
          Layer.provideMerge(
            Layer.succeed(PeerLinks.PeerLinks, {
              resolve: () => Effect.fail(new Error("not linked")),
              listStored: Effect.succeed([]),
            } as unknown as PeerLinks.PeerLinks["Service"]),
          ),
          Layer.provideMerge(
            Layer.succeed(MeshEventReplication.MeshEventReplication, {
              readCachedShellSnapshot: () => Effect.succeed(fakeShell),
              readCachedThreadProjection: () => Effect.succeed(null),
              readAllCachedShellSnapshots: () => Effect.succeed([]),
            } as unknown as MeshEventReplication.MeshEventReplication["Service"]),
          ),
          Layer.provideMerge(
            Layer.succeed(
              HttpClient.HttpClient,
              HttpClient.make(() => Effect.die("unused")),
            ),
          ),
          Layer.provideMerge(
            Layer.succeed(ServerConfig.ServerConfig, {
              stateDir: offlineStateDir,
              port: 3773,
            } as ServerConfig.ServerConfig["Service"]),
          ),
          Layer.provideMerge(
            Layer.succeed(ServerEnvironment.ServerEnvironment, {
              getEnvironmentId: Effect.succeed(entryEnvironmentId),
              getDescriptor: Effect.succeed({
                environmentId: entryEnvironmentId,
                label: "laptop",
                platform: { os: "windows", arch: "x64" },
                serverVersion: "9.9.9-wrong-if-leaked",
                capabilities: { repositoryIdentity: false },
              }),
            } as ServerEnvironment.ServerEnvironment["Service"]),
          ),
        ),
        { disableLogger: true },
      );
      try {
        const shellRes = await handler(
          new Request(
            `https://entry.example.test/api/mesh/proxy/${offlineEnvId}/api/orchestration/shell`,
          ),
          Context.empty() as never,
        );
        expect(shellRes.status).toBe(200);
        const shellJson = (await shellRes.json()) as {
          snapshotSequence: number;
          projects: Array<{ id: string }>;
        };
        expect(shellJson.snapshotSequence).toBe(42);
        expect(shellJson.projects[0]?.id).toBe("proj-1");

        const descriptorRes = await handler(
          new Request(
            `https://entry.example.test/api/mesh/proxy/${offlineEnvId}/.well-known/t3/environment`,
          ),
          Context.empty() as never,
        );
        expect(descriptorRes.status).toBe(200);
        const descriptorJson = (await descriptorRes.json()) as {
          environmentId: string;
          label: string;
          platform: { os: string; arch: string };
          serverVersion: string;
          capabilities: { threadSettlement?: boolean };
        };
        expect(descriptorJson.environmentId).toBe(offlineEnvId);
        expect(descriptorJson.label).toBe("s2");
        expect(descriptorJson.platform.os).toBe("linux");
        expect(descriptorJson.serverVersion).toBe("0.1.10");
        expect(descriptorJson.capabilities.threadSettlement).toBe(true);

        const unknownRes = await handler(
          new Request(
            "https://entry.example.test/api/mesh/proxy/unknown-unannounced-node/.well-known/t3/environment",
          ),
          Context.empty() as never,
        );
        expect(unknownRes.status).toBe(502);

        const nodesRes = await handler(
          new Request("https://entry.example.test/api/mesh/gateway/nodes"),
          Context.empty() as never,
        );
        expect(nodesRes.status).toBe(200);
        const nodesJson = (await nodesRes.json()) as {
          ok: boolean;
          nodes: Array<{ environmentId: string; label: string; online: boolean }>;
        };
        expect(nodesJson.ok).toBe(true);
        expect(nodesJson.nodes).toContainEqual({
          environmentId: offlineEnvId,
          label: "s2",
          online: false,
        });
      } finally {
        dispose();
      }
    }),
);

it.live(
  "bypasses slow PeerLinks probes and upstream HTTP hangs when NATS marks a cluster peer offline",
  () =>
    Effect.promise(async () => {
      const offlineWithDescId = EnvironmentId.make("offline-aliyun-with-desc");
      const offlineWithoutDescId = EnvironmentId.make("offline-peer-no-desc");
      const testStateDir = "C:/test-state-fast-offline-nats";
      configureClusterTrustRuntime(testStateDir, {
        environmentId: offlineWithDescId,
        label: "aliyun",
        endpoints: ["http://10.144.144.254:58182"],
        descriptor: {
          environmentId: offlineWithDescId,
          label: "aliyun",
          platform: { os: "linux", arch: "x64", machine: "cloud" },
          serverVersion: "0.1.10",
          orchestrationProtocolVersion: 2,
          capabilities: { repositoryIdentity: true, threadSettlement: true },
        },
      });
      configureClusterTrustRuntime(testStateDir, {
        environmentId: offlineWithoutDescId,
        label: "legacy-peer",
        endpoints: ["http://10.144.144.250:58182"],
      });
      const { handler, dispose } = HttpRouter.toWebHandler(
        MeshGatewayProxy.makeLayer({
          readNatsStatus: () => ({
            enabled: true,
            connected: true,
            server: "10.144.144.3:4222",
            nodeId: entryEnvironmentId,
            label: "laptop",
            streamName: "T3_MESH_EVENTS",
            kvBuckets: ["t3_trust"],
            onlineNodes: [],
            lastError: null,
            meshRelease: "0.1.14-mesh.13",
          }),
        }).pipe(
          Layer.provideMerge(
            Layer.mock(SessionStore.SessionStore, {
              cookieName: "test-cookie",
              legacyCookieName: undefined,
              awaitInvalidation: () => Effect.never,
            }),
          ),
          Layer.provideMerge(
            Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
              authenticateHttpRequest: () => Effect.succeed(session),
            } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
          ),
          Layer.provideMerge(
            Layer.succeed(PeerLinks.PeerLinks, {
              resolve: () =>
                Effect.die("must not block on PeerLinks.resolve for offline NATS peer"),
              listStored: Effect.succeed([]),
            } as unknown as PeerLinks.PeerLinks["Service"]),
          ),
          Layer.provideMerge(
            Layer.succeed(MeshEventReplication.MeshEventReplication, {
              readCachedShellSnapshot: () => Effect.fail(new Error("not cached")),
              readCachedThreadProjection: () => Effect.succeed(null),
              readAllCachedShellSnapshots: () => Effect.succeed([]),
            } as unknown as MeshEventReplication.MeshEventReplication["Service"]),
          ),
          Layer.provideMerge(
            Layer.succeed(
              HttpClient.HttpClient,
              HttpClient.make(() =>
                Effect.die("must not call upstream HTTP for offline NATS peer"),
              ),
            ),
          ),
          Layer.provideMerge(
            Layer.succeed(ServerConfig.ServerConfig, {
              stateDir: testStateDir,
              port: 3773,
            } as ServerConfig.ServerConfig["Service"]),
          ),
          Layer.provideMerge(
            Layer.succeed(ServerEnvironment.ServerEnvironment, {
              getEnvironmentId: Effect.succeed(entryEnvironmentId),
            } as ServerEnvironment.ServerEnvironment["Service"]),
          ),
        ),
        { disableLogger: true },
      );
      try {
        const descRes = await handler(
          new Request(
            `https://entry.example.test/api/mesh/proxy/${offlineWithDescId}/.well-known/t3/environment`,
          ),
          Context.empty() as never,
        );
        expect(descRes.status).toBe(200);
        const descJson = (await descRes.json()) as {
          environmentId: string;
          label: string;
          platform: { os: string };
        };
        expect(descJson.environmentId).toBe(offlineWithDescId);
        expect(descJson.label).toBe("aliyun");
        expect(descJson.platform.os).toBe("linux");

        const uncachedRes = await handler(
          new Request(
            `https://entry.example.test/api/mesh/proxy/${offlineWithoutDescId}/.well-known/t3/environment`,
          ),
          Context.empty() as never,
        );
        expect(uncachedRes.status).toBe(502);
      } finally {
        dispose();
      }
    }),
);

it.effect(
  "streams >1 MiB WebSocket frames and proxies non-privileged preview ports while blocking internal server port",
  () =>
    Effect.gen(function* () {
      const previewServer = yield* Effect.acquireRelease(
        Effect.promise(
          () =>
            new Promise<NodeHttp.Server>((resolve) => {
              const srv = NodeHttp.createServer((req, res) => {
                res.writeHead(200, { "content-type": "text/plain" });
                res.end(`preview:${req.url}`);
              });
              srv.listen(0, "127.0.0.1", () => resolve(srv));
            }),
        ),
        (srv) => Effect.promise(() => new Promise<void>((r) => srv.close(() => r()))),
      );
      const previewAddr = previewServer.address();
      if (typeof previewAddr !== "object" || previewAddr === null) {
        throw new Error("Missing preview port");
      }

      const upstreamWs = yield* Effect.acquireRelease(
        Effect.sync(() => new NodeWS.WebSocketServer({ port: 0 })),
        (server) =>
          Effect.promise(
            () =>
              new Promise<void>((resolve) => {
                for (const c of server.clients) c.terminate();
                server.close(() => resolve());
              }),
          ),
      );
      if (!upstreamWs.address()) {
        yield* Effect.promise(() => new Promise<void>((r) => upstreamWs.once("listening", r)));
      }
      const wsAddr = upstreamWs.address();
      if (typeof wsAddr !== "object" || wsAddr === null) throw new Error("Missing ws port");
      upstreamWs.on("connection", (socket) => {
        socket.on("message", (data, isBinary) =>
          socket.send(isBinary ? data : data.toString("utf8"), { binary: isBinary }),
        );
      });

      const layer = HttpRouter.serve(
        MeshGatewayProxy.layer.pipe(Layer.provide(FetchHttpClient.layer)),
        { disableListenLog: true },
      ).pipe(
        Layer.provideMerge(NodeHttpServer.layerTest),
        Layer.provide(
          Layer.succeed(ServerConfig.ServerConfig, {
            stateDir: "C:/test-state",
            port: 3773,
          } as ServerConfig.ServerConfig["Service"]),
        ),
        Layer.provide(
          Layer.succeed(ServerEnvironment.ServerEnvironment, {
            getEnvironmentId: Effect.succeed(entryEnvironmentId),
          } as ServerEnvironment.ServerEnvironment["Service"]),
        ),
        Layer.provide(
          Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
            authenticateHttpRequest: () => Effect.succeed(session),
            authenticateWebSocketUpgrade: () => Effect.succeed(session),
          } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
        ),
        Layer.provide(
          Layer.succeed(PeerLinks.PeerLinks, {
            resolve: () =>
              Effect.succeed({
                url: `http://127.0.0.1:${wsAddr.port}/`,
                token: "peer-token",
                link: { environmentId: targetEnvironmentId, access: "full-access" },
              }),
          } as unknown as PeerLinks.PeerLinks["Service"]),
        ),
        Layer.provide(
          Layer.mock(SessionStore.SessionStore, {
            cookieName: "test-cookie",
            legacyCookieName: undefined,
            awaitInvalidation: () => Effect.never,
          }),
        ),
      );
      const services = yield* Layer.build(layer);
      const httpOrigin = HttpServer.formatAddress(
        Context.get(services, HttpServer.HttpServer).address,
      );
      const wsOrigin = httpOrigin.replace(/^http/, "ws");

      // 1. Port-proxy to internal T3 port (3773) on self must be blocked with 403
      const blockedRes = yield* Effect.promise(() =>
        fetch(`${httpOrigin}/api/mesh/port-proxy/${entryEnvironmentId}/3773/health`),
      );
      expect(blockedRes.status).toBe(403);

      // 2. Port-proxy to local dev server port succeeds
      const okRes = yield* Effect.promise(() =>
        fetch(
          `${httpOrigin}/api/mesh/port-proxy/${entryEnvironmentId}/${previewAddr.port}/hello?x=1`,
        ),
      );
      expect(okRes.status).toBe(200);
      expect(yield* Effect.promise(() => okRes.text())).toBe("preview:/hello?x=1");

      // 3. >1 MiB binary payload over proxied RPC WebSocket
      const largePayload = new Uint8Array(1_200_000);
      for (let i = 0; i < largePayload.length; i++) largePayload[i] = i & 0xff;
      const client = yield* Effect.acquireRelease(
        Effect.sync(() => new WebSocket(`${wsOrigin}/ws/env/${targetEnvironmentId}`)),
        (socket) => Effect.sync(() => socket.close()),
      );
      client.binaryType = "arraybuffer";
      const echoed = Promise.withResolvers<Uint8Array>();
      client.addEventListener("open", () => client.send(largePayload));
      client.addEventListener("message", ({ data }) => {
        echoed.resolve(new Uint8Array(data as ArrayBuffer));
      });
      client.addEventListener("error", () => echoed.reject(new Error("Large WS echo failed")));
      const result = yield* Effect.promise(() => echoed.promise);
      expect(result.byteLength).toBe(1_200_000);
      expect(result[0]).toBe(0);
      expect(result[1_199_999]).toBe(1_199_999 & 0xff);
    }).pipe(Effect.scoped),
);

it.effect(
  "handles browser Accept-Encoding: gzip without content-length truncation even when upstream gzips",
  () =>
    Effect.gen(function* () {
      const jsonBody = JSON.stringify({
        ok: true,
        items: Array.from({ length: 200 }, (_, index) => ({
          id: `thread-${index}`,
          title: `Replicated Thread ${index}`,
        })),
      });
      const gzipped = NodeZlib.gzipSync(Buffer.from(jsonBody, "utf8"));
      let observedAcceptEncoding = "";
      const upstreamHttp = yield* Effect.acquireRelease(
        Effect.promise(
          () =>
            new Promise<NodeHttp.Server>((resolve) => {
              const srv = NodeHttp.createServer((req, res) => {
                observedAcceptEncoding = String(req.headers["accept-encoding"] ?? "");
                // Force-return gzipped body with compressed Content-Length even if identity was requested,
                // verifying both identity negotiation AND FetchHttpClient auto-gunzip header sanitization.
                res.writeHead(200, {
                  "content-type": "application/json",
                  "content-encoding": "gzip",
                  "content-length": String(gzipped.byteLength),
                });
                res.end(gzipped);
              });
              srv.listen(0, "127.0.0.1", () => resolve(srv));
            }),
        ),
        (srv) => Effect.promise(() => new Promise<void>((r) => srv.close(() => r()))),
      );
      const upstreamAddr = upstreamHttp.address();
      if (typeof upstreamAddr !== "object" || upstreamAddr === null) {
        throw new Error("Missing upstream http port");
      }

      const layer = HttpRouter.serve(
        MeshGatewayProxy.layer.pipe(Layer.provide(FetchHttpClient.layer)),
        { disableListenLog: true },
      ).pipe(
        Layer.provideMerge(NodeHttpServer.layerTest),
        Layer.provide(
          Layer.succeed(ServerConfig.ServerConfig, {
            stateDir: "C:/test-state",
            port: 3773,
          } as ServerConfig.ServerConfig["Service"]),
        ),
        Layer.provide(
          Layer.succeed(ServerEnvironment.ServerEnvironment, {
            getEnvironmentId: Effect.succeed(entryEnvironmentId),
          } as ServerEnvironment.ServerEnvironment["Service"]),
        ),
        Layer.provide(
          Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
            authenticateHttpRequest: () => Effect.succeed(session),
          } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
        ),
        Layer.provide(
          Layer.succeed(PeerLinks.PeerLinks, {
            resolve: () =>
              Effect.succeed({
                url: `http://127.0.0.1:${upstreamAddr.port}/`,
                token: "peer-token",
                link: { environmentId: targetEnvironmentId, access: "full-access" },
              }),
          } as unknown as PeerLinks.PeerLinks["Service"]),
        ),
        Layer.provide(
          Layer.mock(SessionStore.SessionStore, {
            cookieName: "test-cookie",
            legacyCookieName: undefined,
            awaitInvalidation: () => Effect.never,
          }),
        ),
      );
      const services = yield* Layer.build(layer);
      const httpOrigin = HttpServer.formatAddress(
        Context.get(services, HttpServer.HttpServer).address,
      );

      const res = yield* Effect.promise(() =>
        fetch(`${httpOrigin}/api/mesh/proxy/${targetEnvironmentId}/api/orchestration/shell`, {
          headers: { "accept-encoding": "gzip, deflate, br" },
        }),
      );
      expect(res.status).toBe(200);
      expect(observedAcceptEncoding).toBe("identity");
      const parsed = (yield* Effect.promise(() => res.json())) as {
        ok: boolean;
        items: Array<{ id: string }>;
      };
      expect(parsed.ok).toBe(true);
      expect(parsed.items).toHaveLength(200);
    }).pipe(Effect.scoped),
);

it.effect(
  "cold-starts direct HTTP and WebSocket proxy without Home or NATS using persisted known addresses, keeps cache offline, enforces auth, and fails over from stale endpoint",
  () =>
    Effect.gen(function* () {
      const entryStateDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-a2-entry-"));
      const ca = generateClusterRootCa("cluster-a2-cold-boot");
      const coldEntryId = EnvironmentId.make("a2-cold-laptop");
      const coldTargetId = EnvironmentId.make("a2-cold-s1");
      const entryKeys = generateNodeKeyPair();
      const entryCert = issueNodeCertificate({
        ca,
        environmentId: coldEntryId,
        nodePublicKeyPem: entryKeys.publicKeyPem,
        maxAccess: "full-access",
      });
      NodeFS.writeFileSync(
        NodePath.join(entryStateDir, "cluster-trust.json"),
        JSON.stringify({
          clusterId: ca.clusterId,
          selfEnvironmentId: coldEntryId,
          nodeKeyPair: entryKeys,
          caPublicKeyPem: ca.publicKeyPem,
          caPrivateKeyPem: null,
          certificate: entryCert,
          crl: null,
        }),
        "utf8",
      );
      configureClusterTrustRuntime(entryStateDir, {
        environmentId: coldEntryId,
        label: "laptop",
      });

      const deadPort = yield* Effect.promise(
        () =>
          new Promise<number>((resolve) => {
            const probe = NodeHttp.createServer();
            probe.listen(0, "127.0.0.1", () => {
              const addr = probe.address();
              const port = typeof addr === "object" && addr !== null ? addr.port : 0;
              probe.close(() => resolve(port));
            });
          }),
      );

      const verifiedAssertions: Array<string> = [];
      const targetServer = yield* Effect.acquireRelease(
        Effect.promise(
          () =>
            new Promise<NodeHttp.Server>((resolve) => {
              const srv = NodeHttp.createServer((req, res) => {
                if (req.url === "/.well-known/t3/environment") {
                  res.writeHead(200, { "content-type": "application/json" });
                  res.end(
                    JSON.stringify({
                      environmentId: coldTargetId,
                      label: "s1",
                      platform: { os: "linux", arch: "x64" },
                      serverVersion: "0.1.14",
                      capabilities: { repositoryIdentity: true },
                    }),
                  );
                  return;
                }
                const rawHeader = req.headers[MESH_DELEGATED_ASSERTION_HEADER];
                const decoded =
                  typeof rawHeader === "string" ? decodeDelegatedAssertionHeader(rawHeader) : null;
                const check =
                  decoded === null
                    ? { ok: false }
                    : verifyDelegatedPrincipalAssertion({
                        assertion: decoded,
                        selfEnvironmentId: coldTargetId,
                        caPublicKeyPem: ca.publicKeyPem,
                        clusterId: ca.clusterId,
                      });
                if (!check.ok || decoded === null) {
                  res.writeHead(401, { "content-type": "text/plain" });
                  res.end("Unauthorized");
                  return;
                }
                verifiedAssertions.push(decoded.payload.originEnvironmentId);
                res.writeHead(200, { "content-type": "application/json" });
                res.end(JSON.stringify({ ok: true, projects: [{ id: "api-s1", title: "api" }] }));
              });
              srv.listen(0, "127.0.0.1", () => resolve(srv));
            }),
        ),
        (srv) => Effect.promise(() => new Promise<void>((r) => srv.close(() => r()))),
      );
      const targetWs = yield* Effect.acquireRelease(
        Effect.sync(() => new NodeWS.WebSocketServer({ server: targetServer })),
        (wsServer) =>
          Effect.promise(
            () =>
              new Promise<void>((resolve) => {
                for (const c of wsServer.clients) c.terminate();
                wsServer.close(() => resolve());
              }),
          ),
      );
      targetWs.on("connection", (socket, req) => {
        const rawHeader = req.headers[MESH_DELEGATED_ASSERTION_HEADER];
        const decoded =
          typeof rawHeader === "string" ? decodeDelegatedAssertionHeader(rawHeader) : null;
        const check =
          decoded === null
            ? { ok: false }
            : verifyDelegatedPrincipalAssertion({
                assertion: decoded,
                selfEnvironmentId: coldTargetId,
                caPublicKeyPem: ca.publicKeyPem,
                clusterId: ca.clusterId,
              });
        if (!check.ok) {
          socket.close(1008, "Unauthorized");
          return;
        }
        socket.send("cold-boot-ws-ok");
      });
      const targetAddr = targetServer.address();
      if (typeof targetAddr !== "object" || targetAddr === null) {
        throw new Error("Missing target port");
      }

      const staleOrigin = `http://127.0.0.1:${deadPort}`;
      const liveOrigin = `http://127.0.0.1:${targetAddr.port}`;
      upsertPersistedKnownNode(entryStateDir, {
        environmentId: coldTargetId,
        label: "s1",
        endpoints: [staleOrigin, liveOrigin],
        source: "cluster-announcement",
        updatedAt: 1_000,
      });

      const offlineNats = () => ({
        enabled: true,
        connected: false,
        server: "10.144.144.3:4222",
        nodeId: coldEntryId,
        label: "laptop",
        streamName: "T3_MESH_EVENTS",
        kvBuckets: [],
        onlineNodes: [],
        lastError: "home offline",
        meshRelease: "0.1.14-mesh.14",
      });

      let rejectAuth = false;
      const layer = HttpRouter.serve(
        MeshGatewayProxy.makeLayer({ readNatsStatus: offlineNats }).pipe(
          Layer.provide(FetchHttpClient.layer),
        ),
        { disableListenLog: true },
      ).pipe(
        Layer.provideMerge(NodeHttpServer.layerTest),
        Layer.provide(
          Layer.succeed(ServerConfig.ServerConfig, {
            stateDir: entryStateDir,
            port: 3773,
          } as ServerConfig.ServerConfig["Service"]),
        ),
        Layer.provide(
          Layer.succeed(ServerEnvironment.ServerEnvironment, {
            getEnvironmentId: Effect.succeed(coldEntryId),
          } as ServerEnvironment.ServerEnvironment["Service"]),
        ),
        Layer.provide(
          Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
            authenticateHttpRequest: () =>
              rejectAuth
                ? Effect.fail(
                    new EnvironmentAuth.ServerAuthInvalidCredentialError({
                      diagnostic: "unauthenticated",
                    }),
                  )
                : Effect.succeed(session),
            authenticateWebSocketUpgrade: () => Effect.succeed(session),
          } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
        ),
        Layer.provide(
          Layer.succeed(PeerLinks.PeerLinks, {
            resolve: () => Effect.fail(new Error("not linked")),
            listStored: Effect.succeed([]),
          } as unknown as PeerLinks.PeerLinks["Service"]),
        ),
        Layer.provide(
          Layer.mock(SessionStore.SessionStore, {
            cookieName: "test-cookie",
            legacyCookieName: undefined,
            awaitInvalidation: () => Effect.never,
          }),
        ),
      );
      try {
        const services = yield* Layer.build(layer);
        const httpOrigin = HttpServer.formatAddress(
          Context.get(services, HttpServer.HttpServer).address,
        );
        const wsOrigin = httpOrigin.replace(/^http/, "ws");

        const nodesRes = yield* Effect.promise(() => fetch(`${httpOrigin}/api/mesh/gateway/nodes`));
        expect(nodesRes.status).toBe(200);
        const nodesJson = (yield* Effect.promise(() => nodesRes.json())) as {
          nodes: Array<{ environmentId: string; label: string; online: boolean }>;
        };
        expect(nodesJson.nodes).toContainEqual({
          environmentId: coldTargetId,
          label: "s1",
          online: false,
        });

        rejectAuth = true;
        const unauthRes = yield* Effect.promise(() =>
          fetch(`${httpOrigin}/api/mesh/proxy/${coldTargetId}/api/projects`),
        );
        expect(unauthRes.status).toBe(401);
        rejectAuth = false;

        const projRes = yield* Effect.promise(() =>
          fetch(`${httpOrigin}/api/mesh/proxy/${coldTargetId}/api/projects`),
        );
        expect(projRes.status).toBe(200);
        const projJson = (yield* Effect.promise(() => projRes.json())) as {
          ok: boolean;
          projects: Array<{ id: string }>;
        };
        expect(projJson.ok).toBe(true);
        expect(projJson.projects[0]?.id).toBe("api-s1");
        expect(verifiedAssertions).toEqual([coldEntryId]);

        const promoted = loadPersistedKnownNodes(entryStateDir).find(
          (node) => node.environmentId === coldTargetId,
        );
        expect(promoted?.endpoints[0]).toBe(liveOrigin);

        upsertPersistedKnownNode(entryStateDir, {
          environmentId: coldTargetId,
          label: "s1",
          preferredEndpoint: staleOrigin,
          endpoints: [staleOrigin, liveOrigin],
          source: "cluster-announcement",
        });
        const client = yield* Effect.acquireRelease(
          Effect.sync(() => new WebSocket(`${wsOrigin}/ws/env/${coldTargetId}`)),
          (socket) => Effect.sync(() => socket.close()),
        );
        const firstMessage = yield* Effect.promise(
          () =>
            new Promise<string>((resolve, reject) => {
              client.addEventListener("message", ({ data }) => resolve(String(data)));
              client.addEventListener("error", () => reject(new Error("WS failover failed")));
            }),
        );
        expect(firstMessage).toBe("cold-boot-ws-ok");
      } finally {
        NodeFS.rmSync(entryStateDir, { recursive: true, force: true });
      }
    }).pipe(Effect.scoped),
);

it.live(
  "rejects stale addresses serving a different node identity with an explainable error and blocks revoked targets",
  () =>
    Effect.promise(async () => {
      const stateDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-a2-mismatch-"));
      try {
        const ca = generateClusterRootCa("cluster-a2-mismatch");
        const entryId = EnvironmentId.make("a2-mismatch-entry");
        const wantedNodeB = EnvironmentId.make("a2-node-b");
        const wrongNodeC = EnvironmentId.make("a2-node-c");
        const revokedNodeD = EnvironmentId.make("a2-node-revoked");
        const entryKeys = generateNodeKeyPair();
        const crl = issueRevocationList({
          ca,
          clusterEpoch: 2,
          revokedEnvironmentIds: [revokedNodeD],
        });
        NodeFS.writeFileSync(
          NodePath.join(stateDir, "cluster-trust.json"),
          JSON.stringify({
            clusterId: ca.clusterId,
            selfEnvironmentId: entryId,
            nodeKeyPair: entryKeys,
            caPublicKeyPem: ca.publicKeyPem,
            caPrivateKeyPem: null,
            certificate: issueNodeCertificate({
              ca,
              environmentId: entryId,
              nodePublicKeyPem: entryKeys.publicKeyPem,
              maxAccess: "full-access",
            }),
            crl: null,
          }),
          "utf8",
        );
        upsertPersistedKnownNode(stateDir, {
          environmentId: wantedNodeB,
          label: "s1",
          endpoints: ["http://10.144.144.20:3773"],
          source: "cluster-announcement",
        });
        upsertPersistedKnownNode(stateDir, {
          environmentId: revokedNodeD,
          label: "revoked-s3",
          endpoints: ["http://10.144.144.99:3773"],
          source: "cluster-announcement",
        });
        NodeFS.writeFileSync(
          NodePath.join(stateDir, "cluster-trust.json"),
          JSON.stringify({
            clusterId: ca.clusterId,
            selfEnvironmentId: entryId,
            nodeKeyPair: entryKeys,
            caPublicKeyPem: ca.publicKeyPem,
            caPrivateKeyPem: null,
            certificate: issueNodeCertificate({
              ca,
              environmentId: entryId,
              nodePublicKeyPem: entryKeys.publicKeyPem,
              maxAccess: "full-access",
            }),
            crl,
          }),
          "utf8",
        );
        configureClusterTrustRuntime(stateDir, {
          environmentId: entryId,
          label: "laptop",
        });

        const requestedUrls: Array<string> = [];
        const client = HttpClient.make((request) => {
          requestedUrls.push(request.url);
          return Effect.succeed(
            HttpClientResponse.fromWeb(
              request,
              Response.json({
                environmentId: wrongNodeC,
                label: "s2-reused-ip",
                platform: { os: "linux", arch: "x64" },
                serverVersion: "0.1.14",
                capabilities: { repositoryIdentity: true },
              }),
            ),
          );
        });
        const offlineNats = () => ({
          enabled: true,
          connected: false,
          server: "10.144.144.3:4222",
          nodeId: entryId,
          label: "laptop",
          streamName: "T3_MESH_EVENTS",
          kvBuckets: [],
          onlineNodes: [],
          lastError: "nats offline",
          meshRelease: "0.1.14-mesh.14",
        });
        const { handler, dispose } = HttpRouter.toWebHandler(
          MeshGatewayProxy.makeLayer({ readNatsStatus: offlineNats }).pipe(
            Layer.provideMerge(
              Layer.mock(SessionStore.SessionStore, {
                cookieName: "test-cookie",
                legacyCookieName: undefined,
                awaitInvalidation: () => Effect.never,
              }),
            ),
            Layer.provideMerge(
              Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
                authenticateHttpRequest: () => Effect.succeed(session),
              } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
            ),
            Layer.provideMerge(
              Layer.succeed(PeerLinks.PeerLinks, {
                resolve: () => Effect.fail(new Error("not linked")),
                listStored: Effect.succeed([]),
              } as unknown as PeerLinks.PeerLinks["Service"]),
            ),
            Layer.provideMerge(Layer.succeed(HttpClient.HttpClient, client)),
            Layer.provideMerge(
              Layer.succeed(ServerConfig.ServerConfig, {
                stateDir,
                port: 3773,
              } as ServerConfig.ServerConfig["Service"]),
            ),
            Layer.provideMerge(
              Layer.succeed(ServerEnvironment.ServerEnvironment, {
                getEnvironmentId: Effect.succeed(entryId),
              } as ServerEnvironment.ServerEnvironment["Service"]),
            ),
          ),
          { disableLogger: true },
        );
        try {
          const mismatchRes = await handler(
            new Request(`https://entry.example.test/api/mesh/proxy/${wantedNodeB}/api/projects`),
            Context.empty() as never,
          );
          expect(mismatchRes.status).toBe(502);
          expect(mismatchRes.headers.get("x-t3-mesh-failure-reason")).toBe("identity_mismatch");
          const mismatchBody = await mismatchRes.text();
          expect(mismatchBody).toContain(`expected=${wantedNodeB}`);
          expect(mismatchBody).toContain(`actual=${wrongNodeC}`);
          expect(loadPersistedKnownNodes(stateDir)).toEqual([]);

          const revokedRes = await handler(
            new Request(`https://entry.example.test/api/mesh/proxy/${revokedNodeD}/api/projects`),
            Context.empty() as never,
          );
          expect(revokedRes.status).toBe(403);
          expect(revokedRes.headers.get("x-t3-mesh-failure-reason")).toBe("revoked");
          expect(requestedUrls).toEqual(["http://10.144.144.20:3773/.well-known/t3/environment"]);

          const nodesRes = await handler(
            new Request("https://entry.example.test/api/mesh/gateway/nodes"),
            Context.empty() as never,
          );
          const nodesJson = (await nodesRes.json()) as {
            nodes: Array<{ environmentId: string }>;
          };
          expect(
            nodesJson.nodes.find((node) => node.environmentId === revokedNodeD),
          ).toBeUndefined();
        } finally {
          dispose();
        }
      } finally {
        NodeFS.rmSync(stateDir, { recursive: true, force: true });
      }
    }),
);

it.layer(SqlitePersistence.layerMemory)("MeshGatewayProxy Home QA degraded reads", (it) => {
  it.effect(
    "serves origin-isolated read-only Home QA archive fallback without forging native resume or bypassing writer fence",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const stateDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-gw-home-qa-"));
        clearThreadOwnershipFenceCacheForTests();
        try {
          const ca = generateClusterRootCa("cluster-gw-home-qa");
          const gatewayEntryId = EnvironmentId.make("gw-home-qa-entry");
          const offlineNodeA = EnvironmentId.make("gw-home-qa-node-a");
          const offlineNodeB = EnvironmentId.make("gw-home-qa-node-b");
          const entryKeys = generateNodeKeyPair();
          NodeFS.writeFileSync(
            NodePath.join(stateDir, "cluster-trust.json"),
            JSON.stringify({
              clusterId: ca.clusterId,
              selfEnvironmentId: gatewayEntryId,
              nodeKeyPair: entryKeys,
              caPublicKeyPem: ca.publicKeyPem,
              caPrivateKeyPem: null,
              certificate: issueNodeCertificate({
                ca,
                environmentId: gatewayEntryId,
                nodePublicKeyPem: entryKeys.publicKeyPem,
                maxAccess: "full-access",
              }),
              crl: null,
            }),
            "utf8",
          );
          configureClusterTrustRuntime(stateDir, {
            environmentId: gatewayEntryId,
            label: "home-gateway",
          });

          const sharedThreadId = ThreadId.make("thread:shared-gw-qa");
          const refA = resolveClusterThreadRef({
            clusterId: ca.clusterId,
            originEnvironmentId: offlineNodeA,
            originThreadId: sharedThreadId,
          });
          const refB = resolveClusterThreadRef({
            clusterId: ca.clusterId,
            logicalThreadId: ThreadId.make("logical:gw-node-b-only"),
            originEnvironmentId: offlineNodeB,
            originThreadId: sharedThreadId,
          });

          yield* ingestHomeQaDelta(sql, {
            schemaVersion: 1,
            deliveryId: buildDeliveryId(refA, "message.upsert", 10, "msg-a-u1"),
            kind: "message.upsert",
            threadRef: refA,
            sequence: 10,
            revision: 10,
            occurredAt: "2026-12-14T13:00:00.000Z",
            title: "Node A Offline QA",
            message: {
              messageId: MessageId.make("msg-a-u1"),
              role: "user",
              text: "Node A question",
              createdAt: "2026-12-14T13:00:00.000Z",
              updatedAt: "2026-12-14T13:00:00.000Z",
              terminalStatus: null,
              editedAt: null,
              deletedAt: null,
              revision: 10,
            },
          });
          yield* ingestHomeQaDelta(sql, {
            schemaVersion: 1,
            deliveryId: buildDeliveryId(refA, "message.upsert", 11, "msg-a-a1"),
            kind: "message.upsert",
            threadRef: refA,
            sequence: 11,
            revision: 11,
            occurredAt: "2026-12-14T13:00:04.000Z",
            terminalStatus: "completed",
            message: {
              messageId: MessageId.make("msg-a-a1"),
              role: "assistant",
              text: "Node A answer",
              createdAt: "2026-12-14T13:00:04.000Z",
              updatedAt: "2026-12-14T13:00:04.000Z",
              terminalStatus: "completed",
              editedAt: null,
              deletedAt: null,
              revision: 11,
            },
          });
          yield* ingestHomeQaDelta(sql, {
            schemaVersion: 1,
            deliveryId: buildDeliveryId(refB, "message.upsert", 12, "msg-b-u1"),
            kind: "message.upsert",
            threadRef: refB,
            sequence: 12,
            revision: 12,
            occurredAt: "2026-12-14T13:01:00.000Z",
            title: "Node B Offline QA",
            message: {
              messageId: MessageId.make("msg-b-u1"),
              role: "user",
              text: "Node B question",
              createdAt: "2026-12-14T13:01:00.000Z",
              updatedAt: "2026-12-14T13:01:00.000Z",
              terminalStatus: null,
              editedAt: null,
              deletedAt: null,
              revision: 12,
            },
          });

          recordThreadOwnershipInMemory({
            threadId: sharedThreadId,
            ownerEnvironmentId: offlineNodeB,
            ownerEpoch: 3,
          });

          const { handler, dispose } = HttpRouter.toWebHandler(
            MeshGatewayProxy.makeLayer({
              readNatsStatus: () => ({
                enabled: true,
                connected: true,
                server: "10.144.144.3:4222",
                nodeId: gatewayEntryId,
                label: "home-gateway",
                streamName: "T3_MESH_EVENTS",
                kvBuckets: ["t3_trust"],
                onlineNodes: [],
                lastError: null,
                meshRelease: "0.1.14-mesh.14",
              }),
            }).pipe(
              Layer.provideMerge(
                Layer.mock(SessionStore.SessionStore, {
                  cookieName: "test-cookie",
                  legacyCookieName: undefined,
                  awaitInvalidation: () => Effect.never,
                }),
              ),
              Layer.provideMerge(
                Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
                  authenticateHttpRequest: () => Effect.succeed(session),
                } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
              ),
              Layer.provideMerge(
                Layer.succeed(PeerLinks.PeerLinks, {
                  resolve: () => Effect.fail(new Error("not linked")),
                  listStored: Effect.succeed([]),
                } as unknown as PeerLinks.PeerLinks["Service"]),
              ),
              Layer.provideMerge(
                Layer.succeed(MeshEventReplication.MeshEventReplication, {
                  readCachedShellSnapshot: () =>
                    Effect.succeed({
                      schemaVersion: 1 as const,
                      snapshotSequence: 0,
                      projects: [],
                      threads: [],
                      archivedThreads: [],
                    }),
                  readCachedThreadProjection: () => Effect.succeed(null),
                  readAllCachedShellSnapshots: () => Effect.succeed([]),
                  readHomeQaThread: (args: Parameters<typeof readHomeQaThread>[1]) =>
                    readHomeQaThread(sql, args),
                  readHomeQaThreadByLegacyRef: (
                    args: Parameters<typeof readHomeQaThreadByLegacyRef>[1],
                  ) => readHomeQaThreadByLegacyRef(sql, args),
                  listHomeQaThreads: (args: Parameters<typeof listHomeQaThreads>[1]) =>
                    listHomeQaThreads(sql, args),
                } as unknown as MeshEventReplication.MeshEventReplication["Service"]),
              ),
              Layer.provideMerge(
                Layer.succeed(
                  HttpClient.HttpClient,
                  HttpClient.make(() => Effect.die("must not call upstream HTTP when offline")),
                ),
              ),
              Layer.provideMerge(
                Layer.succeed(ServerConfig.ServerConfig, {
                  stateDir,
                  port: 3773,
                } as ServerConfig.ServerConfig["Service"]),
              ),
              Layer.provideMerge(
                Layer.succeed(ServerEnvironment.ServerEnvironment, {
                  getEnvironmentId: Effect.succeed(gatewayEntryId),
                } as ServerEnvironment.ServerEnvironment["Service"]),
              ),
            ),
            { disableLogger: true },
          );
          try {
            const shellRes = yield* Effect.promise(() =>
              handler(
                new Request(
                  `https://entry.example.test/api/mesh/proxy/${offlineNodeA}/api/orchestration/shell`,
                ),
                Context.empty() as never,
              ),
            );
            expect(shellRes.status).toBe(200);
            expect(shellRes.headers.get("x-t3-mesh-offline-source")).toBe("home-qa-archive");
            expect(shellRes.headers.get("x-t3-mesh-read-only")).toBe("1");
            const shellJson = (yield* Effect.promise(() => shellRes.json())) as {
              snapshotSequence: number;
              projects: Array<{ id: string }>;
              threads: Array<{ id: string; title: string; activeProviderThreadId: string | null }>;
            };
            expect(shellJson.snapshotSequence).toBe(11);
            expect(shellJson.projects).toHaveLength(1);
            expect(shellJson.threads).toHaveLength(1);
            expect(shellJson.threads[0]?.title).toBe("Node A Offline QA");
            expect(shellJson.threads[0]?.activeProviderThreadId).toBeNull();

            const threadRes = yield* Effect.promise(() =>
              handler(
                new Request(
                  `https://entry.example.test/api/mesh/proxy/${offlineNodeA}/api/orchestration/threads/${encodeURIComponent(sharedThreadId)}`,
                ),
                Context.empty() as never,
              ),
            );
            expect(threadRes.status).toBe(200);
            expect(threadRes.headers.get("x-t3-mesh-offline-source")).toBe("home-qa-archive");
            const threadJson = (yield* Effect.promise(() => threadRes.json())) as {
              snapshotSequence: number;
              projection: {
                thread: { activeProviderThreadId: string | null; forkedFrom: unknown };
                providerSessions: Array<unknown>;
                providerThreads: Array<unknown>;
                runs: Array<unknown>;
                checkpoints: Array<unknown>;
                messages: Array<{ text: string }>;
              };
            };
            expect(threadJson.projection.thread.activeProviderThreadId).toBeNull();
            expect(threadJson.projection.thread.forkedFrom).toBeNull();
            expect(threadJson.projection.providerSessions).toEqual([]);
            expect(threadJson.projection.providerThreads).toEqual([]);
            expect(threadJson.projection.runs).toEqual([]);
            expect(threadJson.projection.checkpoints).toEqual([]);
            expect(threadJson.projection.messages.map((m) => m.text)).toEqual([
              "Node A question",
              "Node A answer",
            ]);

            const boundedRes = yield* Effect.promise(() =>
              handler(
                new Request(
                  `https://entry.example.test/api/mesh/proxy/${offlineNodeA}/api/orchestration/threads/${encodeURIComponent(sharedThreadId)}/bounded`,
                ),
                Context.empty() as never,
              ),
            );
            expect(boundedRes.status).toBe(200);
            expect(boundedRes.headers.get("x-t3-mesh-offline-source")).toBe("home-qa-archive");

            const crossOriginRes = yield* Effect.promise(() =>
              handler(
                new Request(
                  `https://entry.example.test/api/mesh/proxy/${offlineNodeA}/api/orchestration/threads/${encodeURIComponent(refB.logicalThreadId)}`,
                ),
                Context.empty() as never,
              ),
            );
            expect(crossOriginRes.status).toBe(502);

            const mutateRes = yield* Effect.promise(() =>
              handler(
                new Request(
                  `https://entry.example.test/api/mesh/proxy/${offlineNodeA}/api/orchestration/threads/${encodeURIComponent(sharedThreadId)}`,
                  { method: "POST", body: JSON.stringify({ text: "write attempt" }) },
                ),
                Context.empty() as never,
              ),
            );
            expect(mutateRes.status).toBe(502);
            expect(getFencedOutThreadOwner(sharedThreadId, offlineNodeA)?.ownerEnvironmentId).toBe(
              offlineNodeB,
            );

            const nodesRes = yield* Effect.promise(() =>
              handler(
                new Request("https://entry.example.test/api/mesh/gateway/nodes"),
                Context.empty() as never,
              ),
            );
            expect(nodesRes.status).toBe(200);
            const nodesJson = (yield* Effect.promise(() => nodesRes.json())) as {
              nodes: Array<{ environmentId: string; online: boolean }>;
            };
            expect(nodesJson.nodes).toContainEqual(
              expect.objectContaining({ environmentId: offlineNodeA, online: false }),
            );
            expect(nodesJson.nodes).toContainEqual(
              expect.objectContaining({ environmentId: offlineNodeB, online: false }),
            );
          } finally {
            dispose();
          }
        } finally {
          clearThreadOwnershipFenceCacheForTests();
          NodeFS.rmSync(stateDir, { recursive: true, force: true });
        }
      }),
  );
});
