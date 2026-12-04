// @effect-diagnostics nodeBuiltinImport:off globalFetchInEffect:off globalErrorInEffectFailure:off
import {
  AuthOrchestrationReadScope,
  AuthSessionId,
  EnvironmentId,
} from "@t3tools/contracts";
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
import * as NodeHttp from "node:http";
import * as NodeZlib from "node:zlib";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import { configureClusterTrustRuntime } from "./ClusterTrust.ts";
import * as MeshEventReplication from "./MeshEventReplication.ts";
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
  const requests: Array<{ readonly url: string; readonly headers: Readonly<Record<string, string>> }> = [];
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
    return Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        response,
      ),
    );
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
              ? Effect.fail(new EnvironmentAuth.ServerAuthInvalidCredentialError({ diagnostic: "invalid" }))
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
      expect(proxy.requests[0]?.url).toBe(
        "https://target.example.test/.well-known/t3/environment",
      );
    } finally {
      proxy.dispose();
    }
  }),
);

it.effect("bridges direct RPC WebSockets in both directions and preserves text and binary frames", () =>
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
      yield* Effect.promise(() => new Promise<void>((resolve) => upstream.once("listening", resolve)));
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
      Effect.sync(() =>
        new WebSocket(`${origin}/ws/env/${targetEnvironmentId}?orchestrationProtocol=2`),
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

it.live("serves offline replicated thread and shell snapshots when target node is unreachable", () =>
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
          Layer.succeed(HttpClient.HttpClient, HttpClient.make(() => Effect.die("unused"))),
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
        new Request(`https://entry.example.test/api/mesh/proxy/${offlineEnvId}/api/orchestration/shell`),
        Context.empty() as never,
      );
      expect(shellRes.status).toBe(200);
      const shellJson = (await shellRes.json()) as { snapshotSequence: number; projects: Array<{ id: string }> };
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

it.live("bypasses slow PeerLinks probes and upstream HTTP hangs when NATS marks a cluster peer offline", () =>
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
            resolve: () => Effect.die("must not block on PeerLinks.resolve for offline NATS peer"),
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
            HttpClient.make(() => Effect.die("must not call upstream HTTP for offline NATS peer")),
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
        new Request(`https://entry.example.test/api/mesh/proxy/${offlineWithDescId}/.well-known/t3/environment`),
        Context.empty() as never,
      );
      expect(descRes.status).toBe(200);
      const descJson = (await descRes.json()) as { environmentId: string; label: string; platform: { os: string } };
      expect(descJson.environmentId).toBe(offlineWithDescId);
      expect(descJson.label).toBe("aliyun");
      expect(descJson.platform.os).toBe("linux");

      const uncachedRes = await handler(
        new Request(`https://entry.example.test/api/mesh/proxy/${offlineWithoutDescId}/.well-known/t3/environment`),
        Context.empty() as never,
      );
      expect(uncachedRes.status).toBe(502);
    } finally {
      dispose();
    }
  }),
);

it.effect("streams >1 MiB WebSocket frames and proxies non-privileged preview ports while blocking internal server port", () =>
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
    const httpOrigin = HttpServer.formatAddress(Context.get(services, HttpServer.HttpServer).address);
    const wsOrigin = httpOrigin.replace(/^http/, "ws");

    // 1. Port-proxy to internal T3 port (3773) on self must be blocked with 403
    const blockedRes = yield* Effect.promise(() =>
      fetch(`${httpOrigin}/api/mesh/port-proxy/${entryEnvironmentId}/3773/health`),
    );
    expect(blockedRes.status).toBe(403);

    // 2. Port-proxy to local dev server port succeeds
    const okRes = yield* Effect.promise(() =>
      fetch(`${httpOrigin}/api/mesh/port-proxy/${entryEnvironmentId}/${previewAddr.port}/hello?x=1`),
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

it.effect("handles browser Accept-Encoding: gzip without content-length truncation even when upstream gzips", () =>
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
    const httpOrigin = HttpServer.formatAddress(Context.get(services, HttpServer.HttpServer).address);

    const res = yield* Effect.promise(() =>
      fetch(`${httpOrigin}/api/mesh/proxy/${targetEnvironmentId}/api/orchestration/shell`, {
        headers: { "accept-encoding": "gzip, deflate, br" },
      }),
    );
    expect(res.status).toBe(200);
    expect(observedAcceptEncoding).toBe("identity");
    const parsed = (yield* Effect.promise(() => res.json())) as { ok: boolean; items: Array<{ id: string }> };
    expect(parsed.ok).toBe(true);
    expect(parsed.items).toHaveLength(200);
  }).pipe(Effect.scoped),
);
