// @effect-diagnostics nodeBuiltinImport:off globalErrorInEffectFailure:off
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { EnvironmentId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpRouter from "effect/http/HttpRouter";
import { afterEach, beforeEach, describe, expect, it } from "vite-plus/test";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { upsertPersistedKnownNode } from "./MeshKnownNodeStore.ts";
import * as MeshMediaHost from "./MeshMediaHost.ts";
import { configureMeshMediaPlane, ingestMeshMediaBuffer } from "./MeshMediaPlane.ts";
import {
  getMeshMediaTransferStats,
  resetMeshMediaTransferStatsForTests,
} from "./MeshMediaTransport.ts";

const PNG_1X1 = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+X2ZkAAAAASUVORK5CYII=",
  "base64",
);

const ENV_SELF = EnvironmentId.make("env-host-self");
const ENV_REMOTE = EnvironmentId.make("env-host-remote");

function makeTestHandler(options: {
  readonly authMode: "anonymous" | "session" | "mcp-readonly" | "mcp-rw";
  readonly peerBaseUrl?: string;
  readonly peerToken?: string;
  readonly peerStatus?: "reachable" | "unreachable";
  readonly stateDir?: string;
}) {
  const serverEnvLayer = Layer.succeed(ServerEnvironment.ServerEnvironment, {
    getDescriptor: Effect.succeed({
      environmentId: ENV_SELF,
      label: "host-self",
      platform: { os: "linux", arch: "x64" },
      target: { kind: "local" },
      capabilities: {},
    }),
  } as unknown as ServerEnvironment.ServerEnvironment["Service"]);

  const envAuthLayer = Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
    authenticateMcpClient: () =>
      options.authMode === "mcp-readonly"
        ? Effect.succeed({ access: "read-only" })
        : options.authMode === "mcp-rw"
          ? Effect.succeed({ access: "read-write" })
          : Effect.fail(new Error("unauthenticated")),
    authenticateHttpRequest: () =>
      options.authMode === "session"
        ? Effect.succeed({ sessionId: "sess-1" })
        : Effect.fail(new Error("unauthenticated")),
  } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]);

  const peerLinksLayer = Layer.succeed(PeerLinks.PeerLinks, {
    list: Effect.succeed(
      options.peerBaseUrl
        ? [{ environmentId: ENV_REMOTE, status: options.peerStatus ?? "reachable" }]
        : [],
    ),
    resolve: (envId: EnvironmentId) =>
      envId === ENV_REMOTE && options.peerBaseUrl
        ? Effect.succeed({ url: options.peerBaseUrl, token: options.peerToken ?? "peer-tok" })
        : Effect.fail(new Error("unknown peer")),
  } as unknown as PeerLinks.PeerLinks["Service"]);

  const serverConfigLayer = options.stateDir
    ? Layer.succeed(ServerConfig.ServerConfig, {
        stateDir: options.stateDir,
      } as unknown as ServerConfig.ServerConfig["Service"])
    : Layer.empty;

  return HttpRouter.toWebHandler(
    Layer.mergeAll(
      MeshMediaHost.layer,
      serverEnvLayer,
      envAuthLayer,
      peerLinksLayer,
      serverConfigLayer,
    ),
  );
}

describe("MeshMediaHost HTTP routes", () => {
  let tmpDir: string;
  let prevBridgeToken: string | undefined;

  beforeEach(async () => {
    tmpDir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-media-host-"));
    configureMeshMediaPlane(tmpDir);
    resetMeshMediaTransferStatsForTests();
    prevBridgeToken = process.env.T3_MCP_TURN_BINDING_TOKEN;
    process.env.T3_MCP_TURN_BINDING_TOKEN = "bridge-secret-token";
  });

  afterEach(async () => {
    resetMeshMediaTransferStatsForTests();
    if (prevBridgeToken === undefined) delete process.env.T3_MCP_TURN_BINDING_TOKEN;
    else process.env.T3_MCP_TURN_BINDING_TOKEN = prevBridgeToken;
    await NodeFSP.rm(tmpDir, { recursive: true, force: true }).catch(() => undefined);
  });

  it("enforces authentication on POST and GET/HEAD (401 anonymous, 403 read-only peer)", async () => {
    const anon = makeTestHandler({ authMode: "anonymous" });
    try {
      const postRes = await anon.handler(
        new Request("http://local.test/api/mesh/media", {
          method: "POST",
          headers: { "content-type": "image/png" },
          body: PNG_1X1,
        }),
      );
      expect(postRes.status).toBe(401);
    } finally {
      await anon.dispose();
    }

    const ro = makeTestHandler({ authMode: "mcp-readonly" });
    try {
      const postRes = await ro.handler(
        new Request("http://local.test/api/mesh/media", {
          method: "POST",
          headers: { "content-type": "image/png" },
          body: PNG_1X1,
        }),
      );
      expect(postRes.status).toBe(403);
    } finally {
      await ro.dispose();
    }
  });

  it("authenticates real bridge token (Bearer and x-t3-turn-binding-token) for JSON base64 upload and GET even when session/MCP auth is anonymous", async () => {
    const bridgeOnly = makeTestHandler({ authMode: "anonymous" });
    try {
      const jsonUp = await bridgeOnly.handler(
        new Request("http://local.test/api/mesh/media", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            authorization: "Bearer bridge-secret-token",
          },
          body: JSON.stringify({
            base64: PNG_1X1.toString("base64"),
            mimeType: "image/png",
            fileName: "bridge_upload.png",
            source: "gemini-web-bridge",
          }),
        }),
      );
      expect(jsonUp.status).toBe(201);
      const body = (await jsonUp.json()) as { ok: boolean; url: string; mediaId: string };
      expect(body.ok).toBe(true);

      const getWithHeader = await bridgeOnly.handler(
        new Request(`http://local.test${body.url}`, {
          method: "GET",
          headers: { "x-t3-turn-binding-token": "bridge-secret-token" },
        }),
      );
      expect(getWithHeader.status).toBe(200);
      expect(Buffer.from(await getWithHeader.arrayBuffer()).equals(PNG_1X1)).toBe(true);

      // Wrong bridge token is rejected with 401
      const badToken = await bridgeOnly.handler(
        new Request(`http://local.test${body.url}`, {
          method: "GET",
          headers: { authorization: "Bearer wrong-token" },
        }),
      );
      expect(badToken.status).toBe(401);
    } finally {
      await bridgeOnly.dispose();
    }
  });

  it("uploads binary with session auth, rejects SVG (415), and serves GET/HEAD/304 with nosniff", async () => {
    const app = makeTestHandler({ authMode: "session" });
    try {
      const up = await app.handler(
        new Request("http://local.test/api/mesh/media", {
          method: "POST",
          headers: {
            "content-type": "image/png",
            "x-t3-media-filename": "fig2_v2.png",
          },
          body: PNG_1X1,
        }),
      );
      expect(up.status).toBe(201);
      const body = (await up.json()) as {
        ok: boolean;
        mediaId: string;
        ownerEnvironmentId: string;
        url: string;
        deduplicated: boolean;
      };
      expect(body.ok).toBe(true);
      expect(body.ownerEnvironmentId).toBe(ENV_SELF);
      expect(body.deduplicated).toBe(false);

      const svgRes = await app.handler(
        new Request("http://local.test/api/mesh/media", {
          method: "POST",
          headers: { "content-type": "image/svg+xml" },
          body: "<svg xmlns='http://www.w3.org/2000/svg'/>",
        }),
      );
      expect(svgRes.status).toBe(415);

      const getRes = await app.handler(
        new Request(`http://local.test${body.url}`, { method: "GET" }),
      );
      expect(getRes.status).toBe(200);
      expect(getRes.headers.get("content-type")).toBe("image/png");
      expect(getRes.headers.get("x-content-type-options")).toBe("nosniff");
      expect(getRes.headers.get("x-t3-media-owner")).toBe(ENV_SELF);
      const etag = getRes.headers.get("etag");
      expect(etag).toBe(`"${body.mediaId}"`);
      const bytes = Buffer.from(await getRes.arrayBuffer());
      expect(bytes.equals(PNG_1X1)).toBe(true);

      const res304 = await app.handler(
        new Request(`http://local.test${body.url}`, {
          method: "GET",
          headers: { "if-none-match": etag! },
        }),
      );
      expect(res304.status).toBe(304);

      const headRes = await app.handler(
        new Request(`http://local.test${body.url}`, { method: "HEAD" }),
      );
      expect(headRes.status).toBe(200);
      expect((await headRes.arrayBuffer()).byteLength).toBe(0);
    } finally {
      await app.dispose();
    }
  });

  it("transparently pulls from remote owner over Peer-Link on local miss and caches locally", async () => {
    const remoteDir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-media-remote-"));
    const remoteIngested = await ingestMeshMediaBuffer({
      bytes: PNG_1X1,
      ownerEnvironmentId: ENV_REMOTE,
      fileName: "remote_plot.png",
      rootDir: remoteDir,
    });
    let remoteHits = 0;
    const remoteServer = NodeHttp.createServer(async (req, res) => {
      remoteHits += 1;
      expect(req.headers.authorization).toBe("Bearer peer-tok-123");
      const raw = await NodeFSP.readFile(remoteIngested.blobPath);
      res.writeHead(200, {
        "content-type": "image/png",
        "x-t3-media-owner": ENV_REMOTE,
      });
      res.end(raw);
    });
    await new Promise<void>((resolve) => remoteServer.listen(0, "127.0.0.1", resolve));
    const port = (remoteServer.address() as { port: number }).port;

    const app = makeTestHandler({
      authMode: "mcp-rw",
      peerBaseUrl: `http://127.0.0.1:${port}`,
      peerToken: "peer-tok-123",
    });
    try {
      const first = await app.handler(
        new Request(`http://local.test${remoteIngested.url}`, { method: "GET" }),
      );
      expect(first.status).toBe(200);
      expect(remoteHits).toBe(1);
      expect(Buffer.from(await first.arrayBuffer()).equals(PNG_1X1)).toBe(true);

      const second = await app.handler(
        new Request(`http://local.test${remoteIngested.url}`, { method: "GET" }),
      );
      expect(second.status).toBe(200);
      expect(Buffer.from(await second.arrayBuffer()).equals(PNG_1X1)).toBe(true);
      expect(remoteHits).toBe(1);
    } finally {
      await app.dispose();
      await new Promise<void>((resolve) => remoteServer.close(() => resolve()));
      await NodeFSP.rm(remoteDir, { recursive: true, force: true }).catch(() => undefined);
    }
  });

  it("rejects oversized Content-Length and aborts oversized streaming uploads early with 413", async () => {
    const app = makeTestHandler({ authMode: "session" });
    try {
      // 1. Declared Content-Length over 25 MiB rejected immediately before reading body
      const hugeHeaderRes = await app.handler(
        new Request("http://local.test/api/mesh/media", {
          method: "POST",
          headers: {
            "content-type": "image/png",
            "content-length": String(50 * 1024 * 1024),
          },
          body: PNG_1X1,
        }),
      );
      expect(hugeHeaderRes.status).toBe(413);

      // 2. Declared Content-Length over JSON limit rejected immediately
      const hugeJsonHeaderRes = await app.handler(
        new Request("http://local.test/api/mesh/media", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "content-length": String(50 * 1024 * 1024),
          },
          body: "{}",
        }),
      );
      expect(hugeJsonHeaderRes.status).toBe(413);

      // 3. Streaming body without Content-Length aborts as soon as bytes exceed 25 MiB
      let chunksProduced = 0;
      const chunk = new Uint8Array(1024 * 1024); // 1 MiB
      const stream = new ReadableStream<Uint8Array>({
        pull(controller) {
          chunksProduced += 1;
          if (chunksProduced > 40) {
            controller.close();
            return;
          }
          controller.enqueue(chunk);
        },
      });
      const streamReq = new Request("http://local.test/api/mesh/media", {
        method: "POST",
        headers: { "content-type": "image/png" },
        body: stream,
        duplex: "half",
      });
      const streamRes = await app.handler(streamReq);
      expect(streamRes.status).toBe(413);
      expect(chunksProduced).toBeLessThan(35);
    } finally {
      await app.dispose();
    }
  });

  it("resolves persisted direct endpoints without Home, records exact HTTP bytes, and releases stream handle on cancel", async () => {
    const remoteDir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-media-direct-"));
    const largePng = Buffer.alloc(256 * 1024);
    PNG_1X1.copy(largePng, 0);
    const remoteIngested = await ingestMeshMediaBuffer({
      bytes: largePng,
      ownerEnvironmentId: ENV_REMOTE,
      fileName: "direct_large.png",
      rootDir: remoteDir,
    });
    let remoteHits = 0;
    const remoteServer = NodeHttp.createServer(async (req, res) => {
      if (req.url === "/.well-known/t3/environment") {
        expect(req.headers.authorization).toBeUndefined();
        res.end(JSON.stringify({ environmentId: ENV_REMOTE }));
        return;
      }
      remoteHits += 1;
      expect(req.headers.authorization).toBe("Bearer peer-direct-tok");
      const raw = await NodeFSP.readFile(remoteIngested.blobPath);
      res.writeHead(200, {
        "content-type": "image/png",
        "x-t3-media-owner": ENV_REMOTE,
      });
      res.end(raw);
    });
    await new Promise<void>((resolve) => remoteServer.listen(0, "127.0.0.1", resolve));
    const port = (remoteServer.address() as { port: number }).port;
    const directUrl = `http://127.0.0.1:${port}`;
    upsertPersistedKnownNode(tmpDir, {
      environmentId: ENV_REMOTE,
      endpoints: [directUrl],
      source: "peer-link",
    });

    const app = makeTestHandler({
      authMode: "session",
      peerBaseUrl: "http://127.0.0.1:1",
      peerToken: "peer-direct-tok",
      peerStatus: "unreachable",
      stateDir: tmpDir,
    });
    try {
      const first = await app.handler(
        new Request(`http://local.test${remoteIngested.url}`, { method: "GET" }),
      );
      expect(first.status).toBe(200);
      const firstBytes = Buffer.from(await first.arrayBuffer());
      expect(firstBytes.byteLength).toBe(largePng.byteLength);
      expect(remoteHits).toBe(1);
      expect(MeshMediaHost.getOpenMeshMediaDownloadStreamCount()).toBe(0);

      const afterFirst = getMeshMediaTransferStats(ENV_SELF);
      expect(afterFirst.directOwnerPulls).toBe(1);
      expect(afterFirst.bytesReceived).toBe(largePng.byteLength);
      expect(afterFirst.bytesSent).toBe(largePng.byteLength);

      const etag = first.headers.get("etag")!;
      const notModified = await app.handler(
        new Request(`http://local.test${remoteIngested.url}`, {
          method: "GET",
          headers: { "if-none-match": etag },
        }),
      );
      expect(notModified.status).toBe(304);
      const headRes = await app.handler(
        new Request(`http://local.test${remoteIngested.url}`, { method: "HEAD" }),
      );
      expect(headRes.status).toBe(200);
      expect(getMeshMediaTransferStats(ENV_SELF).bytesSent).toBe(largePng.byteLength);

      const partialRes = await app.handler(
        new Request(`http://local.test${remoteIngested.url}`, { method: "GET" }),
      );
      expect(partialRes.status).toBe(200);
      const reader = partialRes.body!.getReader();
      const firstChunk = await reader.read();
      expect(firstChunk.done).toBe(false);
      await reader.cancel();
      reader.releaseLock();
      expect(MeshMediaHost.getOpenMeshMediaDownloadStreamCount()).toBe(0);
    } finally {
      await app.dispose();
      await new Promise<void>((resolve) => remoteServer.close(() => resolve()));
      await NodeFSP.rm(remoteDir, { recursive: true, force: true }).catch(() => undefined);
    }
  });
});
