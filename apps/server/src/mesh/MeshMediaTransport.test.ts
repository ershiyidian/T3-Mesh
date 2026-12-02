// @effect-diagnostics nodeBuiltinImport:off runEffectInsideEffect:off globalTimers:off
import * as NodeFS from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import {
  ingestMeshMediaBuffer,
  readMeshMedia,
} from "./MeshMediaPlane.ts";
import {
  fetchMeshMediaFromPeers,
  MESH_MEDIA_HOPS_HEADER,
  MESH_MEDIA_OWNER_HEADER,
  MESH_MEDIA_VISITED_HEADER,
  type MeshMediaPeerTarget,
} from "./MeshMediaTransport.ts";

const PNG_BYTES = Uint8Array.from([
  0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
  0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
  0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
  0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
  0xde, 0x00, 0x00, 0x00, 0x0c, 0x49, 0x44, 0x41,
  0x54, 0x08, 0xd7, 0x63, 0xf8, 0xcf, 0xc0, 0x00,
  0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xdd, 0x8d,
  0xb0, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e,
  0x44, 0xae, 0x42, 0x60, 0x82,
]);

const envA = EnvironmentId.make("env-a");
const envB = EnvironmentId.make("env-b");
const envC = EnvironmentId.make("env-c");

describe("MeshMediaTransport", () => {
  it.effect("pulls media directly from owner, caches locally, and serves second read from cache", () =>
    Effect.gen(function* () {
      const dirA = yield* Effect.promise(() =>
        NodeFS.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-media-a-")),
      );
      const dirC = yield* Effect.promise(() =>
        NodeFS.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-media-c-")),
      );
      try {
        const storedOnC = yield* Effect.promise(() =>
          ingestMeshMediaBuffer({
            bytes: PNG_BYTES,
            ownerEnvironmentId: envC,
            fileName: "fig2_v2.png",
            rootDir: dirC,
          }),
        );
        let fetchCount = 0;
        const seenAuthHeaders: Array<string> = [];
        const fakeFetch: typeof fetch = (async (_url, init) => {
          fetchCount += 1;
          const headers = init?.headers as Record<string, string>;
          seenAuthHeaders.push(headers.authorization ?? "");
          expect(headers[MESH_MEDIA_HOPS_HEADER]).toBe("1");
          expect(headers[MESH_MEDIA_VISITED_HEADER]).toBe(envA);
          return new Response(PNG_BYTES, {
            status: 200,
            headers: {
              "content-type": "image/png",
              [MESH_MEDIA_OWNER_HEADER]: envC,
            },
          });
        }) as typeof fetch;

        const peers: ReadonlyArray<MeshMediaPeerTarget> = [
          { environmentId: envC, baseUrl: "http://10.0.0.3:3773", bearerToken: "tok-a-to-c", reachable: true },
        ];

        const pulled = yield* fetchMeshMediaFromPeers({
          mediaId: storedOnC.descriptor.mediaId,
          ownerEnvironmentId: envC,
          selfEnvironmentId: envA,
          peers,
          rootDir: dirA,
          fetchImpl: fakeFetch,
        });
        expect(pulled?.descriptor.mediaId).toBe(storedOnC.descriptor.mediaId);
        expect(pulled?.descriptor.ownerEnvironmentId).toBe(envC);
        expect(fetchCount).toBe(1);
        expect(seenAuthHeaders).toEqual(["Bearer tok-a-to-c"]);

        // Second read must hit local cache without calling network
        const cached = yield* fetchMeshMediaFromPeers({
          mediaId: storedOnC.descriptor.mediaId,
          ownerEnvironmentId: envC,
          selfEnvironmentId: envA,
          peers,
          rootDir: dirA,
          fetchImpl: fakeFetch,
        });
        expect(cached?.descriptor.mediaId).toBe(storedOnC.descriptor.mediaId);
        expect(fetchCount).toBe(1);
      } finally {
        yield* Effect.promise(() => NodeFS.rm(dirA, { recursive: true, force: true }));
        yield* Effect.promise(() => NodeFS.rm(dirC, { recursive: true, force: true }));
      }
    }),
  );

  it.effect("rejects digest mismatch and owner mismatch without caching poisoned data", () =>
    Effect.gen(function* () {
      const dirA = yield* Effect.promise(() =>
        NodeFS.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-media-poison-")),
      );
      try {
        const legit = yield* Effect.promise(() =>
          ingestMeshMediaBuffer({
            bytes: PNG_BYTES,
            ownerEnvironmentId: envC,
            rootDir: NodePath.join(dirA, "src"),
          }),
        );
        const cacheDir = NodePath.join(dirA, "cache");
        const tamperedBytes = new Uint8Array(PNG_BYTES);
        const lastIdx = tamperedBytes.length - 1;
        tamperedBytes[lastIdx] = (tamperedBytes[lastIdx] ?? 0) ^ 0xff;

        const poisonedFetch: typeof fetch = (async () =>
          new Response(tamperedBytes, {
            status: 200,
            headers: { "content-type": "image/png", [MESH_MEDIA_OWNER_HEADER]: envC },
          })) as typeof fetch;

        const resTampered = yield* fetchMeshMediaFromPeers({
          mediaId: legit.descriptor.mediaId,
          ownerEnvironmentId: envC,
          selfEnvironmentId: envA,
          peers: [{ environmentId: envC, baseUrl: "http://10.0.0.3:3773", bearerToken: "tok", reachable: true }],
          rootDir: cacheDir,
          fetchImpl: poisonedFetch,
        });
        expect(resTampered).toBeNull();
        expect(
          yield* Effect.promise(() => readMeshMedia(legit.descriptor.mediaId, { rootDir: cacheDir })),
        ).toBeNull();

        // Owner mismatch must also be rejected without caching
        const wrongOwnerFetch: typeof fetch = (async () =>
          new Response(PNG_BYTES, {
            status: 200,
            headers: { "content-type": "image/png", [MESH_MEDIA_OWNER_HEADER]: envB },
          })) as typeof fetch;
        const resWrongOwner = yield* fetchMeshMediaFromPeers({
          mediaId: legit.descriptor.mediaId,
          ownerEnvironmentId: envC,
          selfEnvironmentId: envA,
          peers: [{ environmentId: envC, baseUrl: "http://10.0.0.3:3773", bearerToken: "tok", reachable: true }],
          rootDir: cacheDir,
          fetchImpl: wrongOwnerFetch,
        });
        expect(resWrongOwner).toBeNull();
      } finally {
        yield* Effect.promise(() => NodeFS.rm(dirA, { recursive: true, force: true }));
      }
    }),
  );

  it.effect("enforces multi-hop A -> B -> C forwarding, per-hop credentials, and cycle/hop termination", () =>
    Effect.gen(function* () {
      const dirA = yield* Effect.promise(() =>
        NodeFS.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-media-hop-a-")),
      );
      const dirB = yield* Effect.promise(() =>
        NodeFS.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-media-hop-b-")),
      );
      try {
        const stored = yield* Effect.promise(() =>
          ingestMeshMediaBuffer({
            bytes: PNG_BYTES,
            ownerEnvironmentId: envC,
            rootDir: NodePath.join(dirA, "origin-c"),
          }),
        );
        const calls: Array<{ readonly url: string; readonly auth: string; readonly visited: string }> = [];

        const hopFetch: typeof fetch = (async (url, init) => {
          const u = String(url);
          const h = init?.headers as Record<string, string>;
          calls.push({
            url: u,
            auth: h.authorization ?? "",
            visited: h[MESH_MEDIA_VISITED_HEADER] ?? "",
          });
          if (u.startsWith("http://node-b")) {
            // Node B relays to Node C with its own per-hop credential, passing visited + decremented hops
            const relayed = await Effect.runPromise(
              fetchMeshMediaFromPeers({
                mediaId: stored.descriptor.mediaId,
                ownerEnvironmentId: envC,
                selfEnvironmentId: envB,
                peers: [
                  { environmentId: envA, baseUrl: "http://node-a", bearerToken: "tok-b-to-a", reachable: true },
                  { environmentId: envC, baseUrl: "http://node-c", bearerToken: "tok-b-to-c", reachable: true },
                ],
                visitedEnvironmentIds: (h[MESH_MEDIA_VISITED_HEADER] ?? "")
                  .split(",")
                  .filter(Boolean)
                  .map((v) => EnvironmentId.make(v)),
                remainingHops: Number(h[MESH_MEDIA_HOPS_HEADER] ?? "0"),
                rootDir: dirB,
                fetchImpl: hopFetch,
              }),
            );
            if (!relayed) return new Response(null, { status: 404 });
            const bytes = await NodeFS.readFile(relayed.blobPath);
            return new Response(bytes, {
              status: 200,
              headers: { "content-type": relayed.descriptor.mimeType, [MESH_MEDIA_OWNER_HEADER]: envC },
            });
          }
          if (u.startsWith("http://node-c")) {
            return new Response(PNG_BYTES, {
              status: 200,
              headers: { "content-type": "image/png", [MESH_MEDIA_OWNER_HEADER]: envC },
            });
          }
          return new Response(null, { status: 404 });
        }) as typeof fetch;

        const result = yield* fetchMeshMediaFromPeers({
          mediaId: stored.descriptor.mediaId,
          ownerEnvironmentId: envC,
          selfEnvironmentId: envA,
          peers: [{ environmentId: envB, baseUrl: "http://node-b", bearerToken: "tok-a-to-b", reachable: true }],
          remainingHops: 2,
          rootDir: NodePath.join(dirA, "cache-a"),
          fetchImpl: hopFetch,
        });
        expect(result?.descriptor.mediaId).toBe(stored.descriptor.mediaId);
        // Per-hop credentials used; node-a never queried back in cycle
        expect(calls.map((c) => c.auth)).toEqual(["Bearer tok-a-to-b", "Bearer tok-b-to-c"]);
        expect(calls[1]!.visited).toBe(`${envA},${envB}`);

        // Hop budget 0 must stop immediately without network calls
        const zeroHop = yield* fetchMeshMediaFromPeers({
          mediaId: stored.descriptor.mediaId,
          ownerEnvironmentId: envC,
          selfEnvironmentId: envA,
          peers: [{ environmentId: envB, baseUrl: "http://node-b", bearerToken: "tok-a-to-b", reachable: true }],
          remainingHops: 0,
          rootDir: NodePath.join(dirA, "cache-empty"),
          fetchImpl: hopFetch,
        });
        expect(zeroHop).toBeNull();
        expect(calls).toHaveLength(2);
      } finally {
        yield* Effect.promise(() => NodeFS.rm(dirA, { recursive: true, force: true }));
        yield* Effect.promise(() => NodeFS.rm(dirB, { recursive: true, force: true }));
      }
    }),
  );

  it("coalesces concurrent in-flight Peer-Link pulls for the same uncached mediaId into a single upstream request", async () => {
    const dirSrc = await NodeFS.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-coalesce-src-"));
    const dirCache = await NodeFS.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-coalesce-cache-"));
    try {
      const ingested = await ingestMeshMediaBuffer({
        bytes: PNG_BYTES,
        ownerEnvironmentId: envC,
        fileName: "coalesce.png",
        rootDir: dirSrc,
      });
      let upstreamHits = 0;
      const slowFetch: typeof fetch = (async () => {
        upstreamHits += 1;
        await new Promise((resolve) => setTimeout(resolve, 60));
        return new Response(PNG_BYTES, {
          status: 200,
          headers: {
            "content-type": "image/png",
            [MESH_MEDIA_OWNER_HEADER]: envC,
          },
        });
      }) as typeof fetch;

      const peers: ReadonlyArray<MeshMediaPeerTarget> = [
        {
          environmentId: envC,
          baseUrl: "http://peer-c.internal",
          bearerToken: "tok-c",
          reachable: true,
        },
      ];

      const results = await Promise.all(
        Array.from({ length: 5 }, () =>
          Effect.runPromise(
            fetchMeshMediaFromPeers({
              mediaId: ingested.descriptor.mediaId,
              ownerEnvironmentId: envC,
              selfEnvironmentId: envA,
              peers,
              rootDir: dirCache,
              fetchImpl: slowFetch,
            }),
          ),
        ),
      );
      expect(upstreamHits).toBe(1);
      for (const res of results) {
        expect(res).not.toBeNull();
        expect(res!.descriptor.mediaId).toBe(ingested.descriptor.mediaId);
        expect(res!.descriptor.ownerEnvironmentId).toBe(envC);
      }
    } finally {
      await NodeFS.rm(dirSrc, { recursive: true, force: true }).catch(() => undefined);
      await NodeFS.rm(dirCache, { recursive: true, force: true }).catch(() => undefined);
    }
  });

  it("aborts and cancels oversized streaming Peer-Link responses early without reading trailing chunks", async () => {
    const dirCache = await NodeFS.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-abort-cache-"));
    try {
      const targetId = (
        await ingestMeshMediaBuffer({
          bytes: PNG_BYTES,
          ownerEnvironmentId: envC,
          rootDir: NodePath.join(dirCache, "seed"),
        })
      ).descriptor.mediaId;

      let chunksProduced = 0;
      let cancelled = false;
      const oversizedFetch: typeof fetch = (async () => {
        const stream = new ReadableStream<Uint8Array>({
          pull(controller) {
            chunksProduced += 1;
            if (chunksProduced > 20) {
              controller.close();
              return;
            }
            controller.enqueue(new Uint8Array(64));
          },
          cancel() {
            cancelled = true;
          },
        });
        return new Response(stream, {
          status: 200,
          headers: { "content-type": "image/png", [MESH_MEDIA_OWNER_HEADER]: envC },
        });
      }) as typeof fetch;

      const result = await Effect.runPromise(
        fetchMeshMediaFromPeers({
          mediaId: targetId,
          ownerEnvironmentId: envC,
          selfEnvironmentId: envA,
          peers: [
            { environmentId: envC, baseUrl: "http://peer-c.internal", bearerToken: "tok-c", reachable: true },
          ],
          maxBytes: 128,
          rootDir: NodePath.join(dirCache, "empty"),
          fetchImpl: oversizedFetch,
        }),
      );
      expect(result).toBeNull();
      expect(cancelled).toBe(true);
      expect(chunksProduced).toBeLessThan(10);
    } finally {
      await NodeFS.rm(dirCache, { recursive: true, force: true }).catch(() => undefined);
    }
  });
});
