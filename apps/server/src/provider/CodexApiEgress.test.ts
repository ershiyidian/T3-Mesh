// @effect-diagnostics nodeBuiltinImport:off globalFetchInEffect:off globalErrorInEffectFailure:off
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { CodexApiEgressConfigError, makeCodexApiEgress } from "./CodexApiEgress.ts";

interface RecordedRequest {
  readonly method: string;
  readonly url: string;
  readonly headers: NodeHttp.IncomingHttpHeaders;
  readonly body: string;
}

interface TestUpstream {
  readonly baseUrl: string;
  readonly requests: Array<RecordedRequest>;
}

const readBodyText = (request: NodeHttp.IncomingMessage): Promise<string> =>
  new Promise((resolve, reject) => {
    const chunks: Array<Buffer> = [];
    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.once("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    request.once("error", reject);
  });

const startTestUpstream = (
  handler: (
    request: NodeHttp.IncomingMessage,
    response: NodeHttp.ServerResponse,
    recorded: RecordedRequest,
  ) => Promise<void> | void,
) =>
  Effect.acquireRelease(
    Effect.promise(async () => {
      const requests: Array<RecordedRequest> = [];
      const server = NodeHttp.createServer((request, response) => {
        void (async () => {
          const body = await readBodyText(request);
          const recorded: RecordedRequest = {
            method: request.method ?? "GET",
            url: request.url ?? "",
            headers: request.headers,
            body,
          };
          requests.push(recorded);
          await handler(request, response, recorded);
        })();
      });
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const port = (server.address() as NodeNet.AddressInfo).port;
      return {
        server,
        upstream: {
          baseUrl: `http://127.0.0.1:${port}/v1`,
          requests,
        } satisfies TestUpstream,
      };
    }),
    ({ server }) =>
      Effect.promise(
        () =>
          new Promise<void>((resolve) => {
            server.close(() => resolve());
            server.closeAllConnections();
          }),
      ),
  ).pipe(Effect.map(({ upstream }) => upstream));

const allocateClosedPort = () =>
  Effect.promise(async () => {
    const server = NodeNet.createServer();
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as NodeNet.AddressInfo).port;
    await new Promise<void>((resolve) => server.close(() => resolve()));
    return port;
  });

const startLocalHttpProxy = () =>
  Effect.acquireRelease(
    Effect.promise(async () => {
      let proxiedCount = 0;
      const server = NodeHttp.createServer((clientReq, clientRes) => {
        proxiedCount += 1;
        const target = new URL(clientReq.url ?? "");
        const upstreamReq = NodeHttp.request(
          {
            hostname: target.hostname,
            port: target.port,
            path: `${target.pathname}${target.search}`,
            method: clientReq.method,
            headers: clientReq.headers,
          },
          (upstreamRes) => {
            clientRes.writeHead(upstreamRes.statusCode ?? 502, upstreamRes.headers);
            upstreamRes.pipe(clientRes);
          },
        );
        upstreamReq.on("error", () => {
          if (!clientRes.headersSent) {
            clientRes.writeHead(502);
          }
          clientRes.end();
        });
        clientReq.pipe(upstreamReq);
      });
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const port = (server.address() as NodeNet.AddressInfo).port;
      return {
        server,
        proxyUrl: `http://127.0.0.1:${port}`,
        getProxiedCount: () => proxiedCount,
      };
    }),
    ({ server }) =>
      Effect.promise(
        () =>
          new Promise<void>((resolve) => {
            server.close(() => resolve());
            server.closeAllConnections();
          }),
      ),
  );

describe("CodexApiEgress", () => {
  it.live(
    "returns the fixed target base URL directly when configured with a single direct route",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const upstreamA = yield* startTestUpstream((_req, res) => {
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ ok: true }));
          });

          const egress = yield* makeCodexApiEgress({
            targetBaseUrl: `${upstreamA.baseUrl}/`,
            routes: [{ id: "direct", kind: "direct" }],
          });

          expect(egress.mode).toBe("direct");
          expect(egress.baseUrl).toBe(upstreamA.baseUrl);
          expect(egress.targetBaseUrl).toBe(upstreamA.baseUrl);
          expect(egress.getActiveRouteId()).toBe("direct");
          const error = yield* Effect.flip(
            egress.updateRoutes([{ id: "other", kind: "relay", relayBaseUrl: upstreamA.baseUrl }]),
          );
          expect(error.reason).toBe("direct-requires-restart");
        }),
      ),
  );

  it.live(
    "fails over before sending when the active egress refuses connection and preserves body and headers",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const deadPort = yield* allocateClosedPort();
          const upstreamB = yield* startTestUpstream((_req, res, recorded) => {
            res.writeHead(200, { "content-type": "application/json" });
            res.end(
              JSON.stringify({
                upstream: "B",
                echo: JSON.parse(recorded.body),
                auth: recorded.headers.authorization,
                session: recorded.headers["session_id"],
              }),
            );
          });

          const egress = yield* makeCodexApiEgress({
            targetBaseUrl: `http://127.0.0.1:${deadPort}/v1`,
            routes: [
              { id: "direct-dead", kind: "direct" },
              { id: "relay-b", kind: "relay", relayBaseUrl: upstreamB.baseUrl },
            ],
            preferredRouteId: "direct-dead",
          });

          expect(egress.mode).toBe("connector");

          const payload = { model: "gpt-5", input: "hello-failover" };
          const response = yield* Effect.promise(() =>
            fetch(`${egress.baseUrl}/responses?stream=false`, {
              method: "POST",
              headers: {
                "content-type": "application/json",
                authorization: "Bearer test-ephemeral-token",
                session_id: "sess-failover-1",
              },
              body: JSON.stringify(payload),
            }),
          );

          expect(response.status).toBe(200);
          const body = yield* Effect.promise(() => response.json());
          expect(body).toEqual({
            upstream: "B",
            echo: payload,
            auth: "Bearer test-ephemeral-token",
            session: "sess-failover-1",
          });
          expect(upstreamB.requests).toHaveLength(1);
          expect(upstreamB.requests[0]!.url).toBe("/v1/responses?stream=false");
          expect(egress.getActiveRouteId()).toBe("relay-b");
          expect(egress.listRoutes()).toEqual([
            {
              id: "direct-dead",
              kind: "direct",
              active: false,
              healthy: false,
              consecutivePreConnectFailures: 1,
            },
            {
              id: "relay-b",
              kind: "relay",
              active: true,
              healthy: true,
              consecutivePreConnectFailures: 0,
            },
          ]);
        }),
      ),
  );

  it.live(
    "does not resend to a secondary upstream when the active upstream has a slow first token",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const upstreamAReceived = Promise.withResolvers<void>();
          const releaseFirstToken = Promise.withResolvers<void>();

          const upstreamA = yield* startTestUpstream(async (_req, res) => {
            upstreamAReceived.resolve();
            await releaseFirstToken.promise;
            res.writeHead(200, {
              "content-type": "text/event-stream",
              "cache-control": "no-cache",
            });
            res.write('data: {"type":"response.output_text.delta","delta":"slow-"}\n\n');
            res.end('data: {"type":"response.completed","response":{"id":"resp_a"}}\n\n');
          });

          const upstreamB = yield* startTestUpstream((_req, res) => {
            res.writeHead(200, { "content-type": "text/event-stream" });
            res.end('data: {"type":"response.completed","response":{"id":"resp_b"}}\n\n');
          });

          const egress = yield* makeCodexApiEgress({
            targetBaseUrl: upstreamA.baseUrl,
            routes: [
              { id: "upstream-a", kind: "direct" },
              { id: "upstream-b", kind: "relay", relayBaseUrl: upstreamB.baseUrl },
            ],
            preferredRouteId: "upstream-a",
          });

          const pendingResponse = fetch(`${egress.baseUrl}/responses`, {
            method: "POST",
            headers: {
              "content-type": "application/json",
              authorization: "Bearer test-ephemeral-token",
            },
            body: JSON.stringify({ model: "gpt-5", stream: true }),
          });

          yield* Effect.promise(() => upstreamAReceived.promise);
          expect(upstreamA.requests).toHaveLength(1);
          expect(upstreamB.requests).toHaveLength(0);

          yield* egress.selectRoute("upstream-b");
          releaseFirstToken.resolve();
          const response = yield* Effect.promise(() => pendingResponse);
          const text = yield* Effect.promise(() => response.text());

          expect(response.status).toBe(200);
          expect(text).toContain('"delta":"slow-"');
          expect(text).toContain('"id":"resp_a"');
          expect(egress.getActiveRouteId()).toBe("upstream-b");
          expect(upstreamA.requests).toHaveLength(1);
          expect(upstreamB.requests).toHaveLength(0);
        }),
      ),
  );

  it.live("never resends after a mid-stream disconnect or post-send reset before headers", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let mode: "mid-stream" | "reset-after-body" = "mid-stream";
        const cutStream = Promise.withResolvers<void>();

        const upstreamA = yield* startTestUpstream(async (_req, res) => {
          if (mode === "mid-stream") {
            res.writeHead(200, {
              "content-type": "text/event-stream",
              "transfer-encoding": "chunked",
            });
            res.flushHeaders();
            res.write('data: {"type":"response.output_text.delta","delta":"partial"}\n\n');
            await cutStream.promise;
            res.socket?.destroy();
            return;
          }
          res.socket?.destroy();
        });

        const upstreamB = yield* startTestUpstream((_req, res) => {
          res.writeHead(200, { "content-type": "text/event-stream" });
          res.end('data: {"type":"response.completed","response":{"id":"resp_b"}}\n\n');
        });

        const egress = yield* makeCodexApiEgress({
          targetBaseUrl: upstreamA.baseUrl,
          routes: [
            { id: "upstream-a", kind: "direct" },
            { id: "upstream-b", kind: "relay", relayBaseUrl: upstreamB.baseUrl },
          ],
          preferredRouteId: "upstream-a",
        });

        const midStreamResult = yield* Effect.promise(async () => {
          const res = await fetch(`${egress.baseUrl}/responses`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ prompt: "mid-stream-cut" }),
          });
          const reader = res.body!.getReader();
          const first = await reader.read();
          const firstText = new TextDecoder().decode(first.value);
          cutStream.resolve();
          try {
            while (true) {
              const next = await reader.read();
              if (next.done) return { failed: false, firstText };
            }
          } catch (error) {
            return { failed: true, firstText, error };
          }
        });

        expect(midStreamResult.firstText).toContain('"delta":"partial"');
        expect(midStreamResult.failed).toBe(true);
        expect(upstreamA.requests).toHaveLength(1);
        expect(upstreamB.requests).toHaveLength(0);

        mode = "reset-after-body";
        const resetResponse = yield* Effect.promise(() =>
          fetch(`${egress.baseUrl}/responses`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ prompt: "reset-after-send" }),
          }),
        );

        expect(resetResponse.status).toBe(502);
        expect(upstreamA.requests).toHaveLength(2);
        expect(upstreamB.requests).toHaveLength(0);
      }),
    ),
  );

  it.live(
    "propagates client cancellation and releases the upstream connection without failing over",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const upstreamClosed = Promise.withResolvers<void>();
          const releaseStream = Promise.withResolvers<void>();

          const upstreamA = yield* startTestUpstream(async (req, res) => {
            const markClosed = () => {
              upstreamClosed.resolve();
            };
            req.once("close", markClosed);
            res.once("close", markClosed);
            res.writeHead(200, { "content-type": "text/event-stream" });
            res.flushHeaders();
            res.write('data: {"type":"response.output_text.delta","delta":"first"}\n\n');
            await releaseStream.promise;
            if (!res.destroyed && !res.writableEnded) {
              res.end();
            }
          });

          const upstreamB = yield* startTestUpstream((_req, res) => {
            res.writeHead(200, { "content-type": "text/event-stream" });
            res.end();
          });

          const egress = yield* makeCodexApiEgress({
            targetBaseUrl: upstreamA.baseUrl,
            routes: [
              { id: "upstream-a", kind: "direct" },
              { id: "upstream-b", kind: "relay", relayBaseUrl: upstreamB.baseUrl },
            ],
            preferredRouteId: "upstream-a",
          });

          const target = new URL(`${egress.baseUrl}/responses`);
          const firstChunk = yield* Effect.promise(
            () =>
              new Promise<string>((resolve) => {
                const req = NodeHttp.request(
                  {
                    hostname: target.hostname,
                    port: target.port,
                    path: target.pathname,
                    method: "POST",
                    headers: { "content-type": "application/json" },
                  },
                  (res) => {
                    res.once("data", (chunk: Buffer) => {
                      req.destroy();
                      res.destroy();
                      resolve(chunk.toString("utf8"));
                    });
                  },
                );
                req.on("error", () => undefined);
                req.end(JSON.stringify({ prompt: "cancel-me" }));
              }),
          );
          expect(firstChunk).toContain('"delta":"first"');

          yield* Effect.promise(() => upstreamClosed.promise);
          releaseStream.resolve();

          expect(upstreamA.requests).toHaveLength(1);
          expect(upstreamB.requests).toHaveLength(0);
        }),
      ),
  );

  it.live(
    "preserves streaming backpressure and byte integrity when downstream pauses reading",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const chunkCount = 32;
          const chunkSize = 32 * 1024;
          const chunks = Array.from({ length: chunkCount }, (_, index) =>
            Buffer.alloc(chunkSize, 65 + (index % 26)),
          );
          const expected = Buffer.concat(chunks);

          const upstreamA = yield* startTestUpstream(async (_req, res) => {
            res.writeHead(200, { "content-type": "application/octet-stream" });
            for (const chunk of chunks) {
              if (!res.write(chunk)) {
                await new Promise<void>((resolve) => res.once("drain", resolve));
              }
            }
            res.end();
          });

          const upstreamB = yield* startTestUpstream((_req, res) => {
            res.writeHead(200);
            res.end();
          });

          const egress = yield* makeCodexApiEgress({
            targetBaseUrl: upstreamA.baseUrl,
            routes: [
              { id: "upstream-a", kind: "direct" },
              { id: "upstream-b", kind: "relay", relayBaseUrl: upstreamB.baseUrl },
            ],
            preferredRouteId: "upstream-a",
          });

          const firstChunkSeen = Promise.withResolvers<void>();
          const allowResume = Promise.withResolvers<void>();
          const target = new URL(`${egress.baseUrl}/responses`);

          const receivedPromise = new Promise<Buffer>((resolve, reject) => {
            const req = NodeHttp.request(
              {
                hostname: target.hostname,
                port: target.port,
                path: target.pathname,
                method: "POST",
                headers: { "content-type": "application/json" },
              },
              (res) => {
                const collected: Array<Buffer> = [];
                let pausedOnce = false;
                res.on("data", (chunk: Buffer) => {
                  collected.push(chunk);
                  if (!pausedOnce) {
                    pausedOnce = true;
                    res.pause();
                    firstChunkSeen.resolve();
                    void allowResume.promise.then(() => {
                      res.resume();
                    });
                  }
                });
                res.once("end", () => resolve(Buffer.concat(collected)));
                res.once("error", reject);
              },
            );
            req.once("error", reject);
            req.end(JSON.stringify({ prompt: "backpressure" }));
          });

          yield* Effect.promise(() => firstChunkSeen.promise);
          allowResume.resolve();
          const received = yield* Effect.promise(() => receivedPromise);

          expect(received.length).toBe(expected.length);
          expect(received.equals(expected)).toBe(true);
          expect(upstreamA.requests).toHaveLength(1);
          expect(upstreamB.requests).toHaveLength(0);
        }),
      ),
  );

  it.live(
    "enforces fixed target paths, rejects arbitrary forwarding, and limits forwarders to direct egress",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const upstreamA = yield* startTestUpstream((_req, res, recorded) => {
            res.writeHead(200, { "content-type": "application/json" });
            res.end(
              JSON.stringify({
                url: recorded.url,
                hopHeader: recorded.headers["x-t3-egress-hop"] ?? null,
              }),
            );
          });

          const invalidForwarder = yield* makeCodexApiEgress({
            targetBaseUrl: upstreamA.baseUrl,
            role: "forwarder",
            routes: [{ id: "bad-relay", kind: "relay", relayBaseUrl: upstreamA.baseUrl }],
          }).pipe(Effect.flip);

          expect(invalidForwarder).toBeInstanceOf(CodexApiEgressConfigError);
          expect(
            invalidForwarder._tag === "CodexApiEgressConfigError"
              ? invalidForwarder.reason
              : undefined,
          ).toBe("forwarder-non-direct-route");

          const forwarder = yield* makeCodexApiEgress({
            targetBaseUrl: upstreamA.baseUrl,
            role: "forwarder",
            routes: [{ id: "direct", kind: "direct" }],
          });

          const hostEgress = yield* makeCodexApiEgress({
            targetBaseUrl: upstreamA.baseUrl,
            routes: [
              { id: "via-forwarder", kind: "relay", relayBaseUrl: forwarder.baseUrl },
              { id: "direct", kind: "direct" },
            ],
            preferredRouteId: "via-forwarder",
          });

          const origin = new URL(hostEgress.baseUrl).origin;
          const traversalStatus = yield* Effect.promise(
            () =>
              new Promise<number>((resolve, reject) => {
                const target = new URL(hostEgress.baseUrl);
                const req = NodeHttp.request(
                  {
                    hostname: target.hostname,
                    port: target.port,
                    path: "/v1/%2e%2e/secret",
                    method: "GET",
                  },
                  (res) => {
                    res.resume();
                    resolve(res.statusCode ?? 0);
                  },
                );
                req.once("error", reject);
                req.end();
              }),
          );
          expect(traversalStatus).toBe(400);

          const outsidePrefix = yield* Effect.promise(() => fetch(`${origin}/other/path`));
          expect(outsidePrefix.status).toBe(404);

          const connectStatus = yield* Effect.promise(
            () =>
              new Promise<number>((resolve, reject) => {
                const target = new URL(hostEgress.baseUrl);
                const socket = NodeNet.connect(Number(target.port), target.hostname, () => {
                  socket.write("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n");
                });
                let data = "";
                socket.on("data", (chunk: Buffer) => {
                  data += chunk.toString("utf8");
                  const match = /^HTTP\/1\.1 (\d{3})/.exec(data);
                  if (match) {
                    socket.destroy();
                    resolve(Number(match[1]));
                  }
                });
                socket.once("error", reject);
              }),
          );
          expect(connectStatus).toBe(405);

          const loopAttempt = yield* Effect.promise(() =>
            fetch(`${hostEgress.baseUrl}/models`, {
              headers: { "x-t3-egress-hop": "1" },
            }),
          );
          expect(loopAttempt.status).toBe(508);
          expect(upstreamA.requests).toHaveLength(0);

          const singleHop = yield* Effect.promise(() => fetch(`${hostEgress.baseUrl}/models`));
          expect(singleHop.status).toBe(200);
          expect(yield* Effect.promise(() => singleHop.json())).toEqual({
            url: "/v1/models",
            hopHeader: null,
          });
          expect(upstreamA.requests).toHaveLength(1);
        }),
      ),
  );

  it.live(
    "routes through a standard HTTP proxy via Undici ProxyAgent and hot-switches routes without changing baseUrl",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const upstreamA = yield* startTestUpstream((_req, res) => {
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ upstream: "A" }));
          });
          const upstreamB = yield* startTestUpstream((_req, res) => {
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ upstream: "B" }));
          });
          const proxy = yield* startLocalHttpProxy();

          const egress = yield* makeCodexApiEgress({
            targetBaseUrl: upstreamA.baseUrl,
            routes: [
              { id: "via-proxy", kind: "proxy", proxyUrl: proxy.proxyUrl },
              { id: "upstream-b", kind: "relay", relayBaseUrl: upstreamB.baseUrl },
            ],
            preferredRouteId: "via-proxy",
          });

          const stableBaseUrl = egress.baseUrl;
          const first = yield* Effect.promise(() => fetch(`${stableBaseUrl}/models`));
          expect(first.status).toBe(200);
          expect(yield* Effect.promise(() => first.json())).toEqual({ upstream: "A" });
          expect(proxy.getProxiedCount()).toBe(1);

          yield* egress.selectRoute("upstream-b");
          expect(egress.baseUrl).toBe(stableBaseUrl);

          const second = yield* Effect.promise(() => fetch(`${stableBaseUrl}/models`));
          expect(second.status).toBe(200);
          expect(yield* Effect.promise(() => second.json())).toEqual({ upstream: "B" });
          expect(upstreamA.requests).toHaveLength(1);
          expect(upstreamB.requests).toHaveLength(1);
        }),
      ),
  );
});
