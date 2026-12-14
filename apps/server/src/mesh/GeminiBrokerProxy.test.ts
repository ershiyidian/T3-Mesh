// @effect-diagnostics nodeBuiltinImport:off globalFetchInEffect:off globalErrorInEffectFailure:off globalTimers:off
import * as NodeHttp from "node:http";
import { describe, expect, it } from "@effect/vitest";
import * as NodeWS from "@effect/platform-node/NodeWS";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import { HttpRouter, HttpServer } from "effect/http";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as Layer from "effect/Layer";

import {
  handleRequest,
  resolveGeminiBrokerUpstreamUrl,
} from "./GeminiBrokerProxy.ts";

describe("GeminiBrokerProxy", () => {
  it("resolves default and overridden upstream URLs", () => {
    expect(resolveGeminiBrokerUpstreamUrl({})).toBe("ws://127.0.0.1:46723");
    expect(resolveGeminiBrokerUpstreamUrl({ T3_GEMINI_BROKER_PORT: "47000" })).toBe(
      "ws://127.0.0.1:47000",
    );
    expect(
      resolveGeminiBrokerUpstreamUrl({
        T3_GEMINI_BROKER_LOCAL_URL: "ws://127.0.0.1:49999/custom",
      }),
    ).toBe("ws://127.0.0.1:49999/custom");
  });

  it.live("rejects non-WebSocket HTTP requests with 426 and proxies WebSocket frames bidirectionally", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const upstreamWss = yield* Effect.acquireRelease(
          Effect.promise(async () => {
            const wss = new NodeWS.WebSocketServer({ host: "127.0.0.1", port: 0 });
            await new Promise<void>((resolve) => wss.once("listening", () => resolve()));
            wss.on("connection", (ws) => {
              ws.on("message", (data) => {
                ws.send(`echo:${String(data)}`);
              });
            });
            return wss;
          }),
          (wss) => Effect.promise(() => new Promise<void>((resolve) => wss.close(() => resolve()))),
        );
        const upstreamAddr = upstreamWss.address();
        if (!upstreamAddr || typeof upstreamAddr === "string") {
          throw new Error("Expected numeric upstream port");
        }
        const upstreamUrl = `ws://127.0.0.1:${upstreamAddr.port}`;
        const routeLayer = HttpRouter.add("GET", "/api/mesh/gemini-broker", handleRequest(upstreamUrl));
        const serverLayer = HttpRouter.serve(routeLayer).pipe(
          Layer.provideMerge(
            NodeHttpServer.layer(NodeHttp.createServer, { host: "127.0.0.1", port: 0 }),
          ),
        );

        yield* Effect.gen(function* () {
          const server = yield* HttpServer.HttpServer;
          const addr = server.address;
          if (!("port" in addr)) {
            throw new Error("Expected TCP address");
          }
          const baseHttp = `http://127.0.0.1:${addr.port}/api/mesh/gemini-broker`;
          const httpRes = yield* Effect.promise(() => fetch(baseHttp));
          expect(httpRes.status).toBe(426);

          const reply = yield* Effect.promise(
            () =>
              new Promise<string>((resolve, reject) => {
                const client = new WebSocket(`ws://127.0.0.1:${addr.port}/api/mesh/gemini-broker`);
                client.addEventListener("open", () => client.send("hello-broker"));
                client.addEventListener("message", (ev) => {
                  client.close();
                  resolve(String(ev.data));
                });
                client.addEventListener("error", () => {
                  client.close();
                  reject(new Error("WebSocket client error"));
                });
              }),
          ).pipe(Effect.timeout(Duration.seconds(5)));
          expect(reply).toBe("echo:hello-broker");
        }).pipe(Effect.provide(serverLayer));
      }),
    ),
  );
});
