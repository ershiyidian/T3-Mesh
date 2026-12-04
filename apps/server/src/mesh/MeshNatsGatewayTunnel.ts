// @effect-diagnostics nodeBuiltinImport:off globalDate:off globalTimers:off
import * as NodeCrypto from "node:crypto";
import * as NodeEvents from "node:events";
import * as NodeHttp from "node:http";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { StringCodec } from "nats";
import type { EnvironmentId } from "@t3tools/contracts";
import {
  MESH_DELEGATED_ASSERTION_HEADER,
  decodeDelegatedAssertionHeader,
  getClusterTrustState,
  verifyDelegatedPrincipalAssertion,
} from "./ClusterTrust.ts";
import { getActiveNatsRuntime, onNatsMeshReady } from "./NatsMeshPlane.ts";

const sc = StringCodec();
export const TUNNEL_CHUNK_MAX_BYTES = 256 * 1024;
export const TUNNEL_CREDIT_WINDOW_BYTES = 1024 * 1024;

export interface NatsLike {
  publish(subject: string, payload?: Uint8Array, options?: { reply?: string }): void;
  subscribe(subject: string): AsyncIterable<{
    readonly subject: string;
    readonly reply?: string;
    readonly data: Uint8Array;
  }> & { unsubscribe(): void };
  request(
    subject: string,
    payload?: Uint8Array,
    options?: { timeout?: number },
  ): Promise<{ readonly data: Uint8Array }>;
  isClosed(): boolean;
}

function isPublicOrSelfSignedTunnelPath(pathname: string): boolean {
  return (
    pathname === "/.well-known/t3/environment" ||
    pathname.startsWith("/api/assets/") ||
    pathname.startsWith("/api/attachments/upload/") ||
    pathname.startsWith("/api/webhooks/")
  );
}

function sanitizeSubjectSegment(raw: string): string {
  return raw.replace(/[^a-zA-Z0-9._-]/g, "_");
}

function normalizeWebSocketCloseCode(code: number | undefined): number {
  if (typeof code !== "number" || !Number.isInteger(code)) return 1000;
  if (code === 1000 || (code >= 3000 && code <= 4999)) return code;
  if (code >= 1001 && code <= 1014 && code !== 1004 && code !== 1005 && code !== 1006) {
    return code;
  }
  return 1000;
}

export interface TunnelLocalTarget {
  readonly environmentId: EnvironmentId;
  readonly stateDir?: string;
  readonly getLocalOrigin: () => { readonly host: string; readonly port: number } | null;
}

export interface NatsHttpTunnelRequest {
  readonly nc?: NatsLike;
  readonly targetEnvironmentId: EnvironmentId;
  readonly method: string;
  readonly pathAndQuery: string;
  readonly headers: Record<string, string>;
  readonly bodyStream?: AsyncIterable<Uint8Array> | null;
  readonly timeoutMs?: number;
}

export interface NatsHttpTunnelResponse {
  readonly status: number;
  readonly headers: Record<string, string>;
  readonly body: AsyncIterable<Uint8Array>;
  readonly cancel: () => void;
}

export interface NatsTunneledWebSocket {
  readonly send: (data: Uint8Array | string, isBinary: boolean) => Promise<void>;
  readonly close: (code?: number, reason?: string) => void;
  readonly onMessage: (handler: (data: Buffer, isBinary: boolean) => void | Promise<void>) => void;
  readonly onClose: (handler: (code: number, reason: string) => void) => void;
  readonly onError: (handler: (error: Error) => void) => void;
}

export function startNatsGatewayTunnelResponder(
  nc: NatsLike,
  target: TunnelLocalTarget,
): () => void {
  const envSeg = sanitizeSubjectSegment(target.environmentId);
  const httpSub = nc.subscribe(`t3.gateway.http.${envSeg}`);
  const wsSub = nc.subscribe(`t3.gateway.ws.open.${envSeg}`);
  const activeSubs = new Set<{ unsubscribe(): void }>([httpSub, wsSub]);

  const verifyHeadersAllowed = (
    pathname: string,
    headers: Record<string, string>,
  ): { readonly ok: boolean; readonly reason?: string } => {
    if (isPublicOrSelfSignedTunnelPath(pathname)) {
      return { ok: true };
    }
    const rawAssertion = headers[MESH_DELEGATED_ASSERTION_HEADER];
    if (!rawAssertion) {
      return { ok: false, reason: "missing_delegated_assertion" };
    }
    const decoded = decodeDelegatedAssertionHeader(rawAssertion);
    if (!decoded) {
      return { ok: false, reason: "malformed_delegated_assertion" };
    }
    if (decoded.scheme === "ed25519-cert") {
      const trust = getClusterTrustState(target.stateDir);
      const verified = verifyDelegatedPrincipalAssertion({
        assertion: decoded,
        selfEnvironmentId: target.environmentId,
        caPublicKeyPem: trust?.caPublicKeyPem ?? null,
        clusterId: trust?.clusterId ?? null,
        crl: trust?.crl ?? null,
      });
      return verified.ok ? { ok: true } : { ok: false, reason: verified.reason ?? "invalid_cert" };
    }
    // For peer-hmac-sha256, local EnvironmentAuth verifies the accompanying peer-link Bearer session.
    return headers.authorization?.startsWith("Bearer ")
      ? { ok: true }
      : { ok: false, reason: "missing_peer_bearer" };
  };

  // 1. HTTP Responder Loop
  void (async () => {
    try {
      for await (const msg of httpSub) {
        if (nc.isClosed()) break;
        void (async () => {
          let parsed: {
            readonly reqId: string;
            readonly method: string;
            readonly pathAndQuery: string;
            readonly headers: Record<string, string>;
            readonly hasBody: boolean;
            readonly replyOutbox: string;
          };
          try {
            parsed = JSON.parse(sc.decode(msg.data));
          } catch {
            return;
          }
          const outbox = parsed.replyOutbox;
          const local = target.getLocalOrigin();
          if (!local) {
            nc.publish(
              outbox,
              sc.encode(
                JSON.stringify({
                  type: "head",
                  status: 503,
                  headers: { "content-type": "text/plain; charset=utf-8" },
                }),
              ),
            );
            nc.publish(
              outbox,
              sc.encode(
                JSON.stringify({
                  type: "chunk",
                  seq: 1,
                  bytes: 23,
                  data: Buffer.from("Target server starting.").toString("base64"),
                }),
              ),
            );
            nc.publish(outbox, sc.encode(JSON.stringify({ type: "end" })));
            return;
          }
          const pathname = parsed.pathAndQuery.split("?", 1)[0] || "/";
          const authCheck = verifyHeadersAllowed(pathname, parsed.headers);
          if (!authCheck.ok) {
            nc.publish(
              outbox,
              sc.encode(
                JSON.stringify({
                  type: "head",
                  status: 401,
                  headers: { "content-type": "application/json" },
                }),
              ),
            );
            const body = Buffer.from(
              JSON.stringify({ ok: false, error: authCheck.reason ?? "unauthorized" }),
            );
            nc.publish(
              outbox,
              sc.encode(
                JSON.stringify({
                  type: "chunk",
                  seq: 1,
                  bytes: body.byteLength,
                  data: body.toString("base64"),
                }),
              ),
            );
            nc.publish(outbox, sc.encode(JSON.stringify({ type: "end" })));
            return;
          }

          const ctrlInbox = `t3.gateway.http.in.${envSeg}.${sanitizeSubjectSegment(parsed.reqId)}`;
          const inSub = nc.subscribe(ctrlInbox);
          activeSubs.add(inSub);
          let inFlightOutBytes = 0;
          const creditEmitter = new NodeEvents.EventEmitter();

          const forwardHeaders: Record<string, string> = {
            ...parsed.headers,
            host: `${local.host}:${local.port}`,
            "x-forwarded-for": parsed.headers["x-forwarded-for"] ?? "127.0.0.1",
          };
          delete forwardHeaders.connection;
          delete forwardHeaders["transfer-encoding"];

          const upstreamReq = NodeHttp.request(
            {
              hostname: local.host,
              port: local.port,
              method: parsed.method,
              path: parsed.pathAndQuery,
              headers: forwardHeaders,
            },
            (upstreamRes) => {
              const respHeaders: Record<string, string> = {};
              for (const [k, v] of Object.entries(upstreamRes.headers)) {
                if (typeof v === "string") respHeaders[k] = v;
                else if (Array.isArray(v)) respHeaders[k] = v.join(", ");
              }
              nc.publish(
                outbox,
                sc.encode(
                  JSON.stringify({
                    type: "head",
                    status: upstreamRes.statusCode ?? 502,
                    headers: respHeaders,
                  }),
                ),
              );
              let seq = 0;
              void (async () => {
                try {
                  for await (const rawChunk of upstreamRes) {
                    const buf = Buffer.isBuffer(rawChunk) ? rawChunk : Buffer.from(rawChunk);
                    for (let off = 0; off < buf.byteLength; off += TUNNEL_CHUNK_MAX_BYTES) {
                      const slice = buf.subarray(
                        off,
                        Math.min(buf.byteLength, off + TUNNEL_CHUNK_MAX_BYTES),
                      );
                      while (inFlightOutBytes >= TUNNEL_CREDIT_WINDOW_BYTES && !nc.isClosed()) {
                        await new Promise<void>((resolve) => {
                          const onUpdate = () => {
                            creditEmitter.off("credit", onUpdate);
                            resolve();
                          };
                          creditEmitter.on("credit", onUpdate);
                        });
                      }
                      seq += 1;
                      inFlightOutBytes += slice.byteLength;
                      nc.publish(
                        outbox,
                        sc.encode(
                          JSON.stringify({
                            type: "chunk",
                            seq,
                            bytes: slice.byteLength,
                            data: slice.toString("base64"),
                          }),
                        ),
                      );
                    }
                  }
                  nc.publish(outbox, sc.encode(JSON.stringify({ type: "end" })));
                } catch (err) {
                  nc.publish(
                    outbox,
                    sc.encode(
                      JSON.stringify({
                        type: "error",
                        message: err instanceof Error ? err.message : String(err),
                      }),
                    ),
                  );
                } finally {
                  inSub.unsubscribe();
                  activeSubs.delete(inSub);
                }
              })();
            },
          );

          upstreamReq.on("error", (err) => {
            nc.publish(
              outbox,
              sc.encode(
                JSON.stringify({
                  type: "error",
                  message: err.message,
                }),
              ),
            );
            inSub.unsubscribe();
            activeSubs.delete(inSub);
          });

          if (!parsed.hasBody) {
            upstreamReq.end();
          } else {
            nc.publish(outbox, sc.encode(JSON.stringify({ type: "ready" })));
          }

          void (async () => {
            try {
              for await (const inMsg of inSub) {
                const evt = JSON.parse(sc.decode(inMsg.data)) as {
                  readonly type: "body" | "end" | "abort" | "credit";
                  readonly data?: string;
                  readonly bytes?: number;
                };
                if (evt.type === "credit") {
                  inFlightOutBytes = Math.max(0, inFlightOutBytes - (evt.bytes ?? 0));
                  creditEmitter.emit("credit");
                } else if (evt.type === "body" && evt.data) {
                  const decoded = Buffer.from(evt.data, "base64");
                  if (!upstreamReq.write(decoded)) {
                    await new Promise<void>((r) => upstreamReq.once("drain", r));
                  }
                  nc.publish(
                    outbox,
                    sc.encode(JSON.stringify({ type: "req-credit", bytes: decoded.byteLength })),
                  );
                } else if (evt.type === "end") {
                  upstreamReq.end();
                } else if (evt.type === "abort") {
                  upstreamReq.destroy();
                  inFlightOutBytes = 0;
                  creditEmitter.emit("credit");
                  break;
                }
              }
            } catch {}
          })();
        })();
      }
    } catch {}
  })();

  // 2. WebSocket Responder Loop
  void (async () => {
    try {
      for await (const msg of wsSub) {
        if (nc.isClosed() || !msg.reply) break;
        const replyTo = msg.reply;
        void (async () => {
          let parsed: {
            readonly connId: string;
            readonly pathAndQuery: string;
            readonly headers: Record<string, string>;
            readonly clientInbox: string;
          };
          try {
            parsed = JSON.parse(sc.decode(msg.data));
          } catch {
            nc.publish(replyTo, sc.encode(JSON.stringify({ ok: false, error: "invalid_json" })));
            return;
          }
          const local = target.getLocalOrigin();
          if (!local) {
            nc.publish(replyTo, sc.encode(JSON.stringify({ ok: false, error: "target_not_listening" })));
            return;
          }
          const pathname = parsed.pathAndQuery.split("?", 1)[0] || "/ws";
          const authCheck = verifyHeadersAllowed(pathname, parsed.headers);
          if (!authCheck.ok) {
            nc.publish(
              replyTo,
              sc.encode(JSON.stringify({ ok: false, error: authCheck.reason ?? "unauthorized" })),
            );
            return;
          }

          const serverInbox = `t3.gateway.ws.c2s.${envSeg}.${sanitizeSubjectSegment(parsed.connId)}`;
          const c2sSub = nc.subscribe(serverInbox);
          activeSubs.add(c2sSub);

          const wsHeaders: Record<string, string> = {
            ...parsed.headers,
            "x-forwarded-for": parsed.headers["x-forwarded-for"] ?? "127.0.0.1",
          };
          const upstreamWs = new NodeWS.WebSocket(
            `ws://${local.host}:${local.port}${parsed.pathAndQuery}`,
            {
              headers: wsHeaders,
              perMessageDeflate: false,
            },
          );

          let s2cUnacked = 0;
          const s2cCredit = new NodeEvents.EventEmitter();
          const cleanup = () => {
            c2sSub.unsubscribe();
            activeSubs.delete(c2sSub);
            s2cUnacked = 0;
            s2cCredit.emit("credit");
          };

          let replyPublished = false;
          const earlyUpstreamFrames: Array<{ readonly buf: Buffer; readonly isBinary: boolean }> =
            [];
          let s2cForwardChain: Promise<void> = Promise.resolve();
          const forwardUpstreamFrame = (buf: Buffer, isBinary: boolean) => {
            const frameId = NodeCrypto.randomUUID();
            const totalParts = Math.max(1, Math.ceil(buf.byteLength / TUNNEL_CHUNK_MAX_BYTES));
            s2cForwardChain = s2cForwardChain.then(async () => {
              for (let part = 0; part < totalParts; part++) {
                const slice = buf.subarray(
                  part * TUNNEL_CHUNK_MAX_BYTES,
                  Math.min(buf.byteLength, (part + 1) * TUNNEL_CHUNK_MAX_BYTES),
                );
                if (s2cUnacked >= TUNNEL_CREDIT_WINDOW_BYTES && !nc.isClosed()) {
                  upstreamWs.pause();
                  await new Promise<void>((r) => {
                    const onCredit = () => {
                      if (s2cUnacked < TUNNEL_CREDIT_WINDOW_BYTES || nc.isClosed()) {
                        s2cCredit.off("credit", onCredit);
                        r();
                      }
                    };
                    s2cCredit.on("credit", onCredit);
                  });
                  if (upstreamWs.readyState === NodeWS.WebSocket.OPEN) {
                    upstreamWs.resume();
                  }
                }
                s2cUnacked += slice.byteLength;
                nc.publish(
                  parsed.clientInbox,
                  sc.encode(
                    JSON.stringify({
                      type: "frame",
                      frameId,
                      part,
                      totalParts,
                      isBinary,
                      bytes: slice.byteLength,
                      data: slice.toString("base64"),
                    }),
                  ),
                );
              }
            });
          };

          // Register message listener BEFORE open resolves so frames piggybacked on the 101 upgrade packet are never lost.
          upstreamWs.on("message", (raw: NodeWS.RawData, isBinary: boolean) => {
            const buf = Buffer.isBuffer(raw)
              ? Buffer.from(raw)
              : Array.isArray(raw)
                ? Buffer.concat(raw)
                : Buffer.from(raw);
            if (!replyPublished) {
              earlyUpstreamFrames.push({ buf, isBinary });
              return;
            }
            forwardUpstreamFrame(buf, isBinary);
          });

          const opened = await new Promise<{ ok: boolean; error?: string }>((resolve) => {
            const timer = setTimeout(() => {
              resolve({ ok: false, error: "local_ws_connect_timeout" });
            }, 10_000);
            upstreamWs.once("open", () => {
              clearTimeout(timer);
              resolve({ ok: true });
            });
            upstreamWs.once("unexpected-response", (_req: NodeHttp.ClientRequest, res: NodeHttp.IncomingMessage) => {
              clearTimeout(timer);
              resolve({ ok: false, error: `unexpected_status_${res.statusCode ?? 502}` });
            });
            upstreamWs.once("error", (err: Error) => {
              clearTimeout(timer);
              resolve({ ok: false, error: err.message });
            });
          });

          if (!opened.ok) {
            cleanup();
            try {
              upstreamWs.terminate();
            } catch {}
            nc.publish(replyTo, sc.encode(JSON.stringify({ ok: false, error: opened.error })));
            return;
          }

          nc.publish(replyTo, sc.encode(JSON.stringify({ ok: true, serverInbox })));
          replyPublished = true;
          if (earlyUpstreamFrames.length > 0) {
            for (const item of earlyUpstreamFrames.splice(0, earlyUpstreamFrames.length)) {
              forwardUpstreamFrame(item.buf, item.isBinary);
            }
          }

          upstreamWs.on("close", (code: number, reason: Buffer) => {
            nc.publish(
              parsed.clientInbox,
              sc.encode(
                JSON.stringify({
                  type: "close",
                  code: normalizeWebSocketCloseCode(code),
                  reason: reason.toString("utf8"),
                }),
              ),
            );
            cleanup();
          });
          upstreamWs.on("error", () => {
            nc.publish(
              parsed.clientInbox,
              sc.encode(JSON.stringify({ type: "close", code: 1011, reason: "upstream_error" })),
            );
            cleanup();
          });

          // Forward NATS serverInbox -> local WS
          const pendingParts = new Map<string, Array<Buffer>>();
          void (async () => {
            try {
              for await (const inMsg of c2sSub) {
                const evt = JSON.parse(sc.decode(inMsg.data)) as {
                  readonly type: "frame" | "credit" | "close";
                  readonly frameId?: string;
                  readonly part?: number;
                  readonly totalParts?: number;
                  readonly isBinary?: boolean;
                  readonly bytes?: number;
                  readonly data?: string;
                  readonly code?: number;
                  readonly reason?: string;
                };
                if (evt.type === "credit") {
                  s2cUnacked = Math.max(0, s2cUnacked - (evt.bytes ?? 0));
                  s2cCredit.emit("credit");
                } else if (evt.type === "frame" && evt.frameId && evt.data !== undefined) {
                  const chunk = Buffer.from(evt.data, "base64");
                  nc.publish(
                    parsed.clientInbox,
                    sc.encode(JSON.stringify({ type: "credit", bytes: chunk.byteLength })),
                  );
                  const total = evt.totalParts ?? 1;
                  if (total <= 1) {
                    if (upstreamWs.readyState === NodeWS.WebSocket.OPEN) {
                      upstreamWs.send(
                         evt.isBinary ? chunk : chunk.toString("utf8"),
                        { binary: Boolean(evt.isBinary) },
                      );
                    }
                  } else {
                    const arr = pendingParts.get(evt.frameId) ?? [];
                    arr[evt.part ?? 0] = chunk;
                    pendingParts.set(evt.frameId, arr);
                    let complete = arr.length === total;
                    if (complete) {
                      for (let i = 0; i < total; i++) {
                        if (!arr[i]) {
                          complete = false;
                          break;
                        }
                      }
                    }
                    if (complete) {
                      pendingParts.delete(evt.frameId);
                      const full = Buffer.concat(arr);
                      if (upstreamWs.readyState === NodeWS.WebSocket.OPEN) {
                        upstreamWs.send(
                          evt.isBinary ? full : full.toString("utf8"),
                          { binary: Boolean(evt.isBinary) },
                        );
                      }
                    }
                  }
                } else if (evt.type === "close") {
                  if (upstreamWs.readyState === NodeWS.WebSocket.OPEN) {
                    upstreamWs.close(
                      normalizeWebSocketCloseCode(evt.code),
                      evt.reason ?? "",
                    );
                  }
                  break;
                }
              }
            } catch {}
          })();
        })();
      }
    } catch {}
  })();

  return () => {
    for (const sub of activeSubs) {
      try {
        sub.unsubscribe();
      } catch {}
    }
    activeSubs.clear();
  };
}

export async function executeHttpOverNatsTunnel(
  input: NatsHttpTunnelRequest,
): Promise<NatsHttpTunnelResponse> {
  const nc = input.nc ?? (getActiveNatsRuntime()?.nc as unknown as NatsLike | undefined);
  if (!nc || nc.isClosed()) {
    throw new Error("NATS mesh plane is not connected.");
  }
  const envSeg = sanitizeSubjectSegment(input.targetEnvironmentId);
  const reqId = NodeCrypto.randomUUID();
  const replyOutbox = `t3.gateway.http.out.${reqId}`;
  const ctrlInbox = `t3.gateway.http.in.${envSeg}.${reqId}`;
  const outSub = nc.subscribe(replyOutbox);
  const hasBody = Boolean(input.bodyStream);
  const timeoutMs = input.timeoutMs ?? 15_000;

  let headResolve!: (head: { status: number; headers: Record<string, string> }) => void;
  let headReject!: (err: Error) => void;
  const headPromise = new Promise<{ status: number; headers: Record<string, string> }>(
    (resolve, reject) => {
      headResolve = resolve;
      headReject = reject;
    },
  );

  const readyHolder: { resolve: (() => void) | null } = { resolve: null };
  const readyPromise = hasBody
    ? new Promise<void>((r) => {
        readyHolder.resolve = r;
      })
    : Promise.resolve();

  let reqUnackedBytes = 0;
  const reqCredit = new NodeEvents.EventEmitter();
  const chunkQueue: Array<Uint8Array | Error | null> = [];
  const chunkWaiter: { notify: (() => void) | null } = { notify: null };
  let cancelled = false;

  const pushChunk = (item: Uint8Array | Error | null) => {
    chunkQueue.push(item);
    const fn = chunkWaiter.notify;
    if (fn) {
      chunkWaiter.notify = null;
      fn();
    }
  };

  const cancel = () => {
    if (cancelled) return;
    cancelled = true;
    try {
      nc.publish(ctrlInbox, sc.encode(JSON.stringify({ type: "abort" })));
    } catch {}
    outSub.unsubscribe();
    pushChunk(null);
  };

  const headTimer = setTimeout(() => {
    headReject(new Error(`NATS HTTP tunnel timed out waiting for ${input.targetEnvironmentId}`));
    cancel();
  }, timeoutMs);

  void (async () => {
    let headSeen = false;
    try {
      for await (const msg of outSub) {
        const evt = JSON.parse(sc.decode(msg.data)) as {
          readonly type: "ready" | "req-credit" | "head" | "chunk" | "end" | "error";
          readonly status?: number;
          readonly headers?: Record<string, string>;
          readonly bytes?: number;
          readonly data?: string;
          readonly message?: string;
        };
        if (evt.type === "ready") {
          readyHolder.resolve?.();
        } else if (evt.type === "req-credit") {
          reqUnackedBytes = Math.max(0, reqUnackedBytes - (evt.bytes ?? 0));
          reqCredit.emit("credit");
        } else if (evt.type === "head") {
          clearTimeout(headTimer);
          headSeen = true;
          headResolve({ status: evt.status ?? 200, headers: evt.headers ?? {} });
        } else if (evt.type === "chunk" && evt.data) {
          const buf = Buffer.from(evt.data, "base64");
          pushChunk(buf);
        } else if (evt.type === "end") {
          outSub.unsubscribe();
          pushChunk(null);
          break;
        } else if (evt.type === "error") {
          clearTimeout(headTimer);
          const err = new Error(evt.message ?? "NATS tunnel upstream error");
          if (!headSeen) headReject(err);
          else pushChunk(err);
          outSub.unsubscribe();
          break;
        }
      }
    } catch (err) {
      clearTimeout(headTimer);
      const error = err instanceof Error ? err : new Error(String(err));
      if (!headSeen) headReject(error);
      else pushChunk(error);
    }
  })();

  nc.publish(
    `t3.gateway.http.${envSeg}`,
    sc.encode(
      JSON.stringify({
        reqId,
        method: input.method,
        pathAndQuery: input.pathAndQuery,
        headers: input.headers,
        hasBody,
        replyOutbox,
      }),
    ),
  );

  if (input.bodyStream) {
    const stream = input.bodyStream;
    void (async () => {
      try {
        await readyPromise;
        for await (const raw of stream) {
          if (cancelled) break;
          const buf = Buffer.from(raw);
          for (let off = 0; off < buf.byteLength; off += TUNNEL_CHUNK_MAX_BYTES) {
            const slice = buf.subarray(
              off,
              Math.min(buf.byteLength, off + TUNNEL_CHUNK_MAX_BYTES),
            );
            while (reqUnackedBytes >= TUNNEL_CREDIT_WINDOW_BYTES && !cancelled) {
              await new Promise<void>((r) => reqCredit.once("credit", r));
            }
            reqUnackedBytes += slice.byteLength;
            nc.publish(
              ctrlInbox,
              sc.encode(JSON.stringify({ type: "body", data: slice.toString("base64") })),
            );
          }
        }
        if (!cancelled) {
          nc.publish(ctrlInbox, sc.encode(JSON.stringify({ type: "end" })));
        }
      } catch {
        cancel();
      }
    })();
  }

  const head = await headPromise;
  const bodyIterable: AsyncIterable<Uint8Array> = {
    async *[Symbol.asyncIterator]() {
      while (true) {
        if (chunkQueue.length === 0) {
          await new Promise<void>((r) => {
            chunkWaiter.notify = r;
          });
        }
        const item = chunkQueue.shift();
        if (item === null || item === undefined) return;
        if (item instanceof Error) throw item;
        nc.publish(
          ctrlInbox,
          sc.encode(JSON.stringify({ type: "credit", bytes: item.byteLength })),
        );
        yield item;
      }
    },
  };

  return {
    status: head.status,
    headers: head.headers,
    body: bodyIterable,
    cancel,
  };
}

export async function openWebSocketOverNatsTunnel(input: {
  readonly nc?: NatsLike;
  readonly targetEnvironmentId: EnvironmentId;
  readonly pathAndQuery: string;
  readonly headers: Record<string, string>;
  readonly timeoutMs?: number;
}): Promise<NatsTunneledWebSocket> {
  const nc = input.nc ?? (getActiveNatsRuntime()?.nc as unknown as NatsLike | undefined);
  if (!nc || nc.isClosed()) {
    throw new Error("NATS mesh plane is not connected.");
  }
  const envSeg = sanitizeSubjectSegment(input.targetEnvironmentId);
  const connId = NodeCrypto.randomUUID();
  const clientInbox = `t3.gateway.ws.s2c.${connId}`;
  const s2cSub = nc.subscribe(clientInbox);

  let openAck: { readonly ok: boolean; readonly serverInbox?: string; readonly error?: string };
  try {
    const reply = await nc.request(
      `t3.gateway.ws.open.${envSeg}`,
      sc.encode(
        JSON.stringify({
          connId,
          pathAndQuery: input.pathAndQuery,
          headers: input.headers,
          clientInbox,
        }),
      ),
      { timeout: input.timeoutMs ?? 10_000 },
    );
    openAck = JSON.parse(sc.decode(reply.data));
  } catch (err) {
    s2cSub.unsubscribe();
    throw err instanceof Error ? err : new Error(String(err));
  }

  if (!openAck.ok || !openAck.serverInbox) {
    s2cSub.unsubscribe();
    throw new Error(`NATS WebSocket tunnel rejected: ${openAck.error ?? "unknown"}`);
  }

  const serverInbox = openAck.serverInbox;
  let c2sUnacked = 0;
  const c2sCredit = new NodeEvents.EventEmitter();
  let closed = false;
  const handlers: {
    onMessage: ((data: Buffer, isBinary: boolean) => void | Promise<void>) | null;
    onClose: ((code: number, reason: string) => void) | null;
    onError: ((error: Error) => void) | null;
  } = { onMessage: null, onClose: null, onError: null };
  const earlyFrames: Array<{ readonly data: Buffer; readonly isBinary: boolean }> = [];
  const pendingParts = new Map<string, Array<Buffer>>();

  void (async () => {
    try {
      for await (const msg of s2cSub) {
        const evt = JSON.parse(sc.decode(msg.data)) as {
          readonly type: "frame" | "credit" | "close";
          readonly frameId?: string;
          readonly part?: number;
          readonly totalParts?: number;
          readonly isBinary?: boolean;
          readonly bytes?: number;
          readonly data?: string;
          readonly code?: number;
          readonly reason?: string;
        };
        if (evt.type === "credit") {
          c2sUnacked = Math.max(0, c2sUnacked - (evt.bytes ?? 0));
          c2sCredit.emit("credit");
        } else if (evt.type === "frame" && evt.frameId && evt.data !== undefined) {
          const chunk = Buffer.from(evt.data, "base64");
          const total = evt.totalParts ?? 1;
          let fullFrame: Buffer | null = null;
          if (total <= 1) {
            fullFrame = chunk;
          } else {
            const arr = pendingParts.get(evt.frameId) ?? [];
            arr[evt.part ?? 0] = chunk;
            pendingParts.set(evt.frameId, arr);
            let complete = arr.length === total;
            if (complete) {
              for (let i = 0; i < total; i++) {
                if (!arr[i]) {
                  complete = false;
                  break;
                }
              }
            }
            if (complete) {
              pendingParts.delete(evt.frameId);
              fullFrame = Buffer.concat(arr);
            }
          }
          if (fullFrame) {
            const isBin = Boolean(evt.isBinary);
            if (handlers.onMessage) {
              await handlers.onMessage(fullFrame, isBin);
            } else {
              earlyFrames.push({ data: fullFrame, isBinary: isBin });
            }
          }
          nc.publish(
            serverInbox,
            sc.encode(JSON.stringify({ type: "credit", bytes: chunk.byteLength })),
          );
        } else if (evt.type === "close") {
          closed = true;
          s2cSub.unsubscribe();
          handlers.onClose?.(normalizeWebSocketCloseCode(evt.code), evt.reason ?? "");
          break;
        }
      }
    } catch (err) {
      if (!closed) {
        handlers.onError?.(err instanceof Error ? err : new Error(String(err)));
      }
    }
  })();

  return {
    send: async (data, isBinary) => {
      if (closed) return;
      const buf = typeof data === "string" ? Buffer.from(data, "utf8") : Buffer.from(data);
      const frameId = NodeCrypto.randomUUID();
      const totalParts = Math.max(1, Math.ceil(buf.byteLength / TUNNEL_CHUNK_MAX_BYTES));
      for (let part = 0; part < totalParts; part++) {
        const slice = buf.subarray(
          part * TUNNEL_CHUNK_MAX_BYTES,
          Math.min(buf.byteLength, (part + 1) * TUNNEL_CHUNK_MAX_BYTES),
        );
        while (c2sUnacked >= TUNNEL_CREDIT_WINDOW_BYTES && !closed) {
          await new Promise<void>((r) => c2sCredit.once("credit", r));
        }
        if (closed) return;
        c2sUnacked += slice.byteLength;
        nc.publish(
          serverInbox,
          sc.encode(
            JSON.stringify({
              type: "frame",
              frameId,
              part,
              totalParts,
              isBinary,
              bytes: slice.byteLength,
              data: slice.toString("base64"),
            }),
          ),
        );
      }
    },
    close: (code = 1000, reason = "") => {
      if (closed) return;
      closed = true;
      try {
        nc.publish(
          serverInbox,
          sc.encode(
            JSON.stringify({
              type: "close",
              code: normalizeWebSocketCloseCode(code),
              reason,
            }),
          ),
        );
      } catch {}
      s2cSub.unsubscribe();
    },
    onMessage: (handler) => {
      handlers.onMessage = handler;
      if (earlyFrames.length > 0) {
        const queued = earlyFrames.splice(0, earlyFrames.length);
        void (async () => {
          for (const frame of queued) {
            await handler(frame.data, frame.isBinary);
          }
        })();
      }
    },
    onClose: (handler) => {
      handlers.onClose = handler;
    },
    onError: (handler) => {
      handlers.onError = handler;
    },
  };
}

const responderHolder: { dispose: (() => void) | null } = { dispose: null };

export function attachGlobalNatsGatewayResponder(target: TunnelLocalTarget): () => void {
  responderHolder.dispose?.();
  let activeResponderDispose: (() => void) | null = null;
  const offReady = onNatsMeshReady(({ nc }) => {
    activeResponderDispose?.();
    activeResponderDispose = startNatsGatewayTunnelResponder(nc as unknown as NatsLike, target);
  });
  const dispose = () => {
    offReady();
    activeResponderDispose?.();
    activeResponderDispose = null;
  };
  responderHolder.dispose = dispose;
  return dispose;
}
