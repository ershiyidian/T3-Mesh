// @effect-diagnostics nodeBuiltinImport:off globalDate:off globalTimers:off
import * as NodeFs from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeOs from "node:os";
import * as NodePath from "node:path";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { afterEach, describe, expect, it } from "@effect/vitest";
import { EnvironmentId, AuthStandardClientScopes } from "@t3tools/contracts";
import {
  MESH_DELEGATED_ASSERTION_HEADER,
  configureClusterTrustRuntime,
  encodeDelegatedAssertionHeader,
  generateClusterRootCa,
  generateNodeKeyPair,
  issueNodeCertificate,
  signDelegatedPrincipalAssertion,
} from "./ClusterTrust.ts";
import {
  executeHttpOverNatsTunnel,
  openWebSocketOverNatsTunnel,
  startNatsGatewayTunnelResponder,
  type NatsLike,
} from "./MeshNatsGatewayTunnel.ts";

class InMemoryNatsBus implements NatsLike {
  private closed = false;
  private inboxCounter = 0;
  private readonly subs = new Map<
    number,
    {
      readonly subject: string;
      readonly push: (msg: { subject: string; reply?: string; data: Uint8Array }) => void;
      readonly close: () => void;
    }
  >();
  private nextSubId = 1;

  publish(subject: string, payload: Uint8Array = new Uint8Array(), options?: { reply?: string }): void {
    if (this.closed) return;
    for (const sub of this.subs.values()) {
      if (sub.subject === subject) {
        sub.push({
          subject,
          ...(options?.reply ? { reply: options.reply } : {}),
          data: payload,
        });
      }
    }
  }

  subscribe(subject: string) {
    const id = this.nextSubId++;
    const queue: Array<{ subject: string; reply?: string; data: Uint8Array } | null> = [];
    let waiter: (() => void) | null = null;
    const notify = () => {
      if (waiter) {
        const fn = waiter;
        waiter = null;
        fn();
      }
    };
    this.subs.set(id, {
      subject,
      push: (msg) => {
        queue.push(msg);
        notify();
      },
      close: () => {
        queue.push(null);
        notify();
      },
    });
    const unsubscribe = () => {
      const s = this.subs.get(id);
      if (s) {
        this.subs.delete(id);
        s.close();
      }
    };
    return {
      unsubscribe,
      async *[Symbol.asyncIterator]() {
        while (true) {
          if (queue.length === 0) {
            await new Promise<void>((r) => {
              waiter = r;
            });
          }
          const next = queue.shift();
          if (!next) return;
          yield next;
        }
      },
    };
  }

  async request(
    subject: string,
    payload: Uint8Array = new Uint8Array(),
    options?: { timeout?: number },
  ): Promise<{ readonly data: Uint8Array }> {
    const replySubject = `_INBOX.test.${++this.inboxCounter}`;
    const sub = this.subscribe(replySubject);
    const timeoutMs = options?.timeout ?? 5_000;
    try {
      const iter = sub[Symbol.asyncIterator]();
      const promise = iter.next();
      this.publish(subject, payload, { reply: replySubject });
      const result = await Promise.race([
        promise,
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error("NATS request timeout")), timeoutMs),
        ),
      ]);
      if (result.done || !result.value) throw new Error("Subscription closed");
      return { data: result.value.data };
    } finally {
      sub.unsubscribe();
    }
  }

  isClosed(): boolean {
    return this.closed;
  }

  shutdown(): void {
    this.closed = true;
    for (const sub of this.subs.values()) sub.close();
    this.subs.clear();
  }
}

describe("MeshNatsGatewayTunnel", () => {
  const cleanups: Array<() => Promise<void> | void> = [];

  afterEach(async () => {
    while (cleanups.length > 0) {
      const fn = cleanups.pop();
      await fn?.();
    }
  });

  it("streams large HTTP requests/responses and duplex WebSocket frames with credit-window backpressure", async () => {
    const tmpDir = NodeFs.mkdtempSync(NodePath.join(NodeOs.tmpdir(), "t3-nats-tunnel-"));
    cleanups.push(() => NodeFs.rmSync(tmpDir, { recursive: true, force: true }));

    const originId = EnvironmentId.make("env-gateway");
    const targetId = EnvironmentId.make("env-target");
    const ca = generateClusterRootCa("cluster-test");
    const originKeys = generateNodeKeyPair();
    const originCert = issueNodeCertificate({
      ca,
      environmentId: originId,
      nodePublicKeyPem: originKeys.publicKeyPem,
      maxAccess: "full-access",
    });

    // Seed target's cluster-trust.json with CA public key
    NodeFs.writeFileSync(
      NodePath.join(tmpDir, "cluster-trust.json"),
      JSON.stringify({
        clusterId: ca.clusterId,
        selfEnvironmentId: targetId,
        nodeKeyPair: generateNodeKeyPair(),
        caPublicKeyPem: ca.publicKeyPem,
        caPrivateKeyPem: null,
        certificate: null,
        crl: null,
      }),
    );
    configureClusterTrustRuntime(tmpDir, { environmentId: targetId, label: "target" });

    const server = NodeHttp.createServer((req, res) => {
      if (req.url === "/.well-known/t3/environment") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ environmentId: targetId, label: "target" }));
        return;
      }
      if (req.url === "/api/echo-stream" && req.method === "POST") {
        res.writeHead(200, { "content-type": "application/octet-stream" });
        req.pipe(res);
        return;
      }
      res.writeHead(404);
      res.end("not found");
    });
    const wss = new NodeWS.WebSocketServer({ server, path: "/ws" });
    wss.on("connection", (ws: NodeWS.WebSocket, req: NodeHttp.IncomingMessage) => {
      ws.send(
        JSON.stringify({
          event: "connected",
          delegated: Boolean(req.headers[MESH_DELEGATED_ASSERTION_HEADER]),
        }),
      );
      ws.on("message", (data: NodeWS.RawData, isBinary: boolean) => {
        ws.send(data, { binary: isBinary });
      });
    });

    await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
    cleanups.push(
      () =>
        new Promise<void>((r) => {
          for (const client of wss.clients) {
            client.terminate();
          }
          wss.close();
          server.closeAllConnections();
          server.close(() => r());
        }),
    );
    const port = (server.address() as { port: number }).port;

    const bus = new InMemoryNatsBus();
    cleanups.push(() => bus.shutdown());
    const stopResponder = startNatsGatewayTunnelResponder(bus, {
      environmentId: targetId,
      stateDir: tmpDir,
      getLocalOrigin: () => ({ host: "127.0.0.1", port }),
    });
    cleanups.push(stopResponder);

    // 1. Public descriptor works without assertion
    const pubRes = await executeHttpOverNatsTunnel({
      nc: bus,
      targetEnvironmentId: targetId,
      method: "GET",
      pathAndQuery: "/.well-known/t3/environment",
      headers: {},
    });
    expect(pubRes.status).toBe(200);
    const pubChunks: Array<Buffer> = [];
    for await (const c of pubRes.body) pubChunks.push(Buffer.from(c));
    expect(JSON.parse(Buffer.concat(pubChunks).toString("utf8"))).toEqual({
      environmentId: targetId,
      label: "target",
    });

    // 2. Protected route without assertion is rejected with 401
    const unauthRes = await executeHttpOverNatsTunnel({
      nc: bus,
      targetEnvironmentId: targetId,
      method: "POST",
      pathAndQuery: "/api/echo-stream",
      headers: {},
    });
    expect(unauthRes.status).toBe(401);

    // 3. Stream 1.5 MiB body (exceeds 256 KiB chunk and 1 MiB credit window)
    const assertion = encodeDelegatedAssertionHeader(
      signDelegatedPrincipalAssertion({
        originPrivateKeyPem: originKeys.privateKeyPem,
        originCertificate: originCert,
        targetEnvironmentId: targetId,
        principalSessionId: "sess-1",
        principalSubject: "user-1",
        delegatedScopes: AuthStandardClientScopes,
      }),
    );
    const totalBytes = 1536 * 1024;
    const expectedPayload = Buffer.alloc(totalBytes, 0x5a);
    async function* generateChunks() {
      for (let off = 0; off < totalBytes; off += 300 * 1024) {
        yield expectedPayload.subarray(off, Math.min(totalBytes, off + 300 * 1024));
      }
    }
    const echoRes = await executeHttpOverNatsTunnel({
      nc: bus,
      targetEnvironmentId: targetId,
      method: "POST",
      pathAndQuery: "/api/echo-stream",
      headers: { [MESH_DELEGATED_ASSERTION_HEADER]: assertion },
      bodyStream: generateChunks(),
    });
    expect(echoRes.status).toBe(200);
    const received: Array<Buffer> = [];
    for await (const chunk of echoRes.body) {
      received.push(Buffer.from(chunk));
    }
    const fullEcho = Buffer.concat(received);
    expect(fullEcho.byteLength).toBe(totalBytes);
    expect(fullEcho.equals(expectedPayload)).toBe(true);

    // 4. WebSocket duplex over NATS including multi-part >256 KiB binary frame
    const tunneledWs = await openWebSocketOverNatsTunnel({
      nc: bus,
      targetEnvironmentId: targetId,
      pathAndQuery: "/ws?v=2",
      headers: { [MESH_DELEGATED_ASSERTION_HEADER]: assertion },
    });
    const wsMessages: Array<{ data: Buffer; isBinary: boolean }> = [];
    const wsWaiter: { notify: (() => void) | null } = { notify: null };
    tunneledWs.onMessage((data, isBinary) => {
      wsMessages.push({ data, isBinary });
      wsWaiter.notify?.();
    });
    while (wsMessages.length < 1) {
      await new Promise<void>((r) => {
        wsWaiter.notify = r;
      });
    }
    expect(JSON.parse(wsMessages[0]!.data.toString("utf8"))).toEqual({
      event: "connected",
      delegated: true,
    });

    const bigBinary = Buffer.alloc(600 * 1024, 0xa5);
    await tunneledWs.send(bigBinary, true);
    while (wsMessages.length < 2) {
      await new Promise<void>((r) => {
        wsWaiter.notify = r;
      });
    }
    expect(wsMessages[1]!.isBinary).toBe(true);
    expect(wsMessages[1]!.data.equals(bigBinary)).toBe(true);
    tunneledWs.close(1000, "done");
  });
});
