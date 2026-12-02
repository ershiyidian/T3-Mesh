// @effect-diagnostics globalDate:off
// @effect-diagnostics nodeBuiltinImport:off -- Opaque authenticated byte-stream relay tunnel (maxRelayHops = 1).
import * as NodeNet from "node:net";
import type { ClusterRevocationList, EnvironmentId, RelayTicket } from "@t3tools/contracts";
import { verifyRelayTicket } from "./ClusterTrust.ts";

export interface RelayTunnelServerOptions {
  readonly clusterId: string;
  readonly caPublicKeyPem: string;
  readonly selfEnvironmentId: EnvironmentId;
  readonly getCrl: () => ClusterRevocationList | null;
  readonly isTargetAllowed?: (targetEnvironmentId: EnvironmentId, host: string, port: number) => boolean;
}

export class MeshRelayTunnelServer {
  private readonly server: NodeNet.Server;
  private readonly usedNonces = new Set<string>();
  private readonly options: RelayTunnelServerOptions;

  constructor(options: RelayTunnelServerOptions) {
    this.options = options;
    this.server = NodeNet.createServer((clientSocket) => this.handleConnection(clientSocket));
  }

  listen(port = 0, host = "127.0.0.1"): Promise<{ readonly host: string; readonly port: number }> {
    return new Promise((resolve, reject) => {
      this.server.once("error", reject);
      this.server.listen(port, host, () => {
        const addr = this.server.address();
        if (!addr || typeof addr === "string") {
          reject(new Error("Relay server did not bind to a TCP port."));
          return;
        }
        resolve({ host: addr.address, port: addr.port });
      });
    });
  }

  close(): Promise<void> {
    return new Promise((resolve) => this.server.close(() => resolve()));
  }

  private handleConnection(client: NodeNet.Socket): void {
    let headerBuf = "";
    const onData = (chunk: Buffer) => {
      headerBuf += chunk.toString("utf8");
      const nl = headerBuf.indexOf("\n");
      if (nl === -1) {
        if (headerBuf.length > 32_768) {
          client.end(JSON.stringify({ ok: false, reason: "header_too_large" }) + "\n");
        }
        return;
      }
      client.off("data", onData);
      const line = headerBuf.slice(0, nl);
      const remainder = Buffer.from(headerBuf.slice(nl + 1), "utf8");

      let ticket: RelayTicket;
      try {
        ticket = JSON.parse(line) as RelayTicket;
      } catch {
        client.end(JSON.stringify({ ok: false, reason: "invalid_json" }) + "\n");
        return;
      }

      if (this.usedNonces.has(ticket.payload?.nonce)) {
        client.end(JSON.stringify({ ok: false, reason: "replayed_nonce" }) + "\n");
        return;
      }

      const check = verifyRelayTicket({
        caPublicKeyPem: this.options.caPublicKeyPem,
        clusterId: this.options.clusterId,
        selfRelayEnvironmentId: this.options.selfEnvironmentId,
        ticket,
        crl: this.options.getCrl(),
      });
      if (!check.ok) {
        client.end(JSON.stringify({ ok: false, reason: check.reason }) + "\n");
        return;
      }

      if (
        this.options.isTargetAllowed &&
        !this.options.isTargetAllowed(
          ticket.payload.targetEnvironmentId,
          ticket.payload.targetHost,
          ticket.payload.targetPort,
        )
      ) {
        client.end(JSON.stringify({ ok: false, reason: "target_not_allowed" }) + "\n");
        return;
      }

      this.usedNonces.add(ticket.payload.nonce);
      const remainingMs = Math.max(500, ticket.payload.deadlineMs - Date.now());
      const upstream = NodeNet.createConnection({
        host: ticket.payload.targetHost,
        port: ticket.payload.targetPort,
      });
      upstream.setTimeout(remainingMs, () => upstream.destroy(new Error("relay_deadline_exceeded")));

      upstream.once("connect", () => {
        client.write(JSON.stringify({ ok: true }) + "\n");
        if (remainder.length > 0) upstream.write(remainder);
        client.pipe(upstream);
        upstream.pipe(client);
      });
      upstream.once("error", () => {
        if (!client.destroyed) {
          client.end(JSON.stringify({ ok: false, reason: "upstream_connect_failed" }) + "\n");
        }
      });
      client.once("error", () => upstream.destroy());
      client.once("close", () => upstream.destroy());
      upstream.once("close", () => client.destroy());
    };
    client.on("data", onData);
  }
}

export function openRelayTunnel(input: {
  readonly relayHost: string;
  readonly relayPort: number;
  readonly ticket: RelayTicket;
}): Promise<NodeNet.Socket> {
  return new Promise((resolve, reject) => {
    const socket = NodeNet.createConnection({ host: input.relayHost, port: input.relayPort });
    let respBuf = "";
    const onError = (err: Error) => reject(err);
    socket.once("error", onError);
    socket.once("connect", () => {
      socket.write(JSON.stringify(input.ticket) + "\n");
    });
    const onData = (chunk: Buffer) => {
      respBuf += chunk.toString("utf8");
      const nl = respBuf.indexOf("\n");
      if (nl === -1) return;
      socket.off("data", onData);
      socket.off("error", onError);
      try {
        const ack = JSON.parse(respBuf.slice(0, nl)) as { ok: boolean; reason?: string };
        if (!ack.ok) {
          socket.destroy();
          reject(new Error(`Relay rejected tunnel: ${ack.reason ?? "unknown"}`));
          return;
        }
        const trailing = Buffer.from(respBuf.slice(nl + 1), "utf8");
        if (trailing.length > 0) socket.unshift(trailing);
        resolve(socket);
      } catch (err) {
        socket.destroy();
        reject(err);
      }
    };
    socket.on("data", onData);
  });
}
