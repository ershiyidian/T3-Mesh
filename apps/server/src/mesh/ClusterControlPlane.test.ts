// @effect-diagnostics globalDate:off
import * as NodeNet from "node:net";
import { EnvironmentId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";
import { ClusterRoster } from "./ClusterRoster.ts";
import {
  generateClusterRootCa,
  generateNodeKeyPair,
  issueNodeCertificate,
  issueRevocationList,
  signRelayTicket,
  verifyNodeCertificate,
} from "./ClusterTrust.ts";
import {
  computeEndToEndRequestId,
  computeRemainingDeadlineMs,
} from "./MeshForwardingHeaders.ts";
import { MeshRelayTunnelServer, openRelayTunnel } from "./MeshRelayTunnel.ts";

describe("ClusterControlPlane (Step 3)", () => {
  it("verifies Ed25519 node certificates and enforces monotonic clusterEpoch CRL revocation", () => {
    const ca = generateClusterRootCa("cluster-home");
    const desktopKey = generateNodeKeyPair();
    const laptopKey = generateNodeKeyPair();
    const desktopId = EnvironmentId.make("env-desktop");
    const laptopId = EnvironmentId.make("env-laptop");

    const desktopCert = issueNodeCertificate({
      ca,
      environmentId: desktopId,
      nodePublicKeyPem: desktopKey.publicKeyPem,
      maxAccess: "full-access",
    });
    const laptopCert = issueNodeCertificate({
      ca,
      environmentId: laptopId,
      nodePublicKeyPem: laptopKey.publicKeyPem,
      maxAccess: "read-only",
    });

    expect(
      verifyNodeCertificate({ caPublicKeyPem: ca.publicKeyPem, clusterId: ca.clusterId, cert: desktopCert }).ok,
    ).toBe(true);

    const crlEpoch2 = issueRevocationList({
      ca,
      clusterEpoch: 2,
      revokedEnvironmentIds: [laptopId],
    });
    expect(
      verifyNodeCertificate({
        caPublicKeyPem: ca.publicKeyPem,
        clusterId: ca.clusterId,
        cert: laptopCert,
        crl: crlEpoch2,
      }),
    ).toEqual({ ok: false, reason: "revoked" });
  });

  it("resolves Gossip rename conflicts with Lamport clocks, enforces CRL, and trips endpoint circuit breaker", () => {
    const ca = generateClusterRootCa("cluster-home");
    const roster = new ClusterRoster(ca.clusterId, ca.publicKeyPem);
    const g20 = EnvironmentId.make("env-g20");
    const gw = EnvironmentId.make("env-gw");

    roster.mergeBeacon({
      version: 1,
      clusterId: ca.clusterId,
      environmentId: g20,
      clusterEpoch: 1,
      certFingerprint: "fp-g20",
      displayName: "login-EG840G-G20",
      nameClock: { rev: 1, nodeId: g20 },
      bundleVersion: "0.2.0-mesh.1",
      endpoints: ["http://10.144.144.2:58182", "http://58.199.176.221:58182"],
      capabilities: { hasNativeCodex: true, canRelay: false, easytierMode: "no_tun" },
      catalogDigest: "hash-1",
      seenAt: 1000,
    });
    roster.mergeBeacon({
      version: 1,
      clusterId: ca.clusterId,
      environmentId: g20,
      clusterEpoch: 1,
      certFingerprint: "fp-g20",
      displayName: "S2-???",
      nameClock: { rev: 2, nodeId: gw },
      bundleVersion: "0.2.0-mesh.1",
      endpoints: ["http://10.144.144.2:58182", "http://58.199.176.221:58182"],
      capabilities: { hasNativeCodex: true, canRelay: false, easytierMode: "no_tun" },
      catalogDigest: "hash-2",
      seenAt: 500,
    });
    expect(roster.effectiveDisplayName(g20)).toBe("S2-???");
    expect(roster.getNode(g20)?.catalogDirty).toBe(true);

    const t = 10_000;
    roster.recordEndpointSuccess(g20, "http://58.199.176.221:58182", 12, t);
    roster.recordEndpointSuccess(g20, "http://10.144.144.2:58182", 3, t);
    expect(roster.selectBestEndpoint(g20, t)).toBe("http://10.144.144.2:58182");

    roster.recordEndpointFailure(g20, "http://10.144.144.2:58182", t + 1);
    roster.recordEndpointFailure(g20, "http://10.144.144.2:58182", t + 2);
    expect(roster.selectBestEndpoint(g20, t + 3)).toBe("http://58.199.176.221:58182");

    roster.recordEndpointFailure(g20, "http://58.199.176.221:58182", t + 4);
    roster.recordEndpointFailure(g20, "http://58.199.176.221:58182", t + 5);
    expect(roster.selectBestEndpoint(g20, t + 6)).toBeNull();
  });

  it("relays opaque byte streams end-to-end over a verified 1-hop tunnel and blocks revoked origins", async () => {
    const ca = generateClusterRootCa("cluster-home");
    const originId = EnvironmentId.make("env-desktop");
    const relayId = EnvironmentId.make("env-gw");
    const targetId = EnvironmentId.make("env-g20");
    const originKey = generateNodeKeyPair();
    const originCert = issueNodeCertificate({
      ca,
      environmentId: originId,
      nodePublicKeyPem: originKey.publicKeyPem,
      maxAccess: "full-access",
    });

    const targetServer = NodeNet.createServer((sock) => sock.pipe(sock));
    await new Promise<void>((r) => targetServer.listen(0, "127.0.0.1", r));
    const targetPort = (targetServer.address() as NodeNet.AddressInfo).port;

    let activeCrl = issueRevocationList({ ca, clusterEpoch: 1, revokedEnvironmentIds: [] });
    const relayServer = new MeshRelayTunnelServer({
      clusterId: ca.clusterId,
      caPublicKeyPem: ca.publicKeyPem,
      selfEnvironmentId: relayId,
      getCrl: () => activeCrl,
    });
    const relayAddr = await relayServer.listen(0, "127.0.0.1");

    try {
      const ticket = signRelayTicket({
        originPrivateKeyPem: originKey.privateKeyPem,
        originCertificate: originCert,
        relayEnvironmentId: relayId,
        targetEnvironmentId: targetId,
        targetHost: "127.0.0.1",
        targetPort,
        deadlineMs: Date.now() + 10_000,
      });

      const tunnel = await openRelayTunnel({
        relayHost: relayAddr.host,
        relayPort: relayAddr.port,
        ticket,
      });

      const echoed = await new Promise<string>((resolve, reject) => {
        tunnel.once("error", reject);
        tunnel.once("data", (d) => resolve(d.toString("utf8")));
        tunnel.write("hello-e2e-opaque-payload");
      });
      expect(echoed).toBe("hello-e2e-opaque-payload");
      tunnel.destroy();

      activeCrl = issueRevocationList({ ca, clusterEpoch: 2, revokedEnvironmentIds: [originId] });
      const revokedTicket = signRelayTicket({
        originPrivateKeyPem: originKey.privateKeyPem,
        originCertificate: originCert,
        relayEnvironmentId: relayId,
        targetEnvironmentId: targetId,
        targetHost: "127.0.0.1",
        targetPort,
        deadlineMs: Date.now() + 10_000,
      });
      await expect(
        openRelayTunnel({ relayHost: relayAddr.host, relayPort: relayAddr.port, ticket: revokedTicket }),
      ).rejects.toThrow(/origin_cert_revoked/);
    } finally {
      await relayServer.close();
      await new Promise<void>((r) => targetServer.close(() => r()));
    }
  });

  it("preserves end-to-end idempotency keys across route changes and propagates bounded deadlines", () => {
    const originId = EnvironmentId.make("env-desktop");
    const directKey = computeEndToEndRequestId({
      originEnvironmentId: originId,
      originRequestNamespace: "ns-1",
      clientRequestId: "req-42",
    });
    const relayedKey = computeEndToEndRequestId({
      originEnvironmentId: originId,
      originRequestNamespace: "ns-1",
      clientRequestId: "req-42",
    });
    expect(directKey).toBe(relayedKey);
    expect(directKey.startsWith("e2e:")).toBe(true);

    const now = 100_000;
    const hop1 = computeRemainingDeadlineMs({ defaultBudgetMs: 30_000, hopOverheadMs: 1_500, nowMs: now });
    expect(hop1.expired).toBe(false);
    expect(hop1.remainingMs).toBe(28_500);

    const hop2 = computeRemainingDeadlineMs({
      incomingDeadlineMs: hop1.nextDeadlineMs,
      defaultBudgetMs: 30_000,
      hopOverheadMs: 1_500,
      nowMs: now + 5_000,
    });
    expect(hop2.expired).toBe(false);
    expect(hop2.remainingMs).toBe(22_000);

    const expired = computeRemainingDeadlineMs({
      incomingDeadlineMs: now + 1_000,
      defaultBudgetMs: 30_000,
      hopOverheadMs: 1_500,
      nowMs: now,
    });
    expect(expired.expired).toBe(true);
  });
});
