// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { ClusterRoster } from "./ClusterRoster.ts";
import {
  generateClusterRootCa,
  generateNodeKeyPair,
  issueNodeCertificate,
  issueRevocationList,
  type PersistedClusterTrustState,
} from "./ClusterTrust.ts";
import {
  isKnownNodeRevoked,
  loadPersistedKnownNodes,
  markPersistedKnownNodeEndpointResult,
  normalizeDirectKnownEndpoint,
  resolveTrustedDirectEndpoints,
  syncPersistedKnownNodes,
  upsertPersistedKnownNode,
} from "./MeshKnownNodeStore.ts";

function withTempDir(fn: (dir: string) => void): void {
  const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-known-nodes-"));
  try {
    fn(dir);
  } finally {
    NodeFS.rmSync(dir, { recursive: true, force: true });
  }
}

function writeTrustFile(stateDir: string, state: PersistedClusterTrustState): void {
  NodeFS.writeFileSync(
    NodePath.join(stateDir, "cluster-trust.json"),
    JSON.stringify(state, null, 2),
    "utf8",
  );
}

describe("MeshKnownNodeStore", () => {
  it("normalizes direct endpoints and strips query strings while rejecting credentials and nats-proxy URLs", () => {
    expect(normalizeDirectKnownEndpoint("http://10.144.144.2:3773/")).toBe(
      "http://10.144.144.2:3773",
    );
    expect(normalizeDirectKnownEndpoint("https://s1.example.ts.net/base/?token=secret#frag")).toBe(
      "https://s1.example.ts.net/base",
    );
    expect(normalizeDirectKnownEndpoint("https://user:pass@s1.example.ts.net")).toBeNull();
    expect(
      normalizeDirectKnownEndpoint("http://127.0.0.1:3773/api/mesh/nats-proxy/env-b/"),
    ).toBeNull();
    expect(normalizeDirectKnownEndpoint("http://127.0.0.1:1")).toBeNull();
    expect(normalizeDirectKnownEndpoint("ws://10.144.144.2:3773")).toBeNull();
  });

  it("persists trusted known node addresses without secrets and excludes self", () => {
    withTempDir((stateDir) => {
      const ca = generateClusterRootCa("cluster-a2");
      const selfId = EnvironmentId.make("env-laptop");
      const peerS1 = EnvironmentId.make("env-s1");
      const peerS2 = EnvironmentId.make("env-s2");
      const keyPair = generateNodeKeyPair();
      writeTrustFile(stateDir, {
        clusterId: ca.clusterId,
        selfEnvironmentId: selfId,
        nodeKeyPair: keyPair,
        caPublicKeyPem: ca.publicKeyPem,
        caPrivateKeyPem: null,
        certificate: issueNodeCertificate({
          ca,
          environmentId: selfId,
          nodePublicKeyPem: keyPair.publicKeyPem,
          maxAccess: "full-access",
          nowMs: 1_000,
        }),
        crl: null,
      });

      const roster = new ClusterRoster(ca.clusterId, ca.publicKeyPem);
      roster.mergeBeacon({
        version: 1,
        clusterId: ca.clusterId,
        clusterEpoch: 1,
        environmentId: peerS2,
        certFingerprint: "fp-s2",
        bundleVersion: "1",
        displayName: "s2",
        nameClock: { rev: 1, nodeId: peerS2 },
        endpoints: ["http://10.144.144.12:3773", "http://192.168.1.22:3773"],
        catalogDigest: "digest-s2",
        capabilities: { hasNativeCodex: true, canRelay: false, easytierMode: "external" },
        seenAt: 2_000,
      });

      const synced = syncPersistedKnownNodes(stateDir, {
        announcements: [
          {
            environmentId: selfId,
            label: "laptop",
            endpoints: ["http://10.144.144.1:3773"],
            updatedAt: 2_000,
          },
          {
            environmentId: peerS1,
            label: "s1",
            endpoints: [
              "http://10.144.144.11:3773/?secret=do-not-save",
              "https://user:pw@bad.example:3773",
              "http://127.0.0.1:3773/api/mesh/nats-proxy/env-s1",
            ],
            updatedAt: 2_000,
          },
        ],
        peers: [
          {
            environmentId: peerS1,
            label: "s1",
            urls: ["http://192.168.1.21:3773/"],
            access: "full-access",
            linkedAt: DateTime.makeUnsafe(1_000),
            expiresAt: DateTime.makeUnsafe(9_000),
            lastReachedAt: DateTime.makeUnsafe(2_000),
            lastError: null,
            status: "reachable",
          },
        ],
        roster,
        nowMs: 2_500,
      });

      expect(synced.map((node) => node.environmentId)).toEqual([peerS1, peerS2]);
      const rawOnDisk = NodeFS.readFileSync(
        NodePath.join(stateDir, "mesh-known-nodes.json"),
        "utf8",
      );
      expect(rawOnDisk).not.toContain("do-not-save");
      expect(rawOnDisk).not.toContain("user:pw");
      expect(rawOnDisk).not.toContain("nats-proxy");
      expect(rawOnDisk).not.toContain("privateKey");
      expect(rawOnDisk).not.toContain(selfId);

      const reloaded = loadPersistedKnownNodes(stateDir);
      expect(reloaded.find((node) => node.environmentId === peerS1)?.endpoints).toEqual([
        "http://192.168.1.21:3773",
        "http://10.144.144.11:3773",
      ]);
      expect(reloaded.find((node) => node.environmentId === peerS2)?.endpoints).toEqual([
        "http://10.144.144.12:3773",
        "http://192.168.1.22:3773",
      ]);
    });
  });

  it("enforces verified CRL revocations, prunes revoked entries from disk, and refuses to restore them", () => {
    withTempDir((stateDir) => {
      const ca = generateClusterRootCa("cluster-crl");
      const otherCa = generateClusterRootCa("cluster-crl");
      const selfId = EnvironmentId.make("env-laptop");
      const revokedPeer = EnvironmentId.make("env-revoked");
      const activePeer = EnvironmentId.make("env-active");
      const keyPair = generateNodeKeyPair();
      const baseTrust: PersistedClusterTrustState = {
        clusterId: ca.clusterId,
        selfEnvironmentId: selfId,
        nodeKeyPair: keyPair,
        caPublicKeyPem: ca.publicKeyPem,
        caPrivateKeyPem: null,
        certificate: issueNodeCertificate({
          ca,
          environmentId: selfId,
          nodePublicKeyPem: keyPair.publicKeyPem,
          maxAccess: "full-access",
          nowMs: 1_000,
        }),
        crl: null,
      };
      writeTrustFile(stateDir, baseTrust);

      upsertPersistedKnownNode(stateDir, {
        environmentId: revokedPeer,
        label: "revoked-peer",
        endpoints: ["http://10.144.144.99:3773"],
        source: "cluster-announcement",
        updatedAt: 2_000,
      });
      upsertPersistedKnownNode(stateDir, {
        environmentId: activePeer,
        label: "active-peer",
        endpoints: ["http://10.144.144.10:3773"],
        source: "cluster-announcement",
        updatedAt: 2_000,
      });

      const forgedCrl = issueRevocationList({
        ca: otherCa,
        clusterEpoch: 2,
        revokedEnvironmentIds: [activePeer],
        nowMs: 3_000,
      });
      expect(isKnownNodeRevoked(stateDir, activePeer, forgedCrl)).toBe(false);

      const validCrl = issueRevocationList({
        ca,
        clusterEpoch: 2,
        revokedEnvironmentIds: [revokedPeer],
        nowMs: 3_000,
      });
      writeTrustFile(stateDir, { ...baseTrust, crl: validCrl });

      expect(isKnownNodeRevoked(stateDir, revokedPeer)).toBe(true);
      expect(loadPersistedKnownNodes(stateDir).map((node) => node.environmentId)).toEqual([
        activePeer,
      ]);
      expect(
        NodeFS.readFileSync(NodePath.join(stateDir, "mesh-known-nodes.json"), "utf8"),
      ).not.toContain(revokedPeer);
      expect(
        upsertPersistedKnownNode(stateDir, {
          environmentId: revokedPeer,
          label: "revoked-peer",
          endpoints: ["http://10.144.144.99:3773"],
          source: "direct-contact",
        }),
      ).toBeNull();
      expect(resolveTrustedDirectEndpoints(stateDir, revokedPeer)).toEqual({
        status: "revoked",
        reason: "revoked",
      });
    });
  });

  it("promotes verified endpoints and removes stale endpoints on identity mismatch", () => {
    withTempDir((stateDir) => {
      const peerId = EnvironmentId.make("env-s1");
      upsertPersistedKnownNode(stateDir, {
        environmentId: peerId,
        label: "s1",
        endpoints: ["http://10.144.144.11:3773", "http://192.168.1.21:3773"],
        source: "cluster-announcement",
        updatedAt: 1_000,
      });

      markPersistedKnownNodeEndpointResult(stateDir, peerId, "http://192.168.1.21:3773", {
        ok: true,
        nowMs: 2_000,
      });
      let entry = loadPersistedKnownNodes(stateDir)[0];
      expect(entry?.endpoints).toEqual(["http://192.168.1.21:3773", "http://10.144.144.11:3773"]);
      expect(entry?.lastVerifiedAt).toBe(2_000);

      markPersistedKnownNodeEndpointResult(stateDir, peerId, "http://10.144.144.11:3773", {
        ok: false,
        identityMismatch: true,
        nowMs: 3_000,
      });
      entry = loadPersistedKnownNodes(stateDir)[0];
      expect(entry?.endpoints).toEqual(["http://192.168.1.21:3773"]);
    });
  });
});
