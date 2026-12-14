// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { describe, expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  ProviderDriverKind,
  ProviderInstanceId,
  type MeshDeviceDescriptor,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type { ClusterRoster } from "./ClusterRoster.ts";
import {
  generateClusterRootCa,
  generateNodeKeyPair,
  issueNodeCertificate,
  issueRevocationList,
} from "./ClusterTrust.ts";
import { upsertPersistedKnownNode } from "./MeshKnownNodeStore.ts";
import { buildMeshNodeRegistry, buildProviderRoutes } from "./MeshNodeRegistry.ts";
import { fetchMeshPeerProviderCatalogs, fetchMeshPeerShellSnapshots } from "./MeshPeerTransport.ts";
import { isProviderLocallyReady } from "./MeshProviderRouter.ts";

describe("MeshNodeRegistry", () => {
  it("keeps device capabilities separate from granted scopes and omits credentials", () => {
    const device: MeshDeviceDescriptor = {
      deviceId: "xiaomi-pad-6s-pro",
      label: "Xiaomi Pad 6S Pro",
      role: "mobile-edge",
      platform: "android",
      presence: "online",
      capabilities: ["device.status", "device.notify"],
      grantedScopes: ["device.status"],
      lastSeenAt: 1_000,
      leaseExpiresAt: 2_000,
    };
    const nodes = buildMeshNodeRegistry({
      local: {
        environmentId: EnvironmentId.make("env-local"),
        label: "Local",
        capabilities: ["provider.codex"],
        lastSeenAt: 1_000,
        leaseExpiresAt: 2_000,
      },
      devices: [device],
      nowMs: 1_500,
    });
    const registered = nodes.find((node) => node.deviceId === device.deviceId);

    expect(registered?.capabilities.map(({ id }) => id)).toEqual(device.capabilities);
    expect(registered?.grantedScopes).toEqual(["device.status"]);
    expect(JSON.stringify(registered)).not.toContain("token");
  });

  it("merges capabilities when a server appears in both peer links and the NATS roster", () => {
    const environmentId = EnvironmentId.make("env-remote");
    const nodes = buildMeshNodeRegistry({
      local: {
        environmentId: EnvironmentId.make("env-local"),
        label: "Local",
        capabilities: [],
        lastSeenAt: 1_000,
        leaseExpiresAt: 2_000,
      },
      peers: [
        {
          environmentId,
          label: "Remote",
          urls: ["https://remote.example"],
          access: "full-access",
          linkedAt: DateTime.makeUnsafe(0),
          expiresAt: DateTime.makeUnsafe(2_000),
          lastReachedAt: DateTime.makeUnsafe(1_000),
          lastError: null,
          status: "reachable",
        },
      ],
      discoveredServers: [
        {
          environmentId,
          label: "Remote",
          lastSeenAt: 1_500,
          leaseExpiresAt: 2_500,
          capabilities: ["provider.codex"],
        },
      ],
      nowMs: 1_500,
    });

    const remote = nodes.find((node) => node.environmentId === environmentId);
    expect(nodes.filter((node) => node.environmentId === environmentId)).toHaveLength(1);
    expect(remote?.presence).toBe("online");
    expect(remote?.capabilities.map(({ id }) => id)).toEqual(["peer.mesh", "provider.codex"]);
    expect(remote?.lastSeenAt).toBe(1_500);
    expect(remote?.leaseExpiresAt).toBe(2_500);
  });

  it("propagates remote provider capabilities and peer-linked mobile devices without NATS", () => {
    const remoteEnv = EnvironmentId.make("env-peer-worker");
    const nodes = buildMeshNodeRegistry({
      local: {
        environmentId: EnvironmentId.make("env-local"),
        label: "Gateway",
        capabilities: [],
        lastSeenAt: 1_000,
        leaseExpiresAt: 2_000,
      },
      peers: [
        {
          environmentId: remoteEnv,
          label: "Laptop",
          urls: ["https://laptop.example"],
          access: "full-access",
          linkedAt: DateTime.makeUnsafe(0),
          expiresAt: DateTime.makeUnsafe(2_000),
          lastReachedAt: DateTime.makeUnsafe(1_000),
          lastError: null,
          status: "reachable",
        },
      ],
      providerRoutes: [
        {
          executionNodeId: `server:${remoteEnv}`,
          providerInstanceId: ProviderInstanceId.make("codex"),
          provider: ProviderDriverKind.make("codex"),
          installed: true,
          authenticated: "yes",
          status: "ready",
          models: [],
          reachableProjects: [],
          observedAt: 1_500,
        },
      ],
      devices: [
        {
          deviceId: "peer-tablet-1",
          label: "Xiaomi Pad 6S Pro",
          role: "mobile-edge",
          platform: "android",
          presence: "online",
          capabilities: ["device.status"],
          grantedScopes: ["device.status"],
          lastSeenAt: 1_500,
          leaseExpiresAt: 2_500,
        },
      ],
      nowMs: 1_500,
    });

    const laptop = nodes.find((node) => node.environmentId === remoteEnv);
    expect(laptop?.capabilities.map(({ id }) => id)).toEqual([
      "peer.mesh",
      "provider.codex",
      "providerInstance.codex",
    ]);
    expect(nodes.some((node) => node.deviceId === "peer-tablet-1")).toBe(true);
  });

  it.effect("reports offline peer links and unlinked NATS nodes in unavailableEnvironments", () =>
    Effect.gen(function* () {
      const offlinePeer = EnvironmentId.make("env-offline-peer");
      const natsOnly = EnvironmentId.make("env-nats-only");
      const result = yield* fetchMeshPeerShellSnapshots({
        links: [
          {
            environmentId: offlinePeer,
            label: "Offline Peer",
            urls: ["https://offline.example"],
            access: "full-access",
            linkedAt: DateTime.makeUnsafe(0),
            expiresAt: DateTime.makeUnsafe(2_000),
            lastReachedAt: null,
            lastError: "connection refused",
            status: "unreachable",
          },
        ],
        peer: {
          call: () => Effect.die("should not call unreachable peer"),
        } as never,
        includeArchived: true,
        discoveredEnvironmentIds: [natsOnly],
      });
      expect(result.snapshots).toEqual([]);
      expect(result.unavailableEnvironments).toEqual([offlinePeer, natsOnly]);
    }),
  );

  it("does not mark an unauthenticated local provider as available in node capabilities", () => {
    const localEnv = EnvironmentId.make("env-local-unauth");
    const codexId = ProviderInstanceId.make("codex");
    const providers = [
      {
        instanceId: codexId,
        driver: ProviderDriverKind.make("codex"),
        enabled: true,
        installed: true,
        status: "ready",
        auth: { status: "unauthenticated" },
        models: [],
      } as never,
    ];
    const nodes = buildMeshNodeRegistry({
      local: {
        environmentId: localEnv,
        label: "Local",
        capabilities: providers
          .filter((provider: { instanceId: ProviderInstanceId }) =>
            isProviderLocallyReady(providers, provider.instanceId),
          )
          .map((provider: { driver: string }) => `provider.${provider.driver}`),
        lastSeenAt: 1_000,
        leaseExpiresAt: 2_000,
      },
      providerRoutes: [
        {
          executionNodeId: `server:${localEnv}`,
          providerInstanceId: codexId,
          provider: ProviderDriverKind.make("codex"),
          installed: true,
          authenticated: "no",
          status: "ready",
          models: [],
          reachableProjects: [],
          observedAt: 1_000,
        },
      ],
      nowMs: 1_500,
    });
    const local = nodes.find((node) => node.environmentId === localEnv);
    const codexCap = local?.capabilities.find((cap) => cap.id === "provider.codex");
    expect(codexCap?.state).toBe("unavailable");
  });

  it("marks a disabled local provider as unavailable even when installed and authenticated", () => {
    const localEnv = EnvironmentId.make("env-local-disabled");
    const codexId = ProviderInstanceId.make("codex");
    const providers = [
      {
        instanceId: codexId,
        driver: ProviderDriverKind.make("codex"),
        enabled: false,
        installed: true,
        status: "ready",
        auth: { status: "authenticated" },
        models: [],
      } as never,
    ];
    const routes = buildProviderRoutes({
      providers,
      executionNodeId: `server:${localEnv}`,
      observedAt: 1_000,
    });
    expect(routes[0]?.status).toBe("disabled");
    const nodes = buildMeshNodeRegistry({
      local: {
        environmentId: localEnv,
        label: "Local",
        capabilities: providers
          .filter((provider: { instanceId: ProviderInstanceId }) =>
            isProviderLocallyReady(providers, provider.instanceId),
          )
          .map((provider: { driver: string }) => `provider.${provider.driver}`),
        lastSeenAt: 1_000,
        leaseExpiresAt: 2_000,
      },
      providerRoutes: routes,
      nowMs: 1_500,
    });
    const local = nodes.find((node) => node.environmentId === localEnv);
    const codexCap = local?.capabilities.find((cap) => cap.id === "provider.codex");
    expect(codexCap?.state).toBe("unavailable");
  });

  it("lets authoritative disabled providerRoutes override a roster beacon with hasNativeCodex=true", () => {
    const remoteEnv = EnvironmentId.make("env-roster-disabled-codex");
    const codexId = ProviderInstanceId.make("codex");
    const fakeRoster = {
      listNodes: () => [
        {
          localAlias: "Worker",
          beacon: {
            environmentId: remoteEnv,
            displayName: "Worker",
            seenAt: 1_400,
            capabilities: {
              hasNativeCodex: true,
              canRelay: false,
              easytierMode: "direct",
            },
          },
        },
      ],
    } as unknown as ClusterRoster;
    const nodes = buildMeshNodeRegistry({
      local: {
        environmentId: EnvironmentId.make("env-local"),
        label: "Local",
        capabilities: [],
        lastSeenAt: 1_000,
        leaseExpiresAt: 2_000,
      },
      roster: fakeRoster,
      providerRoutes: [
        {
          executionNodeId: `server:${remoteEnv}`,
          providerInstanceId: codexId,
          provider: ProviderDriverKind.make("codex"),
          installed: true,
          authenticated: "yes",
          status: "disabled",
          models: [],
          reachableProjects: [],
          observedAt: 1_500,
        },
      ],
      nowMs: 1_500,
    });
    const worker = nodes.find((node) => node.environmentId === remoteEnv);
    expect(worker?.capabilities.find((cap) => cap.id === "provider.codex")?.state).toBe(
      "unavailable",
    );
    expect(worker?.capabilities.find((cap) => cap.id === "providerInstance.codex")?.state).toBe(
      "unavailable",
    );
  });

  it("lets authoritative unauthenticated providerRoutes override a roster beacon with hasNativeCodex=true", () => {
    const remoteEnv = EnvironmentId.make("env-roster-unauth-codex");
    const codexId = ProviderInstanceId.make("codex");
    const fakeRoster = {
      listNodes: () => [
        {
          localAlias: "WorkerUnauth",
          beacon: {
            environmentId: remoteEnv,
            displayName: "WorkerUnauth",
            seenAt: 1_400,
            capabilities: {
              hasNativeCodex: true,
              canRelay: false,
              easytierMode: "direct",
            },
          },
        },
      ],
    } as unknown as ClusterRoster;
    const nodes = buildMeshNodeRegistry({
      local: {
        environmentId: EnvironmentId.make("env-local"),
        label: "Local",
        capabilities: [],
        lastSeenAt: 1_000,
        leaseExpiresAt: 2_000,
      },
      roster: fakeRoster,
      providerRoutes: [
        {
          executionNodeId: `server:${remoteEnv}`,
          providerInstanceId: codexId,
          provider: ProviderDriverKind.make("codex"),
          installed: true,
          authenticated: "no",
          status: "ready",
          models: [],
          reachableProjects: [],
          observedAt: 1_500,
        },
      ],
      nowMs: 1_500,
    });
    const worker = nodes.find((node) => node.environmentId === remoteEnv);
    expect(worker?.capabilities.find((cap) => cap.id === "provider.codex")?.state).toBe(
      "unavailable",
    );
    expect(worker?.capabilities.find((cap) => cap.id === "providerInstance.codex")?.state).toBe(
      "unavailable",
    );
  });

  it.effect("aggregates multi-hop transitive snapshots and provider catalogs without loops", () =>
    Effect.gen(function* () {
      const envA = EnvironmentId.make("env-a");
      const envB = EnvironmentId.make("env-b");
      const envC = EnvironmentId.make("env-c");
      const envOffline = EnvironmentId.make("env-d-offline");
      const snapB = {
        schemaVersion: 1,
        snapshotSequence: 3,
        projects: [],
        threads: [],
        archivedThreads: [],
      };
      const snapC = {
        schemaVersion: 1,
        snapshotSequence: 9,
        projects: [],
        threads: [],
        archivedThreads: [],
      };
      const directLinks = [
        {
          environmentId: envB,
          label: "Node B",
          urls: ["https://b.example"],
          access: "full-access" as const,
          linkedAt: DateTime.makeUnsafe(0),
          expiresAt: DateTime.makeUnsafe(2_000),
          lastReachedAt: DateTime.makeUnsafe(1_000),
          lastError: null,
          status: "reachable" as const,
        },
      ];

      const shellResult = yield* fetchMeshPeerShellSnapshots({
        links: directLinks,
        selfEnvironmentId: envA,
        discoveredEnvironmentIds: [envC, envOffline],
        includeArchived: true,
        peer: {
          call: (req: { environmentId: EnvironmentId; arguments: Record<string, unknown> }) => {
            expect(req.environmentId).toBe(envB);
            expect(req.arguments.visitedEnvironmentIds).toEqual([envA, envB]);
            expect(req.arguments.remainingHops).toBe(1);
            return Effect.succeed({
              environmentId: envB,
              snapshot: snapB,
              peerSnapshots: [{ environmentId: envC, snapshot: snapC }],
              unavailableEnvironments: [envOffline],
            });
          },
        } as never,
      });
      expect(shellResult.snapshots.map((s) => s.environmentId)).toEqual([envB, envC]);
      // envC was transitively reached via envB so it is removed from unavailableEnvironments,
      // while truly unreachable envOffline remains reported.
      expect(shellResult.unavailableEnvironments).toEqual([envOffline]);

      const catalogResult = yield* fetchMeshPeerProviderCatalogs({
        links: directLinks,
        selfEnvironmentId: envA,
        peer: {
          call: (req: { environmentId: EnvironmentId; arguments: Record<string, unknown> }) => {
            expect(req.environmentId).toBe(envB);
            expect(req.arguments.visitedEnvironmentIds).toEqual([envA, envB]);
            expect(req.arguments.remainingHops).toBe(1);
            return Effect.succeed({
              routes: [
                {
                  executionNodeId: `server:${envC}`,
                  providerInstanceId: ProviderInstanceId.make("codex"),
                  provider: ProviderDriverKind.make("codex"),
                  installed: true,
                  authenticated: "yes",
                  status: "ready",
                  models: [],
                  reachableProjects: [],
                  observedAt: 1_500,
                },
              ],
              devices: [
                {
                  deviceId: "tablet-via-b",
                  label: "Xiaomi Pad 6S Pro",
                  role: "mobile-edge",
                  platform: "android",
                  presence: "online",
                  capabilities: ["device.status"],
                  grantedScopes: ["device.status"],
                  lastSeenAt: 1_500,
                  leaseExpiresAt: 2_500,
                },
              ],
              unavailableEnvironments: [envOffline],
              observedAt: 1_500,
            });
          },
        } as never,
      });
      expect(catalogResult.routes.map((r) => r.executionNodeId)).toEqual([`server:${envC}`]);
      expect(catalogResult.devices.map((d) => d.deviceId)).toEqual(["tablet-via-b"]);
      expect(catalogResult.unavailableEnvironments).toEqual([envOffline]);
    }),
  );

  it("keeps persisted known nodes offline on cold start and excludes revoked nodes from all sources", () => {
    const stateDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-registry-known-"));
    try {
      const ca = generateClusterRootCa("cluster-reg");
      const localEnv = EnvironmentId.make("env-local");
      const cachedOnlyEnv = EnvironmentId.make("env-cached-only");
      const cachedAndLiveEnv = EnvironmentId.make("env-cached-live");
      const revokedEnv = EnvironmentId.make("env-revoked");
      const keyPair = generateNodeKeyPair();
      const crl = issueRevocationList({
        ca,
        clusterEpoch: 2,
        revokedEnvironmentIds: [revokedEnv],
        nowMs: 1_000,
      });
      NodeFS.writeFileSync(
        NodePath.join(stateDir, "cluster-trust.json"),
        JSON.stringify({
          clusterId: ca.clusterId,
          selfEnvironmentId: localEnv,
          nodeKeyPair: keyPair,
          caPublicKeyPem: ca.publicKeyPem,
          caPrivateKeyPem: null,
          certificate: issueNodeCertificate({
            ca,
            environmentId: localEnv,
            nodePublicKeyPem: keyPair.publicKeyPem,
            maxAccess: "full-access",
            nowMs: 1_000,
          }),
          crl: null,
        }),
        "utf8",
      );
      upsertPersistedKnownNode(stateDir, {
        environmentId: cachedOnlyEnv,
        label: "S1",
        endpoints: ["http://10.144.144.11:3773"],
        source: "cluster-announcement",
        updatedAt: 1_200,
      });
      upsertPersistedKnownNode(stateDir, {
        environmentId: cachedAndLiveEnv,
        label: "S2",
        endpoints: ["http://10.144.144.12:3773"],
        source: "cluster-announcement",
        updatedAt: 1_200,
      });
      upsertPersistedKnownNode(stateDir, {
        environmentId: revokedEnv,
        label: "Revoked",
        endpoints: ["http://10.144.144.99:3773"],
        source: "cluster-announcement",
        updatedAt: 1_200,
      });
      NodeFS.writeFileSync(
        NodePath.join(stateDir, "cluster-trust.json"),
        JSON.stringify({
          clusterId: ca.clusterId,
          selfEnvironmentId: localEnv,
          nodeKeyPair: keyPair,
          caPublicKeyPem: ca.publicKeyPem,
          caPrivateKeyPem: null,
          certificate: issueNodeCertificate({
            ca,
            environmentId: localEnv,
            nodePublicKeyPem: keyPair.publicKeyPem,
            maxAccess: "full-access",
            nowMs: 1_000,
          }),
          crl,
        }),
        "utf8",
      );

      const nodes = buildMeshNodeRegistry({
        local: {
          environmentId: localEnv,
          label: "Local",
          capabilities: [],
          lastSeenAt: 1_000,
          leaseExpiresAt: 2_000,
        },
        stateDir,
        peers: [
          {
            environmentId: cachedAndLiveEnv,
            label: "S2",
            urls: ["http://10.144.144.12:3773"],
            access: "full-access",
            linkedAt: DateTime.makeUnsafe(0),
            expiresAt: DateTime.makeUnsafe(5_000),
            lastReachedAt: DateTime.makeUnsafe(1_400),
            lastError: null,
            status: "reachable",
          },
          {
            environmentId: revokedEnv,
            label: "Revoked",
            urls: ["http://10.144.144.99:3773"],
            access: "full-access",
            linkedAt: DateTime.makeUnsafe(0),
            expiresAt: DateTime.makeUnsafe(5_000),
            lastReachedAt: DateTime.makeUnsafe(1_400),
            lastError: null,
            status: "reachable",
          },
        ],
        nowMs: 1_500,
      });

      const cachedOnly = nodes.find((node) => node.environmentId === cachedOnlyEnv);
      const cachedAndLive = nodes.find((node) => node.environmentId === cachedAndLiveEnv);
      expect(cachedOnly?.presence).toBe("offline");
      expect(cachedOnly?.leaseExpiresAt).toBe(0);
      expect(cachedOnly?.label).toBe("S1");
      expect(cachedAndLive?.presence).toBe("online");
      expect(nodes.find((node) => node.environmentId === revokedEnv)).toBeUndefined();
    } finally {
      NodeFS.rmSync(stateDir, { recursive: true, force: true });
    }
  });
});
