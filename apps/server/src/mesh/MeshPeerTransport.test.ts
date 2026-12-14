// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { describe, expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  type MeshDeviceDescriptor,
  type MeshProviderRoute,
  type OrchestrationV2ShellSnapshot,
  type PeerLinkSummary,
  ProviderDriverKind,
  ProviderInstanceId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ServerConfig from "../config.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import {
  generateClusterRootCa,
  generateNodeKeyPair,
  issueNodeCertificate,
  issueRevocationList,
} from "./ClusterTrust.ts";
import { upsertPersistedKnownNode } from "./MeshKnownNodeStore.ts";
import {
  fetchMeshPeerProviderCatalogs,
  fetchMeshPeerShellSnapshots,
  resolveTransitiveMeshShellSnapshots,
} from "./MeshPeerTransport.ts";

const envA = EnvironmentId.make("env-a");
const envB = EnvironmentId.make("env-b");
const envC = EnvironmentId.make("env-c");
const envD = EnvironmentId.make("env-d");
const envE = EnvironmentId.make("env-e");

const makeLink = (
  environmentId: EnvironmentId,
  status: "reachable" | "unreachable" = "reachable",
): PeerLinkSummary =>
  ({
    environmentId,
    label: environmentId,
    status,
  }) as unknown as PeerLinkSummary;

const makeSnapshot = (snapshotSequence: number): OrchestrationV2ShellSnapshot =>
  ({
    schemaVersion: 1,
    snapshotSequence,
    projects: [],
    threads: [],
    archivedThreads: [],
  }) as OrchestrationV2ShellSnapshot;

const makeRoute = (
  environmentId: EnvironmentId,
  provider: "codex" | "claudeAgent",
  observedAt: number,
): MeshProviderRoute => ({
  provider: ProviderDriverKind.make(provider),
  providerInstanceId: ProviderInstanceId.make(provider),
  executionNodeId: `server:${environmentId}`,
  status: "ready",
  installed: true,
  authenticated: "yes",
  models: [],
  reachableProjects: [],
  observedAt,
});

const makeDevice = (deviceId: string, lastSeenAt: number): MeshDeviceDescriptor => ({
  deviceId,
  label: deviceId,
  role: "mobile-edge",
  platform: "android",
  presence: "online",
  capabilities: ["device.status", "device.notify"],
  grantedScopes: ["device.status", "device.notify"],
  lastSeenAt,
  leaseExpiresAt: lastSeenAt + 60_000,
});

describe("MeshPeerTransport", () => {
  it.effect(
    "aggregates A -> B -> C shell snapshots transitively, surfaces relay-discovered unlinked nodes, and prevents cycles",
    () =>
      Effect.gen(function* () {
        const calls: Array<{
          readonly target: EnvironmentId;
          readonly visited?: ReadonlyArray<EnvironmentId>;
          readonly remainingHops?: number;
        }> = [];

        // Topology:
        // A -> B (reachable), A also knows C via NATS discovery (unlinked)
        // B -> C (reachable), B -> A (cycle back-edge), B -> D (unreachable), B discovers E via NATS (unlinked)
        // C -> A (cycle back-edge), C -> B (cycle back-edge)
        const linksByNode = new Map<EnvironmentId, ReadonlyArray<PeerLinkSummary>>([
          [envA, [makeLink(envB, "reachable")]],
          [
            envB,
            [
              makeLink(envC, "reachable"),
              makeLink(envA, "reachable"),
              makeLink(envD, "unreachable"),
            ],
          ],
          [envC, [makeLink(envA, "reachable"), makeLink(envB, "reachable")]],
        ]);
        const discoveredByNode = new Map<EnvironmentId, ReadonlyArray<EnvironmentId>>([
          [envA, [envC]],
          [envB, [envE]],
          [envC, []],
        ]);
        const snapshotByNode = new Map<EnvironmentId, OrchestrationV2ShellSnapshot>([
          [envB, makeSnapshot(12)],
          [envC, makeSnapshot(27)],
        ]);

        const peer = {
          call: (request: {
            readonly environmentId: EnvironmentId;
            readonly tool: string;
            readonly arguments: {
              readonly includeArchived?: boolean;
              readonly visitedEnvironmentIds?: ReadonlyArray<EnvironmentId>;
              readonly remainingHops?: number;
            };
          }) =>
            Effect.gen(function* () {
              expect(request.tool).toBe("t3_mesh_shell_snapshot");
              calls.push({
                target: request.environmentId,
                ...(request.arguments.visitedEnvironmentIds === undefined
                  ? {}
                  : { visited: request.arguments.visitedEnvironmentIds }),
                ...(request.arguments.remainingHops === undefined
                  ? {}
                  : { remainingHops: request.arguments.remainingHops }),
              });
              const remainingHops = request.arguments.remainingHops ?? 0;
              let peerSnapshots: ReadonlyArray<{
                readonly environmentId: EnvironmentId;
                readonly snapshot: OrchestrationV2ShellSnapshot;
              }> = [];
              let unavailableEnvironments: ReadonlyArray<EnvironmentId> = [];
              if (remainingHops > 0) {
                const nested = yield* fetchMeshPeerShellSnapshots({
                  links: linksByNode.get(request.environmentId) ?? [],
                  peer: peer as unknown as PeerMcpClient.PeerMcpClient["Service"],
                  includeArchived: request.arguments.includeArchived !== false,
                  selfEnvironmentId: request.environmentId,
                  discoveredEnvironmentIds: discoveredByNode.get(request.environmentId) ?? [],
                  ...(request.arguments.visitedEnvironmentIds === undefined
                    ? {}
                    : { visitedEnvironmentIds: request.arguments.visitedEnvironmentIds }),
                  remainingHops,
                });
                peerSnapshots = nested.snapshots;
                unavailableEnvironments = nested.unavailableEnvironments;
              }
              return {
                environmentId: request.environmentId,
                snapshot: snapshotByNode.get(request.environmentId)!,
                ...(peerSnapshots.length > 0 ? { peerSnapshots } : {}),
                ...(unavailableEnvironments.length > 0 ? { unavailableEnvironments } : {}),
              };
            }),
        } as unknown as PeerMcpClient.PeerMcpClient["Service"];

        const result = yield* fetchMeshPeerShellSnapshots({
          links: linksByNode.get(envA)!,
          peer,
          includeArchived: true,
          selfEnvironmentId: envA,
          discoveredEnvironmentIds: discoveredByNode.get(envA)!,
          remainingHops: 2,
        });

        expect(
          result.snapshots.map((entry) => [entry.environmentId, entry.snapshot.snapshotSequence]),
        ).toEqual([
          [envB, 12],
          [envC, 27],
        ]);
        // C was discovered unlinked at A, but resolved transitively via B so it must NOT be unavailable.
        // D (unreachable link on B) and E (discovered unlinked on B) MUST be surfaced in unavailableEnvironments.
        expect([...result.unavailableEnvironments].sort()).toEqual([envD, envE]);
        // Cycle guard: only B and C were queried, once each, never looping back to A or B.
        expect(calls.map((c) => c.target)).toEqual([envB, envC]);
        expect(calls[0]!.remainingHops).toBe(1);
        expect(calls[1]!.remainingHops).toBe(0);
      }),
  );

  it.effect(
    "aggregates A -> B -> C provider catalogs and devices transitively without looping",
    () =>
      Effect.gen(function* () {
        const calls: Array<EnvironmentId> = [];

        const linksByNode = new Map<EnvironmentId, ReadonlyArray<PeerLinkSummary>>([
          [envA, [makeLink(envB, "reachable")]],
          [
            envB,
            [
              makeLink(envC, "reachable"),
              makeLink(envA, "reachable"),
              makeLink(envD, "unreachable"),
            ],
          ],
          [envC, [makeLink(envA, "reachable"), makeLink(envB, "reachable")]],
        ]);
        const routesByNode = new Map<EnvironmentId, ReadonlyArray<MeshProviderRoute>>([
          [envB, [makeRoute(envB, "claudeAgent", 100)]],
          [envC, [makeRoute(envC, "codex", 200)]],
        ]);
        const devicesByNode = new Map<EnvironmentId, ReadonlyArray<MeshDeviceDescriptor>>([
          [envB, [makeDevice("tablet-b", 100)]],
          [envC, [makeDevice("phone-c", 200)]],
        ]);

        const peer = {
          call: (request: {
            readonly environmentId: EnvironmentId;
            readonly tool: string;
            readonly arguments: {
              readonly visitedEnvironmentIds?: ReadonlyArray<EnvironmentId>;
              readonly remainingHops?: number;
            };
          }) =>
            Effect.gen(function* () {
              expect(request.tool).toBe("t3_mesh_provider_catalog");
              calls.push(request.environmentId);
              const remainingHops = request.arguments.remainingHops ?? 0;
              const localRoutes = routesByNode.get(request.environmentId) ?? [];
              const localDevices = devicesByNode.get(request.environmentId) ?? [];
              let routes = localRoutes;
              let devices = localDevices;
              let unavailableEnvironments: ReadonlyArray<EnvironmentId> = [];
              if (remainingHops > 0) {
                const nested = yield* fetchMeshPeerProviderCatalogs({
                  links: linksByNode.get(request.environmentId) ?? [],
                  peer: peer as unknown as PeerMcpClient.PeerMcpClient["Service"],
                  selfEnvironmentId: request.environmentId,
                  ...(request.arguments.visitedEnvironmentIds === undefined
                    ? {}
                    : { visitedEnvironmentIds: request.arguments.visitedEnvironmentIds }),
                  remainingHops,
                });
                routes = [...localRoutes, ...nested.routes];
                devices = [...localDevices, ...nested.devices];
                unavailableEnvironments = nested.unavailableEnvironments;
              }
              return {
                routes,
                devices,
                unavailableEnvironments,
                observedAt: 250,
              };
            }),
        } as unknown as PeerMcpClient.PeerMcpClient["Service"];

        const result = yield* fetchMeshPeerProviderCatalogs({
          links: linksByNode.get(envA)!,
          peer,
          selfEnvironmentId: envA,
          remainingHops: 2,
        });

        expect(result.routes.map((r) => `${r.executionNodeId}:${r.provider}`)).toEqual([
          `server:${envB}:claudeAgent`,
          `server:${envC}:codex`,
        ]);
        expect(result.devices.map((d) => d.deviceId)).toEqual(["tablet-b", "phone-c"]);
        expect(result.unavailableEnvironments).toEqual([envD]);
        expect(calls).toEqual([envB, envC]);
      }),
  );

  it.effect(
    "reads PeerLinks and excludes linked, visited, and self environments when PeerMcpClient is absent or hop budget is exhausted",
    () =>
      Effect.gen(function* () {
        let listCalls = 0;
        const peerLinksLayer = Layer.succeed(PeerLinks.PeerLinks, {
          list: Effect.sync(() => {
            listCalls += 1;
            return [makeLink(envC, "reachable"), makeLink(envD, "unreachable")];
          }),
        } as unknown as PeerLinks.PeerLinks["Service"]);

        // Case 1: PeerLinks present, PeerMcpClient absent, remainingHops > 0
        const withoutMcpClient = yield* resolveTransitiveMeshShellSnapshots({
          includeArchived: true,
          selfEnvironmentId: envB,
          discoveredEnvironmentIds: [envA, envB, envC, envD, envE, envE],
          visitedEnvironmentIds: [envA],
          remainingHops: 2,
        }).pipe(Effect.provide(peerLinksLayer));

        expect(listCalls).toBe(1);
        expect(withoutMcpClient.snapshots).toEqual([]);
        expect(withoutMcpClient.unavailableEnvironments).toEqual([envE]);

        // Case 2: Both PeerLinks and PeerMcpClient present, but remainingHops === 0
        let mcpCalls = 0;
        const peerMcpLayer = Layer.succeed(PeerMcpClient.PeerMcpClient, {
          call: () =>
            Effect.sync(() => {
              mcpCalls += 1;
              throw new Error("PeerMcpClient.call must not be invoked when remainingHops === 0");
            }),
        } as unknown as PeerMcpClient.PeerMcpClient["Service"]);

        const zeroHops = yield* resolveTransitiveMeshShellSnapshots({
          includeArchived: true,
          selfEnvironmentId: envB,
          discoveredEnvironmentIds: [envA, envB, envC, envD, envE],
          visitedEnvironmentIds: [envA],
          remainingHops: 0,
        }).pipe(Effect.provide(Layer.merge(peerLinksLayer, peerMcpLayer)));

        expect(listCalls).toBe(2);
        expect(mcpCalls).toBe(0);
        expect(zeroHops.snapshots).toEqual([]);
        expect(zeroHops.unavailableEnvironments).toEqual([envE]);
      }),
  );

  it.effect(
    "surfaces persisted known unlinked nodes when NATS is offline and never dials or restores revoked peers",
    () =>
      Effect.gen(function* () {
        const stateDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-peer-transport-"));
        try {
          const ca = generateClusterRootCa("cluster-transport");
          const keyPair = generateNodeKeyPair();
          const crl = issueRevocationList({
            ca,
            clusterEpoch: 2,
            revokedEnvironmentIds: [envC],
            nowMs: 1_000,
          });
          NodeFS.writeFileSync(
            NodePath.join(stateDir, "cluster-trust.json"),
            JSON.stringify({
              clusterId: ca.clusterId,
              selfEnvironmentId: envA,
              nodeKeyPair: keyPair,
              caPublicKeyPem: ca.publicKeyPem,
              caPrivateKeyPem: null,
              certificate: issueNodeCertificate({
                ca,
                environmentId: envA,
                nodePublicKeyPem: keyPair.publicKeyPem,
                maxAccess: "full-access",
                nowMs: 1_000,
              }),
              crl,
            }),
            "utf8",
          );
          upsertPersistedKnownNode(stateDir, {
            environmentId: envE,
            label: "Persisted E",
            endpoints: ["http://10.144.144.55:3773"],
            source: "cluster-announcement",
            updatedAt: 1_500,
          });

          const dialed: Array<EnvironmentId> = [];
          const layer = Layer.mergeAll(
            Layer.succeed(ServerConfig.ServerConfig, {
              stateDir,
              port: 3773,
            } as ServerConfig.ServerConfig["Service"]),
            Layer.succeed(PeerLinks.PeerLinks, {
              list: Effect.succeed([
                { ...makeLink(envB, "reachable"), urls: ["http://10.144.144.22:3773"] },
                { ...makeLink(envC, "reachable"), urls: ["http://10.144.144.33:3773"] },
              ]),
            } as unknown as PeerLinks.PeerLinks["Service"]),
            Layer.succeed(PeerMcpClient.PeerMcpClient, {
              call: (req: { readonly environmentId: EnvironmentId }) => {
                dialed.push(req.environmentId);
                return Effect.succeed({
                  environmentId: req.environmentId,
                  snapshot: makeSnapshot(7),
                });
              },
            } as unknown as PeerMcpClient.PeerMcpClient["Service"]),
          );

          const result = yield* resolveTransitiveMeshShellSnapshots({
            includeArchived: true,
            selfEnvironmentId: envA,
            discoveredEnvironmentIds: [envC],
            remainingHops: 1,
          }).pipe(Effect.provide(layer));

          expect(dialed).toEqual([envB]);
          expect(result.snapshots.map((item) => item.environmentId)).toEqual([envB]);
          expect(result.unavailableEnvironments).toEqual([envE]);
        } finally {
          NodeFS.rmSync(stateDir, { recursive: true, force: true });
        }
      }),
  );
});
