import {
  EnvironmentId,
  type MeshDeviceDescriptor,
  type MeshProviderRoute,
  MeshProviderRouteCatalog,
  OrchestratorMcpMeshShellSnapshot,
  type OrchestrationV2ShellSnapshot,
  type PeerLinkSummary,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as ServerConfig from "../config.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import { readKnownNodeTrustGuard, syncPersistedKnownNodes } from "./MeshKnownNodeStore.ts";

const DEFAULT_TRANSITIVE_HOPS = 2;

export function collectUnlinkedDiscoveredEnvironments(input: {
  readonly links: ReadonlyArray<PeerLinkSummary>;
  readonly discoveredEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly persistedKnownEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly selfEnvironmentId?: EnvironmentId;
  readonly visitedEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly revokedEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
}): ReadonlyArray<EnvironmentId> {
  const visited = new Set<EnvironmentId>(input.visitedEnvironmentIds ?? []);
  if (input.selfEnvironmentId !== undefined) visited.add(input.selfEnvironmentId);
  const revoked = new Set<EnvironmentId>(input.revokedEnvironmentIds ?? []);
  const linkedIds = new Set(input.links.map((link) => link.environmentId));
  return [
    ...new Set<EnvironmentId>(
      [
        ...(input.discoveredEnvironmentIds ?? []),
        ...(input.persistedKnownEnvironmentIds ?? []),
      ].filter(
        (environmentId) =>
          !linkedIds.has(environmentId) &&
          !visited.has(environmentId) &&
          !revoked.has(environmentId),
      ),
    ),
  ];
}

export const resolveTransitiveMeshShellSnapshots = Effect.fn(
  "MeshPeerTransport.resolveTransitiveMeshShellSnapshots",
)(function* (input: {
  readonly includeArchived: boolean;
  readonly selfEnvironmentId: EnvironmentId;
  readonly discoveredEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly visitedEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly remainingHops: number;
}) {
  const peerLinksOpt = yield* Effect.serviceOption(PeerLinks.PeerLinks);
  const links = Option.isSome(peerLinksOpt)
    ? yield* peerLinksOpt.value.list.pipe(Effect.orElseSucceed(() => []))
    : [];
  const serverConfigOpt = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const stateDir = Option.isSome(serverConfigOpt) ? serverConfigOpt.value.stateDir : undefined;
  const persistedKnownEnvironmentIds =
    stateDir !== undefined
      ? syncPersistedKnownNodes(stateDir, { peers: links }).map((entry) => entry.environmentId)
      : [];
  const revokedEnvironmentIds =
    stateDir !== undefined
      ? readKnownNodeTrustGuard(stateDir).revokedEnvironmentIds
      : new Set<EnvironmentId>();
  const peerMcpOpt = yield* Effect.serviceOption(PeerMcpClient.PeerMcpClient);
  if (input.remainingHops > 0 && Option.isSome(peerMcpOpt)) {
    return yield* fetchMeshPeerShellSnapshots({
      links,
      peer: peerMcpOpt.value,
      includeArchived: input.includeArchived,
      selfEnvironmentId: input.selfEnvironmentId,
      ...(input.discoveredEnvironmentIds === undefined
        ? {}
        : { discoveredEnvironmentIds: input.discoveredEnvironmentIds }),
      ...(persistedKnownEnvironmentIds.length === 0 ? {} : { persistedKnownEnvironmentIds }),
      ...(input.visitedEnvironmentIds === undefined
        ? {}
        : { visitedEnvironmentIds: input.visitedEnvironmentIds }),
      ...(revokedEnvironmentIds.size === 0 ? {} : { revokedEnvironmentIds }),
      remainingHops: input.remainingHops,
    });
  }
  return {
    snapshots: [],
    unavailableEnvironments: collectUnlinkedDiscoveredEnvironments({
      links,
      ...(input.discoveredEnvironmentIds === undefined
        ? {}
        : { discoveredEnvironmentIds: input.discoveredEnvironmentIds }),
      ...(persistedKnownEnvironmentIds.length === 0 ? {} : { persistedKnownEnvironmentIds }),
      selfEnvironmentId: input.selfEnvironmentId,
      ...(input.visitedEnvironmentIds === undefined
        ? {}
        : { visitedEnvironmentIds: input.visitedEnvironmentIds }),
      ...(revokedEnvironmentIds.size === 0 ? {} : { revokedEnvironmentIds }),
    }),
  };
});

export function fetchMeshPeerShellSnapshots(input: {
  readonly links: ReadonlyArray<PeerLinkSummary>;
  readonly peer: PeerMcpClient.PeerMcpClient["Service"];
  readonly includeArchived: boolean;
  readonly selfEnvironmentId?: EnvironmentId;
  readonly discoveredEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly persistedKnownEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly visitedEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly revokedEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
  readonly remainingHops?: number;
}): Effect.Effect<{
  readonly snapshots: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly snapshot: OrchestrationV2ShellSnapshot;
  }>;
  readonly unavailableEnvironments: ReadonlyArray<EnvironmentId>;
}> {
  const visited = new Set<EnvironmentId>(input.visitedEnvironmentIds ?? []);
  if (input.selfEnvironmentId !== undefined) visited.add(input.selfEnvironmentId);
  const revoked = new Set<EnvironmentId>(input.revokedEnvironmentIds ?? []);
  const candidateLinks = input.links.filter(
    (link) => !visited.has(link.environmentId) && !revoked.has(link.environmentId),
  );
  const reachable = candidateLinks.filter((link) => link.status === "reachable");
  const unreachableLinks = candidateLinks
    .filter((link) => link.status !== "reachable")
    .map((link) => link.environmentId);
  const unlinkedDiscovered = collectUnlinkedDiscoveredEnvironments(input);
  const hops = Math.max(0, input.remainingHops ?? DEFAULT_TRANSITIVE_HOPS);
  const nextVisited = [
    ...new Set<EnvironmentId>([...visited, ...reachable.map((link) => link.environmentId)]),
  ];
  return Effect.forEach(
    reachable,
    (link) =>
      Effect.result(
        input.peer
          .call({
            environmentId: link.environmentId,
            tool: "t3_mesh_shell_snapshot",
            arguments: {
              includeArchived: input.includeArchived,
              ...(hops > 0 ? { visitedEnvironmentIds: nextVisited, remainingHops: hops - 1 } : {}),
            },
            limits: { runtimeMode: "auto", interactionMode: "plan" },
            success: OrchestratorMcpMeshShellSnapshot,
          })
          .pipe(Effect.timeout("8 seconds")),
      ),
    { concurrency: 8 },
  ).pipe(
    Effect.map((results) => {
      const snapshotsByEnv = new Map<EnvironmentId, OrchestrationV2ShellSnapshot>();
      const transitiveUnavailable: Array<EnvironmentId> = [];
      for (let index = 0; index < results.length; index += 1) {
        const result = results[index]!;
        if (Result.isFailure(result)) {
          transitiveUnavailable.push(reachable[index]!.environmentId);
          continue;
        }
        const payload = result.success;
        if (!visited.has(payload.environmentId) && !revoked.has(payload.environmentId)) {
          snapshotsByEnv.set(payload.environmentId, payload.snapshot);
        }
        for (const peerSnap of payload.peerSnapshots ?? []) {
          if (
            !visited.has(peerSnap.environmentId) &&
            !revoked.has(peerSnap.environmentId) &&
            !snapshotsByEnv.has(peerSnap.environmentId)
          ) {
            snapshotsByEnv.set(peerSnap.environmentId, peerSnap.snapshot);
          }
        }
        for (const unavailableId of payload.unavailableEnvironments ?? []) {
          if (!visited.has(unavailableId) && !revoked.has(unavailableId)) {
            transitiveUnavailable.push(unavailableId);
          }
        }
      }
      const unavailableEnvironments = [
        ...new Set<EnvironmentId>([
          ...unreachableLinks,
          ...unlinkedDiscovered,
          ...transitiveUnavailable,
        ]),
      ].filter(
        (environmentId) =>
          !snapshotsByEnv.has(environmentId) &&
          !visited.has(environmentId) &&
          !revoked.has(environmentId),
      );
      return {
        snapshots: [...snapshotsByEnv.entries()].map(([environmentId, snapshot]) => ({
          environmentId,
          snapshot,
        })),
        unavailableEnvironments,
      };
    }),
  );
}

export function fetchMeshPeerProviderCatalogs(input: {
  readonly links: ReadonlyArray<PeerLinkSummary>;
  readonly peer: PeerMcpClient.PeerMcpClient["Service"];
  readonly selfEnvironmentId?: EnvironmentId;
  readonly visitedEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly revokedEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
  readonly remainingHops?: number;
}): Effect.Effect<{
  readonly routes: ReadonlyArray<MeshProviderRoute>;
  readonly devices: ReadonlyArray<MeshDeviceDescriptor>;
  readonly unavailableEnvironments: ReadonlyArray<EnvironmentId>;
}> {
  const visited = new Set<EnvironmentId>(input.visitedEnvironmentIds ?? []);
  if (input.selfEnvironmentId !== undefined) visited.add(input.selfEnvironmentId);
  const revoked = new Set<EnvironmentId>(input.revokedEnvironmentIds ?? []);
  const candidateLinks = input.links.filter(
    (link) => !visited.has(link.environmentId) && !revoked.has(link.environmentId),
  );
  const reachable = candidateLinks.filter((link) => link.status === "reachable");
  const unreachableLinks = candidateLinks
    .filter((link) => link.status !== "reachable")
    .map((link) => link.environmentId);
  const hops = Math.max(0, input.remainingHops ?? DEFAULT_TRANSITIVE_HOPS);
  const nextVisited = [
    ...new Set<EnvironmentId>([...visited, ...reachable.map((link) => link.environmentId)]),
  ];
  return Effect.forEach(
    reachable,
    (link) =>
      Effect.result(
        input.peer
          .call({
            environmentId: link.environmentId,
            tool: "t3_mesh_provider_catalog",
            arguments:
              hops > 0 ? { visitedEnvironmentIds: nextVisited, remainingHops: hops - 1 } : {},
            limits: { runtimeMode: "auto", interactionMode: "plan" },
            success: MeshProviderRouteCatalog,
          })
          .pipe(Effect.timeout("8 seconds")),
      ),
    { concurrency: 8 },
  ).pipe(
    Effect.map((results) => {
      const routesByKey = new Map<string, MeshProviderRoute>();
      const devicesById = new Map<string, MeshDeviceDescriptor>();
      const seenEnvs = new Set<EnvironmentId>();
      const unavailable: Array<EnvironmentId> = [...unreachableLinks];
      for (let index = 0; index < results.length; index += 1) {
        const result = results[index]!;
        if (Result.isFailure(result)) {
          unavailable.push(reachable[index]!.environmentId);
          continue;
        }
        seenEnvs.add(reachable[index]!.environmentId);
        for (const route of result.success.routes) {
          if (route.executionNodeId.startsWith("server:")) {
            const routeEnvId = EnvironmentId.make(route.executionNodeId.slice("server:".length));
            if (revoked.has(routeEnvId)) continue;
            seenEnvs.add(routeEnvId);
          }
          const key = `${route.executionNodeId}\0${route.providerInstanceId}`;
          const existing = routesByKey.get(key);
          if (existing === undefined || route.observedAt >= existing.observedAt) {
            routesByKey.set(key, route);
          }
        }
        for (const device of result.success.devices ?? []) {
          const existing = devicesById.get(device.deviceId);
          if (existing === undefined || device.lastSeenAt >= existing.lastSeenAt) {
            devicesById.set(device.deviceId, device);
          }
        }
        for (const envId of result.success.unavailableEnvironments) {
          if (!visited.has(envId) && !revoked.has(envId)) unavailable.push(envId);
        }
      }
      return {
        routes: [...routesByKey.values()],
        devices: [...devicesById.values()],
        unavailableEnvironments: [...new Set(unavailable)].filter(
          (envId) => !seenEnvs.has(envId) && !visited.has(envId) && !revoked.has(envId),
        ),
      };
    }),
  );
}
