import { resolveThreadRouteTarget, type ThreadRouteTarget } from "../threadRoutes";
import { useAtomValue } from "@effect/atom-react";
import { AVAILABLE_CONNECTION_STATE } from "@t3tools/client-runtime/connection";
import { enabledEnvironmentIds } from "@t3tools/client-runtime/state/connections";
import { createMeshNodeEnvironmentAtoms } from "@t3tools/client-runtime/state/meshNodes";
import type {
  EnvironmentId,
  MeshProviderRoute,
  MeshViewSnapshot,
  OrchestrationV2ShellSnapshot,
} from "@t3tools/contracts";
import { AsyncResult, Atom } from "effect/reactivity";

import { environmentCatalog } from "../connection/catalog";
import { connectionAtomRuntime } from "../connection/runtime";
import { appAtomRegistry } from "../rpc/atomRegistry";
import {
  createMeshThreadAliasResolutionFromSnapshot,
  serializeMeshThreadAliasesJson,
  type MeshThreadAliasResolution,
} from "./meshThreadAliases";
import { primaryEnvironmentIdAtom } from "./primaryEnvironment";

export const meshEnvironment = createMeshNodeEnvironmentAtoms(connectionAtomRuntime);

const EMPTY_ENVIRONMENT_IDS: ReadonlyArray<EnvironmentId> = Object.freeze([]);
const EMPTY_PROVIDER_ROUTES: ReadonlyArray<MeshProviderRoute> = Object.freeze([]);
const EMPTY_VIEW_SNAPSHOT_MAP: ReadonlyMap<EnvironmentId, OrchestrationV2ShellSnapshot> = new Map();

/**
 * Resolves the active Mesh entry node for cluster-wide queries (`mesh.nodes.list`,
 * `mesh.view.snapshot`, `mesh.providerCatalog.list`). Prefers a connected primary environment,
 * falling back to the first connected environment so single-entry mobile/hosted clients work
 * identically to desktop.
 */
export const meshEntryEnvironmentIdAtom = Atom.make((get): EnvironmentId | null => {
  const primary = get(primaryEnvironmentIdAtom);
  if (primary !== null) {
    const primaryState = AsyncResult.getOrElse(
      get(environmentCatalog.stateAtom(primary)),
      () => AVAILABLE_CONNECTION_STATE,
    );
    if (primaryState.phase === "connected") {
      return primary;
    }
  }
  const catalog = get(environmentCatalog.catalogValueAtom);
  for (const environmentId of enabledEnvironmentIds(catalog)) {
    const state = AsyncResult.getOrElse(
      get(environmentCatalog.stateAtom(environmentId)),
      () => AVAILABLE_CONNECTION_STATE,
    );
    if (state.phase === "connected") {
      return environmentId;
    }
  }
  return primary;
}).pipe(Atom.withLabel("web-mesh-entry-environment-id"));

const meshViewSnapshotAtom = Atom.make((get): MeshViewSnapshot | null => {
  const entryId = get(meshEntryEnvironmentIdAtom);
  if (entryId === null) return null;
  const streamResult = get(
    meshEnvironment.subscribeView({ environmentId: entryId, input: { includeArchived: true } }),
  );
  const streamedSnapshot = AsyncResult.getOrElse(streamResult, () => null);
  if (streamedSnapshot !== null) return streamedSnapshot;
  return AsyncResult.getOrElse(
    get(
      meshEnvironment.viewSnapshot({
        environmentId: entryId,
        input: { includeArchived: true },
      }),
    ),
    () => null,
  );
}).pipe(Atom.withLabel("web-mesh-view-snapshot"));

export const meshThreadAliasResolutionAtom = Atom.make((get): MeshThreadAliasResolution => {
  const snapshot = get(meshViewSnapshotAtom);
  const catalog = get(environmentCatalog.catalogValueAtom);
  const knownEnvironmentIds = new Set<EnvironmentId>(catalog.entries.keys());
  if (snapshot) {
    for (const node of snapshot.nodes) {
      knownEnvironmentIds.add(node.environmentId);
    }
  }
  return createMeshThreadAliasResolutionFromSnapshot(snapshot, { knownEnvironmentIds });
}).pipe(Atom.withLabel("web-mesh-thread-alias-resolution"));

export const meshThreadAliasesJsonAtom = Atom.make((get): string | null => {
  return serializeMeshThreadAliasesJson(get(meshViewSnapshotAtom));
}).pipe(Atom.withLabel("web-mesh-thread-aliases-json"));

export function useMeshThreadAliasResolution(): MeshThreadAliasResolution {
  return useAtomValue(meshThreadAliasResolutionAtom);
}

export function readMeshThreadAliasResolution(): MeshThreadAliasResolution {
  return appAtomRegistry.get(meshThreadAliasResolutionAtom);
}

export const meshViewSnapshotsByEnvironmentAtom = Atom.make(
  (get): ReadonlyMap<EnvironmentId, OrchestrationV2ShellSnapshot> => {
    const snapshot = get(meshViewSnapshotAtom);
    if (!snapshot || snapshot.nodes.length === 0) return EMPTY_VIEW_SNAPSHOT_MAP;
    return new Map(snapshot.nodes.map((node) => [node.environmentId, node.snapshot] as const));
  },
).pipe(Atom.withLabel("web-mesh-view-snapshots-by-environment"));

let previousMeshViewEnvironmentIds: ReadonlyArray<EnvironmentId> = EMPTY_ENVIRONMENT_IDS;
export const meshViewEnvironmentIdsAtom = Atom.make((get): ReadonlyArray<EnvironmentId> => {
  const next = [...get(meshViewSnapshotsByEnvironmentAtom).keys()];
  if (
    next.length === previousMeshViewEnvironmentIds.length &&
    next.every((id, index) => id === previousMeshViewEnvironmentIds[index])
  ) {
    return previousMeshViewEnvironmentIds;
  }
  previousMeshViewEnvironmentIds = next;
  return next;
}).pipe(Atom.withLabel("web-mesh-view-environment-ids"));

export const meshViewSnapshotForEnvironmentAtom = Atom.family((environmentId: EnvironmentId) =>
  Atom.make(
    (get): OrchestrationV2ShellSnapshot | null =>
      get(meshViewSnapshotsByEnvironmentAtom).get(environmentId) ?? null,
  ).pipe(Atom.withLabel(`web-mesh-view-snapshot:${environmentId}`)),
);

let previousUnavailableEnvironments: ReadonlyArray<EnvironmentId> = EMPTY_ENVIRONMENT_IDS;
export const meshViewUnavailableEnvironmentsAtom = Atom.make(
  (get): ReadonlyArray<EnvironmentId> => {
    const snapshot = get(meshViewSnapshotAtom);
    const next = snapshot?.unavailableEnvironments ?? EMPTY_ENVIRONMENT_IDS;
    if (
      next.length === previousUnavailableEnvironments.length &&
      next.every((id, index) => id === previousUnavailableEnvironments[index])
    ) {
      return previousUnavailableEnvironments;
    }
    previousUnavailableEnvironments = next;
    return next;
  },
).pipe(Atom.withLabel("web-mesh-view-unavailable-environments"));

export const meshProviderRoutesAtom = Atom.make((get): ReadonlyArray<MeshProviderRoute> => {
  const entryId = get(meshEntryEnvironmentIdAtom);
  if (entryId === null) return EMPTY_PROVIDER_ROUTES;
  const result = get(meshEnvironment.providerCatalog({ environmentId: entryId, input: {} }));
  const catalog = AsyncResult.getOrElse(result, () => null);
  return catalog?.routes ?? EMPTY_PROVIDER_ROUTES;
}).pipe(Atom.withLabel("web-mesh-provider-routes"));

export function resolveWriterTarget(
  target: ThreadRouteTarget | null,
  resolution: MeshThreadAliasResolution,
): ThreadRouteTarget | null {
  if (target?.kind !== "server") return target;
  const threadRef = resolution.resolveWriterRef(target.threadRef);
  return threadRef ? { kind: "server", threadRef } : null;
}
export function readWriterRouteTarget(params: Parameters<typeof resolveThreadRouteTarget>[0]) {
  return resolveWriterTarget(resolveThreadRouteTarget(params), readMeshThreadAliasResolution());
}
