import { useAtomValue } from "@effect/atom-react";
import {
  AVAILABLE_CONNECTION_STATE,
  type NetworkStatus,
  type SupervisorConnectionState,
} from "@t3tools/client-runtime/connection";
import {
  enabledEnvironmentIds,
  type EnvironmentCatalogState,
} from "@t3tools/client-runtime/state/connections";
import { createMeshNodeEnvironmentAtoms } from "@t3tools/client-runtime/state/meshNodes";
import { environmentSessionGenerationAtom } from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentId, MeshViewSnapshot, ScopedThreadRef } from "@t3tools/contracts";
import { AsyncResult, Atom, type AtomRegistry } from "effect/reactivity";

import { environmentCatalog } from "../connection/catalog";
import { connectionAtomRuntime } from "../connection/runtime";
import { appAtomRegistry } from "./atom-registry";
import {
  createMeshThreadAliasResolutionFromSnapshot,
  toMeshThreadAliasResolution,
  type MeshThreadAliasInput,
  type MeshThreadAliasResolution,
} from "./meshThreadAliases";

export const meshEnvironment = createMeshNodeEnvironmentAtoms(connectionAtomRuntime);

const MESH_VIEW_INPUT = { includeArchived: true } as const;

type MeshViewAtomFactory = (target: {
  readonly environmentId: EnvironmentId;
  readonly input: { readonly includeArchived?: boolean };
}) => Atom.Atom<AsyncResult.AsyncResult<MeshViewSnapshot, unknown>>;

export function createMeshViewStateAtoms(input: {
  readonly catalogValueAtom: Atom.Atom<EnvironmentCatalogState>;
  readonly connectionStateAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<AsyncResult.AsyncResult<SupervisorConnectionState, unknown>>;
  readonly subscribeView: MeshViewAtomFactory;
  readonly viewSnapshot: MeshViewAtomFactory;
}) {
  const meshEntryEnvironmentIdAtom = Atom.make((get): EnvironmentId | null => {
    const enabled = [...enabledEnvironmentIds(get(input.catalogValueAtom))];
    for (const environmentId of enabled) {
      const state = AsyncResult.getOrElse(
        get(input.connectionStateAtom(environmentId)),
        () => AVAILABLE_CONNECTION_STATE,
      );
      if (state.phase === "connected") {
        return environmentId;
      }
    }
    return enabled[0] ?? null;
  }).pipe(Atom.withLabel("mobile-mesh-entry-environment-id"));

  const meshViewSnapshotAtom = Atom.make((get): MeshViewSnapshot | null => {
    const entryId = get(meshEntryEnvironmentIdAtom);
    if (entryId === null) return null;
    const streamed = AsyncResult.getOrElse(
      get(input.subscribeView({ environmentId: entryId, input: MESH_VIEW_INPUT })),
      () => null,
    );
    if (streamed !== null) return streamed;
    return AsyncResult.getOrElse(
      get(input.viewSnapshot({ environmentId: entryId, input: MESH_VIEW_INPUT })),
      () => null,
    );
  }).pipe(Atom.withLabel("mobile-mesh-view-snapshot"));

  const aliasOverrideAtom = Atom.make<MeshThreadAliasResolution | null>(null).pipe(
    Atom.withLabel("mobile-mesh-thread-alias-override"),
  );

  const meshThreadAliasResolutionAtom = Atom.make((get): MeshThreadAliasResolution => {
    const override = get(aliasOverrideAtom);
    if (override !== null) return override;
    return createMeshThreadAliasResolutionFromSnapshot(get(meshViewSnapshotAtom));
  }).pipe(Atom.withLabel("mobile-mesh-thread-alias-resolution"));

  return {
    meshEntryEnvironmentIdAtom,
    meshViewSnapshotAtom,
    aliasOverrideAtom,
    meshThreadAliasResolutionAtom,
  };
}

export function installMeshViewSyncController(input: {
  readonly registry: AtomRegistry.AtomRegistry;
  readonly meshViewSnapshotAtom: Atom.Atom<MeshViewSnapshot | null>;
  readonly meshEntryEnvironmentIdAtom: Atom.Atom<EnvironmentId | null>;
  readonly onNetworkRecovery: () => void;
  readonly networkStatusValueAtom: Atom.Atom<NetworkStatus>;
  readonly connectionStateAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<AsyncResult.AsyncResult<SupervisorConnectionState, unknown>>;
  readonly sessionGenerationAtom: (environmentId: EnvironmentId) => Atom.Atom<number>;
  readonly subscribeView: MeshViewAtomFactory;
  readonly viewSnapshot: MeshViewAtomFactory;
}): () => void {
  const refreshEntry = (entryId: EnvironmentId | null) => {
    if (entryId === null) return;
    input.registry.refresh(input.viewSnapshot({ environmentId: entryId, input: MESH_VIEW_INPUT }));
    input.registry.refresh(input.subscribeView({ environmentId: entryId, input: MESH_VIEW_INPUT }));
  };

  const stopSnapshot = input.registry.subscribe(input.meshViewSnapshotAtom, () => {});

  let previousNetworkStatus = input.registry.get(input.networkStatusValueAtom);
  const stopNetwork = input.registry.subscribe(input.networkStatusValueAtom, (nextStatus) => {
    const recovered = previousNetworkStatus !== "online" && nextStatus === "online";
    previousNetworkStatus = nextStatus;
    if (!recovered) return;
    input.onNetworkRecovery();
    refreshEntry(input.registry.get(input.meshEntryEnvironmentIdAtom));
  });

  let stopEntryConnection: (() => void) | null = null;
  let stopEntrySession: (() => void) | null = null;

  const bindEntry = (entryId: EnvironmentId | null) => {
    stopEntryConnection?.();
    stopEntryConnection = null;
    stopEntrySession?.();
    stopEntrySession = null;
    if (entryId === null) return;

    const stateAtom = input.connectionStateAtom(entryId);
    let previousPhase = AsyncResult.getOrElse(
      input.registry.get(stateAtom),
      () => AVAILABLE_CONNECTION_STATE,
    ).phase;
    stopEntryConnection = input.registry.subscribe(stateAtom, (result) => {
      const nextPhase = AsyncResult.getOrElse(result, () => AVAILABLE_CONNECTION_STATE).phase;
      const reconnected = previousPhase !== "connected" && nextPhase === "connected";
      previousPhase = nextPhase;
      if (!reconnected) return;
      refreshEntry(entryId);
    });

    const generationAtom = input.sessionGenerationAtom(entryId);
    let previousGeneration = input.registry.get(generationAtom);
    stopEntrySession = input.registry.subscribe(generationAtom, (nextGeneration) => {
      const bumped = nextGeneration > previousGeneration;
      previousGeneration = nextGeneration;
      if (!bumped) return;
      refreshEntry(entryId);
    });
  };

  let activeEntryId = input.registry.get(input.meshEntryEnvironmentIdAtom);
  bindEntry(activeEntryId);
  const stopEntry = input.registry.subscribe(input.meshEntryEnvironmentIdAtom, (nextEntryId) => {
    if (nextEntryId === activeEntryId) return;
    activeEntryId = nextEntryId;
    bindEntry(nextEntryId);
  });

  return () => {
    stopEntry();
    stopEntryConnection?.();
    stopEntrySession?.();
    stopNetwork();
    stopSnapshot();
  };
}

const mobileMeshAtoms = createMeshViewStateAtoms({
  catalogValueAtom: environmentCatalog.catalogValueAtom,
  connectionStateAtom: (environmentId) => environmentCatalog.stateAtom(environmentId),
  subscribeView: (target) => meshEnvironment.subscribeView(target),
  viewSnapshot: (target) => meshEnvironment.viewSnapshot(target),
});

export const meshEntryEnvironmentIdAtom = mobileMeshAtoms.meshEntryEnvironmentIdAtom;
export const meshViewSnapshotAtom = mobileMeshAtoms.meshViewSnapshotAtom;
export const meshThreadAliasResolutionAtom = mobileMeshAtoms.meshThreadAliasResolutionAtom;

export function useMeshThreadAliasResolution(): MeshThreadAliasResolution {
  return useAtomValue(meshThreadAliasResolutionAtom);
}

export function readMeshThreadAliasResolution(): MeshThreadAliasResolution {
  return appAtomRegistry.get(meshThreadAliasResolutionAtom);
}

export function resolveWriterThreadRef(
  ref: ScopedThreadRef | null,
  resolution: MeshThreadAliasResolution = readMeshThreadAliasResolution(),
): ScopedThreadRef | null {
  return ref === null ? null : resolution.resolveWriterRef(ref);
}

export function setMeshThreadAliasOverride(input: MeshThreadAliasInput): void {
  appAtomRegistry.set(
    mobileMeshAtoms.aliasOverrideAtom,
    input === null || input === undefined ? null : toMeshThreadAliasResolution(input),
  );
}

export function installMeshViewSync(onNetworkRecovery: () => void): () => void {
  return installMeshViewSyncController({
    registry: appAtomRegistry,
    onNetworkRecovery,
    meshViewSnapshotAtom,
    meshEntryEnvironmentIdAtom,
    networkStatusValueAtom: environmentCatalog.networkStatusValueAtom,
    connectionStateAtom: (environmentId) => environmentCatalog.stateAtom(environmentId),
    sessionGenerationAtom: (environmentId) =>
      environmentSessionGenerationAtom(connectionAtomRuntime, environmentId),
    subscribeView: (target) => meshEnvironment.subscribeView(target),
    viewSnapshot: (target) => meshEnvironment.viewSnapshot(target),
  });
}
