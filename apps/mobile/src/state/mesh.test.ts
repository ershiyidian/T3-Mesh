import type { NetworkStatus, SupervisorConnectionState } from "@t3tools/client-runtime/connection";
import type { EnvironmentCatalogState } from "@t3tools/client-runtime/state/connections";
import { EnvironmentId, ThreadId, type MeshViewSnapshot } from "@t3tools/contracts";
import { AsyncResult, Atom, AtomRegistry } from "effect/reactivity";
import { describe, expect, it, vi } from "vite-plus/test";

vi.mock(import("../connection/catalog"), () => ({
  environmentCatalog: {
    catalogValueAtom: {} as never,
    networkStatusValueAtom: {} as never,
    stateAtom: () => ({}) as never,
  } as never,
}));
vi.mock(import("../connection/runtime"), () => ({
  connectionAtomRuntime: {} as never,
}));
vi.mock(import("./atom-registry"), () => ({
  appAtomRegistry: {} as never,
}));
vi.mock(import("@t3tools/client-runtime/state/meshNodes"), () => ({
  createMeshNodeEnvironmentAtoms: () => ({
    list: () => ({}) as never,
    viewSnapshot: () => ({}) as never,
    subscribeView: () => ({}) as never,
    providerCatalog: () => ({}) as never,
  }),
}));

import { createMeshViewStateAtoms, installMeshViewSyncController } from "./mesh";

const envA = EnvironmentId.make("env-a");
const envB = EnvironmentId.make("env-b");

function makeCatalog(ids: ReadonlyArray<EnvironmentId>): EnvironmentCatalogState {
  return {
    isReady: true,
    entries: new Map(
      ids.map((environmentId) => [
        environmentId,
        {
          enabled: true,
          target: {
            environmentId,
            label: environmentId,
            enabled: true,
          },
        },
      ]),
    ),
  } as unknown as EnvironmentCatalogState;
}

function makeConnectionState(
  phase: SupervisorConnectionState["phase"],
): AsyncResult.AsyncResult<SupervisorConnectionState> {
  return AsyncResult.success({
    phase,
    generation: 1,
    activeRoute: null,
    lastFailure: null,
    reconnectAttempt: 0,
    nextRetryAtMs: null,
  } as unknown as SupervisorConnectionState);
}

function makeSnapshot(writerEnv: EnvironmentId, writerThread: string): MeshViewSnapshot {
  return {
    revision: 1,
    observedAt: 1000,
    nodes: [],
    unavailableEnvironments: [],
    projects: [],
    threads: [{ environmentId: writerEnv, threadId: ThreadId.make(writerThread) }],
    threadAliases: [
      {
        clusterId: "cluster-1",
        logicalThreadId: ThreadId.make("logical-1"),
        legacyRefs: [
          { environmentId: envA, threadId: ThreadId.make("thread-1") },
          { environmentId: writerEnv, threadId: ThreadId.make(writerThread) },
        ],
        writerRef: { environmentId: writerEnv, threadId: ThreadId.make(writerThread) },
      },
    ],
  };
}

describe("mobile mesh view subscription and network recovery refresh", () => {
  it("subscribes to mesh view snapshots and updates writerRef resolution with snapshot fallback", () => {
    const registry = AtomRegistry.make();
    using _registry = { [Symbol.dispose]: () => registry.dispose() };

    const catalogAtom = Atom.make(makeCatalog([envA, envB]));
    const networkAtom = Atom.make<NetworkStatus>("online");
    const states = new Map<
      EnvironmentId,
      Atom.Writable<AsyncResult.AsyncResult<SupervisorConnectionState>>
    >([
      [envA, Atom.make(makeConnectionState("connected"))],
      [envB, Atom.make(makeConnectionState("available"))],
    ]);
    const generations = new Map<EnvironmentId, Atom.Writable<number>>([
      [envA, Atom.make(1)],
      [envB, Atom.make(0)],
    ]);
    const streamAtom = Atom.make<AsyncResult.AsyncResult<MeshViewSnapshot>>(AsyncResult.initial());
    const queryAtom = Atom.make<AsyncResult.AsyncResult<MeshViewSnapshot>>(
      AsyncResult.success(makeSnapshot(envA, "thread-1")),
    );

    const atoms = createMeshViewStateAtoms({
      catalogValueAtom: catalogAtom,
      connectionStateAtom: (id) => states.get(id)!,
      subscribeView: () => streamAtom,
      viewSnapshot: () => queryAtom,
    });

    const release = registry.mount(atoms.meshThreadAliasResolutionAtom);
    try {
      const canonical = {
        environmentId: EnvironmentId.make("cluster-1"),
        threadId: ThreadId.make("logical-1"),
      };
      expect(registry.get(atoms.meshThreadAliasResolutionAtom).resolveWriterRef(canonical)).toEqual(
        {
          environmentId: envA,
          threadId: ThreadId.make("thread-1"),
        },
      );

      registry.set(streamAtom, AsyncResult.success(makeSnapshot(envB, "thread-2")));
      expect(registry.get(atoms.meshThreadAliasResolutionAtom).resolveWriterRef(canonical)).toEqual(
        {
          environmentId: envB,
          threadId: ThreadId.make("thread-2"),
        },
      );
    } finally {
      release();
    }

    expect(registry.get(networkAtom)).toBe("online");
    expect(registry.get(generations.get(envA)!)).toBe(1);
  });

  it("refreshes mesh view snapshot and stream on network recovery and session reconnect", () => {
    const registry = AtomRegistry.make();
    using _registry = { [Symbol.dispose]: () => registry.dispose() };

    const catalogAtom = Atom.make(makeCatalog([envA, envB]));
    const networkAtom = Atom.make<NetworkStatus>("online");
    const states = new Map<
      EnvironmentId,
      Atom.Writable<AsyncResult.AsyncResult<SupervisorConnectionState>>
    >([
      [envA, Atom.make(makeConnectionState("connected"))],
      [envB, Atom.make(makeConnectionState("available"))],
    ]);
    const generations = new Map<EnvironmentId, Atom.Writable<number>>([
      [envA, Atom.make(1)],
      [envB, Atom.make(0)],
    ]);
    const streamAtom = Atom.make<AsyncResult.AsyncResult<MeshViewSnapshot>>(
      AsyncResult.success(makeSnapshot(envA, "thread-1")),
    );
    const queryAtom = Atom.make<AsyncResult.AsyncResult<MeshViewSnapshot>>(
      AsyncResult.success(makeSnapshot(envA, "thread-1")),
    );

    const atoms = createMeshViewStateAtoms({
      catalogValueAtom: catalogAtom,
      connectionStateAtom: (id) => states.get(id)!,
      subscribeView: () => streamAtom,
      viewSnapshot: () => queryAtom,
    });

    const refreshSpy = vi.spyOn(registry, "refresh");
    const onNetworkRecovery = vi.fn();
    const dispose = installMeshViewSyncController({
      onNetworkRecovery,
      registry,
      meshViewSnapshotAtom: atoms.meshViewSnapshotAtom,
      meshEntryEnvironmentIdAtom: atoms.meshEntryEnvironmentIdAtom,
      networkStatusValueAtom: networkAtom,
      connectionStateAtom: (id) => states.get(id)!,
      sessionGenerationAtom: (id) => generations.get(id)!,
      subscribeView: () => streamAtom,
      viewSnapshot: () => queryAtom,
    });

    try {
      expect(refreshSpy).not.toHaveBeenCalled();

      registry.set(networkAtom, "offline");
      expect(refreshSpy).not.toHaveBeenCalled();

      registry.set(networkAtom, "online");
      expect(onNetworkRecovery).toHaveBeenCalledTimes(1);
      expect(refreshSpy).toHaveBeenCalledWith(queryAtom);
      expect(refreshSpy).toHaveBeenCalledWith(streamAtom);

      refreshSpy.mockClear();
      registry.set(generations.get(envA)!, 2);
      expect(onNetworkRecovery).toHaveBeenCalledTimes(1);
      expect(refreshSpy).toHaveBeenCalledWith(queryAtom);
      expect(refreshSpy).toHaveBeenCalledWith(streamAtom);

      refreshSpy.mockClear();
      registry.set(states.get(envA)!, makeConnectionState("offline"));
      expect(refreshSpy).not.toHaveBeenCalled();
      registry.set(states.get(envA)!, makeConnectionState("connected"));
      expect(onNetworkRecovery).toHaveBeenCalledTimes(1);
      expect(refreshSpy).toHaveBeenCalledWith(queryAtom);
      expect(refreshSpy).toHaveBeenCalledWith(streamAtom);
    } finally {
      dispose();
    }

    refreshSpy.mockClear();
    registry.set(networkAtom, "offline");
    registry.set(networkAtom, "online");
    expect(refreshSpy).not.toHaveBeenCalled();
    expect(onNetworkRecovery).toHaveBeenCalledTimes(1);
  });
});
