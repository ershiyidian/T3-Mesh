import type {
  EnvironmentId,
  MeshViewDelta,
  MeshViewSnapshot,
  OrchestrationV2ShellSnapshot,
} from "@t3tools/contracts";

export interface OwnedShellSnapshot {
  readonly environmentId: EnvironmentId;
  readonly snapshot: OrchestrationV2ShellSnapshot;
}

/**
 * Computes a deterministic, non-negative 32-bit FNV-1a revision digest over the canonical
 * sorted node sequences and unavailable environment list so distinct topologies/states
 * (e.g. A:5+B:5 vs A:10+B:offline, or unavailable-only changes) never collide.
 */
function computeMeshViewRevision(input: {
  readonly nodes: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly snapshotSequence: number;
  }>;
  readonly unavailableEnvironments: ReadonlyArray<EnvironmentId>;
}): number {
  const canonical = JSON.stringify({
    nodes: input.nodes.map((node) => [node.environmentId, node.snapshotSequence]),
    unavailable: input.unavailableEnvironments,
  });
  let hash = 0x811c9dc5;
  for (let index = 0; index < canonical.length; index += 1) {
    hash ^= canonical.charCodeAt(index);
    hash = Math.imul(hash, 0x01000193);
  }
  return hash >>> 0;
}

export function mergeMeshShellSnapshots(
  sources: ReadonlyArray<OwnedShellSnapshot>,
  observedAt: number,
  unavailableEnvironments: ReadonlyArray<EnvironmentId> = [],
  offlineCachedSnapshots: ReadonlyArray<OwnedShellSnapshot> = [],
): MeshViewSnapshot {
  const byOwner = new Map<EnvironmentId, OwnedShellSnapshot>();
  for (const source of sources) {
    const previous = byOwner.get(source.environmentId);
    if (
      previous !== undefined &&
      previous.snapshot.snapshotSequence !== source.snapshot.snapshotSequence
    ) {
      throw new Error(`Conflicting shell snapshots for owner ${source.environmentId}`);
    }
    byOwner.set(source.environmentId, source);
  }
  const unavailable = new Set(unavailableEnvironments);
  for (const source of offlineCachedSnapshots) {
    if (!byOwner.has(source.environmentId)) {
      byOwner.set(source.environmentId, source);
      unavailable.add(source.environmentId);
    }
  }

  const nodes = [...byOwner.values()]
    .sort((a, b) => a.environmentId.localeCompare(b.environmentId))
    .map(({ environmentId, snapshot }) => ({
      environmentId,
      snapshotSequence: snapshot.snapshotSequence,
      snapshot,
    }));
  const projects = nodes.flatMap(({ environmentId, snapshot }) =>
    snapshot.projects.map((project) => ({ environmentId, projectId: project.id })),
  );
  const threads = nodes.flatMap(({ environmentId, snapshot }) =>
    [...snapshot.threads, ...snapshot.archivedThreads].map((thread) => ({
      environmentId,
      threadId: thread.id,
    })),
  );
  const normalizedUnavailable = [...unavailable].sort();
  const revision = computeMeshViewRevision({
    nodes,
    unavailableEnvironments: normalizedUnavailable,
  });
  return {
    revision,
    observedAt,
    nodes,
    unavailableEnvironments: normalizedUnavailable,
    projects,
    threads,
  };
}

export function diffMeshShellSnapshots(
  previous: MeshViewSnapshot,
  next: MeshViewSnapshot,
): MeshViewDelta {
  const previousByOwner = new Map(previous.nodes.map((node) => [node.environmentId, node]));
  const nextByOwner = new Map(next.nodes.map((node) => [node.environmentId, node]));
  return {
    baseRevision: previous.revision,
    revision: next.revision,
    upsertedNodes: next.nodes.filter((node) => {
      const prior = previousByOwner.get(node.environmentId);
      return prior === undefined || prior.snapshotSequence !== node.snapshotSequence;
    }),
    removedEnvironments: previous.nodes
      .filter((node) => !nextByOwner.has(node.environmentId))
      .map((node) => node.environmentId),
    unavailableEnvironments: next.unavailableEnvironments,
  };
}
