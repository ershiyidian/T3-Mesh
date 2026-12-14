import type {
  EnvironmentId,
  MeshThreadAlias,
  MeshViewDelta,
  MeshViewSnapshot,
  OrchestrationV2ShellSnapshot,
  ScopedThreadRef,
  ThreadId,
} from "@t3tools/contracts";

import { deriveLegacyLogicalThreadId } from "./MeshHomeQaArchive.ts";

export interface OwnedShellSnapshot {
  readonly environmentId: EnvironmentId;
  readonly snapshot: OrchestrationV2ShellSnapshot;
}

export interface MeshShellThreadAliasInput {
  readonly clusterId?: string;
  readonly logicalThreadId: ThreadId;
  readonly legacyRefs: ReadonlyArray<ScopedThreadRef>;
  readonly writerRef?: ScopedThreadRef | null;
  readonly writerGeneration?: number;
  readonly conflicted?: boolean;
}

function scopedRefKey(ref: ScopedThreadRef): string {
  return `${ref.environmentId}\u0000${ref.threadId}`;
}

function sameScopedRef(a: ScopedThreadRef, b: ScopedThreadRef): boolean {
  return a.environmentId === b.environmentId && a.threadId === b.threadId;
}

function sortScopedRefs(refs: Iterable<ScopedThreadRef>): Array<ScopedThreadRef> {
  return [...refs].sort(
    (a, b) =>
      a.environmentId.localeCompare(b.environmentId) || a.threadId.localeCompare(b.threadId),
  );
}

function buildMeshThreadAliases(
  clusterId: string,
  threads: ReadonlyArray<ScopedThreadRef>,
  aliasInputs: ReadonlyArray<MeshShellThreadAliasInput>,
): Array<MeshThreadAlias> {
  interface AliasGroup {
    readonly logicalThreadId: ThreadId;
    readonly legacyRefsByKey: Map<string, ScopedThreadRef>;
    writerRef: ScopedThreadRef | null;
    writerGeneration: number;
    hasWriter: boolean;
    conflicted: boolean;
  }

  const groupsByLogicalId = new Map<ThreadId, AliasGroup>();
  for (const input of aliasInputs) {
    if (input.clusterId !== undefined && input.clusterId !== clusterId) {
      continue;
    }
    let group = groupsByLogicalId.get(input.logicalThreadId);
    if (group === undefined) {
      group = {
        logicalThreadId: input.logicalThreadId,
        legacyRefsByKey: new Map(),
        writerRef: null,
        writerGeneration: -1,
        hasWriter: false,
        conflicted: false,
      };
      groupsByLogicalId.set(input.logicalThreadId, group);
    }
    for (const ref of input.legacyRefs) {
      group.legacyRefsByKey.set(scopedRefKey(ref), ref);
    }
    const incomingWriter = input.writerRef ?? null;
    if (incomingWriter !== null) {
      group.legacyRefsByKey.set(scopedRefKey(incomingWriter), incomingWriter);
    }
    if (input.conflicted === true) {
      group.conflicted = true;
      group.writerRef = null;
      group.hasWriter = true;
      continue;
    }
    const incomingGeneration = input.writerGeneration ?? 0;
    if (!group.hasWriter) {
      group.writerRef = incomingWriter;
      group.writerGeneration = incomingGeneration;
      group.hasWriter = true;
      continue;
    }
    if (group.conflicted) {
      continue;
    }
    if (incomingGeneration > group.writerGeneration) {
      group.writerRef = incomingWriter;
      group.writerGeneration = incomingGeneration;
    } else if (incomingGeneration === group.writerGeneration) {
      if (
        incomingWriter === null ||
        group.writerRef === null ||
        !sameScopedRef(group.writerRef, incomingWriter)
      ) {
        group.conflicted = true;
        group.writerRef = null;
      }
    }
  }

  const logicalIdsByLegacyKey = new Map<string, Set<ThreadId>>();
  for (const group of groupsByLogicalId.values()) {
    for (const key of group.legacyRefsByKey.keys()) {
      let ids = logicalIdsByLegacyKey.get(key);
      if (ids === undefined) {
        ids = new Set();
        logicalIdsByLegacyKey.set(key, ids);
      }
      ids.add(group.logicalThreadId);
    }
  }

  const conflictedLegacyKeys = new Set<string>();
  for (const [key, ids] of logicalIdsByLegacyKey) {
    if (ids.size > 1) {
      conflictedLegacyKeys.add(key);
    }
  }

  const aliases: Array<MeshThreadAlias> = [];
  const coveredLegacyKeys = new Set<string>();
  const emittedLogicalIds = new Set<ThreadId>();

  for (const group of groupsByLogicalId.values()) {
    for (const key of group.legacyRefsByKey.keys()) {
      coveredLegacyKeys.add(key);
    }
    emittedLogicalIds.add(group.logicalThreadId);
    const legacyRefs = sortScopedRefs(group.legacyRefsByKey.values());
    const safeWriterRef =
      !group.conflicted &&
      group.writerRef !== null &&
      !conflictedLegacyKeys.has(scopedRefKey(group.writerRef))
        ? group.writerRef
        : undefined;
    aliases.push({
      clusterId,
      logicalThreadId: group.logicalThreadId,
      legacyRefs,
      ...(safeWriterRef !== undefined ? { writerRef: safeWriterRef } : {}),
    });
  }

  for (const ref of threads) {
    const key = scopedRefKey(ref);
    if (coveredLegacyKeys.has(key)) {
      continue;
    }
    const logicalThreadId = deriveLegacyLogicalThreadId(ref.environmentId, ref.threadId);
    if (emittedLogicalIds.has(logicalThreadId)) {
      continue;
    }
    coveredLegacyKeys.add(key);
    emittedLogicalIds.add(logicalThreadId);
    aliases.push({
      clusterId,
      logicalThreadId,
      legacyRefs: [ref],
      writerRef: ref,
    });
  }

  return aliases.sort((a, b) => a.logicalThreadId.localeCompare(b.logicalThreadId));
}

/**
 * Computes a deterministic, non-negative 32-bit FNV-1a revision digest over the canonical
 * sorted node sequences and unavailable environment list so distinct topologies/states
 * (e.g. A:5+B:5 vs A:10+B:offline, or unavailable-only changes) never collide.
 */
function computeMeshViewRevision(input: {
  readonly clusterId?: string;
  readonly nodes: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly snapshotSequence: number;
  }>;
  readonly unavailableEnvironments: ReadonlyArray<EnvironmentId>;
  readonly threadAliases?: ReadonlyArray<MeshThreadAlias>;
}): number {
  const canonical = JSON.stringify({
    clusterId: input.clusterId,
    nodes: input.nodes.map((node) => [node.environmentId, node.snapshotSequence]),
    unavailable: input.unavailableEnvironments,
    ...(input.threadAliases !== undefined
      ? {
          threadAliases: input.threadAliases.map((alias) => [
            alias.logicalThreadId,
            alias.legacyRefs.map((ref) => [ref.environmentId, ref.threadId]),
            alias.writerRef ? [alias.writerRef.environmentId, alias.writerRef.threadId] : null,
          ]),
        }
      : {}),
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
  clusterId?: string,
  threadAliasRecords: ReadonlyArray<MeshShellThreadAliasInput> = [],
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
  const threadAliases = clusterId
    ? buildMeshThreadAliases(clusterId, threads, threadAliasRecords)
    : undefined;
  const revision = computeMeshViewRevision({
    ...(clusterId && { clusterId }),
    nodes,
    unavailableEnvironments: normalizedUnavailable,
    ...(threadAliases !== undefined ? { threadAliases } : {}),
  });
  return {
    revision,
    ...(threadAliases !== undefined ? { threadAliases } : {}),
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
