import {
  EnvironmentId,
  ProjectId,
  ThreadId,
  type ScopedProjectRef,
  type ScopedThreadRef,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";

export class InvalidScopedProjectKeyError extends Schema.TaggedError<InvalidScopedProjectKeyError>()(
  "InvalidScopedProjectKeyError",
  {
    key: Schema.String,
  },
) {
  override get message(): string {
    return `Invalid scoped project atom key: ${JSON.stringify(this.key)}.`;
  }
}

export class InvalidScopedThreadKeyError extends Schema.TaggedError<InvalidScopedThreadKeyError>()(
  "InvalidScopedThreadKeyError",
  {
    key: Schema.String,
  },
) {
  override get message(): string {
    return `Invalid scoped thread atom key: ${JSON.stringify(this.key)}.`;
  }
}

export class InvalidScopedProjectRefCollectionKeyError extends Schema.TaggedError<InvalidScopedProjectRefCollectionKeyError>()(
  "InvalidScopedProjectRefCollectionKeyError",
  {
    key: Schema.String,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Invalid scoped project reference collection atom key: ${JSON.stringify(this.key)}.`;
  }
}

const decodeProjectRefCollectionKey = Schema.decodeUnknownSync(
  Schema.Array(Schema.Tuple([Schema.String, Schema.String])),
);

export function projectKey(ref: ScopedProjectRef): string {
  return `${ref.environmentId}\u0000${ref.projectId}`;
}

export function threadKey(ref: ScopedThreadRef): string {
  return `${ref.environmentId}\u0000${ref.threadId}`;
}

export function projectRefCollectionKey(refs: ReadonlyArray<ScopedProjectRef>): string {
  return JSON.stringify(refs.map((ref) => [ref.environmentId, ref.projectId]));
}

export function parseProjectKey(key: string): ScopedProjectRef {
  const separator = key.indexOf("\u0000");
  if (separator < 0) {
    throw new InvalidScopedProjectKeyError({ key });
  }
  return {
    environmentId: EnvironmentId.make(key.slice(0, separator)),
    projectId: ProjectId.make(key.slice(separator + 1)),
  };
}

export function parseProjectRefCollectionKey(key: string): ReadonlyArray<ScopedProjectRef> {
  let entries: ReadonlyArray<readonly [string, string]>;
  try {
    entries = decodeProjectRefCollectionKey(JSON.parse(key));
  } catch (cause) {
    throw new InvalidScopedProjectRefCollectionKeyError({ key, cause });
  }
  return entries.map(([environmentId, projectId]) => ({
    environmentId: EnvironmentId.make(environmentId),
    projectId: ProjectId.make(projectId),
  }));
}

export function parseThreadKey(key: string): ScopedThreadRef {
  const separator = key.indexOf("\u0000");
  if (separator < 0) {
    throw new InvalidScopedThreadKeyError({ key });
  }
  return {
    environmentId: EnvironmentId.make(key.slice(0, separator)),
    threadId: ThreadId.make(key.slice(separator + 1)),
  };
}

export function projectRefsEqual(
  left: ReadonlyArray<ScopedProjectRef>,
  right: ReadonlyArray<ScopedProjectRef>,
): boolean {
  return (
    left.length === right.length &&
    left.every(
      (ref, index) =>
        ref.environmentId === right[index]?.environmentId &&
        ref.projectId === right[index]?.projectId,
    )
  );
}

export function threadRefsEqual(
  left: ReadonlyArray<ScopedThreadRef>,
  right: ReadonlyArray<ScopedThreadRef>,
): boolean {
  return (
    left.length === right.length &&
    left.every(
      (ref, index) =>
        ref.environmentId === right[index]?.environmentId &&
        ref.threadId === right[index]?.threadId,
    )
  );
}

export function arrayElementsEqual<A>(left: ReadonlyArray<A>, right: ReadonlyArray<A>): boolean {
  return left.length === right.length && left.every((value, index) => value === right[index]);
}

export interface ClusterLogicalThreadRef {
  readonly clusterId: string;
  readonly logicalThreadId: ThreadId;
}

export interface ClusterThreadIdentityEntry {
  readonly clusterId: string;
  readonly logicalThreadId: ThreadId;
  readonly legacyRefs?: ReadonlyArray<ScopedThreadRef>;
}

export class ClusterThreadAliasConflictError extends Schema.TaggedError<ClusterThreadAliasConflictError>()(
  "ClusterThreadAliasConflictError",
  {
    clusterId: Schema.String,
    legacyKey: Schema.String,
    existingLogicalThreadId: Schema.String,
    conflictingLogicalThreadId: Schema.String,
  },
) {
  override get message(): string {
    return `Conflicting legacy thread alias ${JSON.stringify(this.legacyKey)} in cluster ${JSON.stringify(this.clusterId)}: ${this.existingLogicalThreadId} vs ${this.conflictingLogicalThreadId}.`;
  }
}

export interface ClusterThreadAliasIndex {
  readonly clusterId: string;
  readonly resolveLogicalRef: (ref: ScopedThreadRef) => ClusterLogicalThreadRef | null;
  readonly resolveScopedRef: (ref: ScopedThreadRef) => ScopedThreadRef | null;
  readonly legacyRefsFor: (logicalThreadId: ThreadId) => ReadonlyArray<ScopedThreadRef>;
  readonly canonicalRefs: () => ReadonlyArray<ClusterLogicalThreadRef>;
  readonly knownLinkRefs: () => ReadonlyArray<ScopedThreadRef>;
  readonly hasLogicalThread: (logicalThreadId: ThreadId) => boolean;
}

export function clusterLogicalEnvironmentId(clusterId: string): EnvironmentId {
  return EnvironmentId.make(clusterId);
}

export function toScopedClusterThreadRef(ref: ClusterLogicalThreadRef): ScopedThreadRef {
  return {
    environmentId: clusterLogicalEnvironmentId(ref.clusterId),
    threadId: ref.logicalThreadId,
  };
}

export function clusterThreadKey(ref: ClusterLogicalThreadRef): string {
  return threadKey(toScopedClusterThreadRef(ref));
}

export function parseClusterThreadKey(key: string): ClusterLogicalThreadRef {
  const ref = parseThreadKey(key);
  return {
    clusterId: ref.environmentId,
    logicalThreadId: ref.threadId,
  };
}

export function clusterThreadRefsEqual(
  left: ReadonlyArray<ClusterLogicalThreadRef>,
  right: ReadonlyArray<ClusterLogicalThreadRef>,
): boolean {
  return (
    left.length === right.length &&
    left.every(
      (ref, index) =>
        ref.clusterId === right[index]?.clusterId &&
        ref.logicalThreadId === right[index]?.logicalThreadId,
    )
  );
}

export function createClusterThreadAliasIndex(
  clusterId: string,
  entries: ReadonlyArray<ClusterThreadIdentityEntry>,
): ClusterThreadAliasIndex {
  const canonicalByLogicalId = new Map<ThreadId, ClusterLogicalThreadRef>();
  const byLegacyKey = new Map<string, ClusterLogicalThreadRef>();
  const legacyByLogicalId = new Map<ThreadId, Array<ScopedThreadRef>>();
  const legacyKeySetByLogicalId = new Map<ThreadId, Set<string>>();

  for (const entry of entries) {
    if (entry.clusterId !== clusterId) continue;
    let canonical = canonicalByLogicalId.get(entry.logicalThreadId);
    if (canonical === undefined) {
      canonical = {
        clusterId,
        logicalThreadId: entry.logicalThreadId,
      };
      canonicalByLogicalId.set(entry.logicalThreadId, canonical);
    }
    let legacyList = legacyByLogicalId.get(entry.logicalThreadId);
    let legacyKeys = legacyKeySetByLogicalId.get(entry.logicalThreadId);
    if (legacyList === undefined || legacyKeys === undefined) {
      legacyList = [];
      legacyKeys = new Set();
      legacyByLogicalId.set(entry.logicalThreadId, legacyList);
      legacyKeySetByLogicalId.set(entry.logicalThreadId, legacyKeys);
    }
    for (const legacyRef of entry.legacyRefs ?? []) {
      const key = threadKey(legacyRef);
      const existing = byLegacyKey.get(key);
      if (existing !== undefined && existing.logicalThreadId !== canonical.logicalThreadId) {
        throw new ClusterThreadAliasConflictError({
          clusterId,
          legacyKey: key,
          existingLogicalThreadId: existing.logicalThreadId,
          conflictingLogicalThreadId: canonical.logicalThreadId,
        });
      }
      byLegacyKey.set(key, canonical);
      if (!legacyKeys.has(key)) {
        legacyKeys.add(key);
        legacyList.push(legacyRef);
      }
    }
  }

  const resolveLogicalRef = (ref: ScopedThreadRef): ClusterLogicalThreadRef | null => {
    if (ref.environmentId === clusterId) {
      const direct = canonicalByLogicalId.get(ref.threadId);
      if (direct !== undefined) return direct;
    }
    return byLegacyKey.get(threadKey(ref)) ?? null;
  };

  const resolveScopedRef = (ref: ScopedThreadRef): ScopedThreadRef | null => {
    const resolved = resolveLogicalRef(ref);
    return resolved === null ? null : toScopedClusterThreadRef(resolved);
  };

  const knownLinkRefs = (): ReadonlyArray<ScopedThreadRef> => {
    const refs = new Map<string, ScopedThreadRef>();
    for (const canonical of canonicalByLogicalId.values()) {
      const scoped = toScopedClusterThreadRef(canonical);
      refs.set(threadKey(scoped), scoped);
    }
    for (const legacyList of legacyByLogicalId.values()) {
      for (const legacyRef of legacyList) {
        refs.set(threadKey(legacyRef), legacyRef);
      }
    }
    return [...refs.values()];
  };

  return {
    clusterId,
    resolveLogicalRef,
    resolveScopedRef,
    legacyRefsFor: (logicalThreadId) => legacyByLogicalId.get(logicalThreadId) ?? [],
    canonicalRefs: () => [...canonicalByLogicalId.values()],
    knownLinkRefs,
    hasLogicalThread: (logicalThreadId) => canonicalByLogicalId.has(logicalThreadId),
  };
}

export function resolveThreadRef(
  ref: ScopedThreadRef,
  index?: ClusterThreadAliasIndex,
): ScopedThreadRef {
  if (index === undefined) return ref;
  return index.resolveScopedRef(ref) ?? ref;
}

function allocateDistinctLogicalThreadId(
  legacyRef: ScopedThreadRef,
  usedLogicalIds: ReadonlySet<string>,
): ThreadId {
  if (!usedLogicalIds.has(legacyRef.threadId)) {
    return legacyRef.threadId;
  }
  const base = `${legacyRef.environmentId}:${legacyRef.threadId}`;
  if (!usedLogicalIds.has(base)) {
    return ThreadId.make(base);
  }
  let suffix = 2;
  while (usedLogicalIds.has(`${base}:${suffix}`)) {
    suffix += 1;
  }
  return ThreadId.make(`${base}:${suffix}`);
}

export function allocateLegacyClusterThreadEntries(
  clusterId: string,
  legacyRefs: ReadonlyArray<ScopedThreadRef>,
  existingEntries: ReadonlyArray<ClusterThreadIdentityEntry> = [],
): ReadonlyArray<ClusterThreadIdentityEntry> {
  const entries: Array<ClusterThreadIdentityEntry> = [];
  const usedLogicalIds = new Set<string>();
  const mappedLegacyKeys = new Set<string>();

  for (const entry of existingEntries) {
    if (entry.clusterId !== clusterId) continue;
    entries.push(entry);
    usedLogicalIds.add(entry.logicalThreadId);
    for (const legacyRef of entry.legacyRefs ?? []) {
      mappedLegacyKeys.add(threadKey(legacyRef));
    }
  }

  for (const legacyRef of legacyRefs) {
    if (legacyRef.environmentId === clusterId) {
      if (!usedLogicalIds.has(legacyRef.threadId)) {
        usedLogicalIds.add(legacyRef.threadId);
        entries.push({
          clusterId,
          logicalThreadId: legacyRef.threadId,
          legacyRefs: [],
        });
      }
      continue;
    }
    const key = threadKey(legacyRef);
    if (mappedLegacyKeys.has(key)) continue;
    const logicalThreadId = allocateDistinctLogicalThreadId(legacyRef, usedLogicalIds);
    usedLogicalIds.add(logicalThreadId);
    mappedLegacyKeys.add(key);
    entries.push({
      clusterId,
      logicalThreadId,
      legacyRefs: [legacyRef],
    });
  }

  return entries;
}
