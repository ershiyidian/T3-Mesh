import {
  createClusterThreadAliasIndex,
  threadKey,
  type ClusterThreadAliasIndex,
  type ClusterThreadIdentityEntry,
} from "@t3tools/client-runtime/state/entities";
import { EnvironmentId, ThreadId, type ScopedThreadRef } from "@t3tools/contracts";

type AliasEntry = ClusterThreadIdentityEntry & { readonly writerRef?: ScopedThreadRef };

export interface MeshThreadAliasRecord {
  readonly clusterId: string;
  readonly logicalThreadId: ThreadId;
  readonly originEnvironmentId: EnvironmentId;
  readonly threadId: ThreadId;
}

export interface MeshThreadAliasResolution {
  readonly indexesByClusterId: ReadonlyMap<string, ClusterThreadAliasIndex>;
  readonly resolveWriterRef: (ref: ScopedThreadRef) => ScopedThreadRef | null;
  readonly resolveAlias: (ref: ScopedThreadRef) => ScopedThreadRef | null;
  readonly resolveCanonicalRef: (ref: ScopedThreadRef) => ScopedThreadRef;
  readonly knownLinkRefs: ReadonlyArray<ScopedThreadRef>;
}

export interface MeshThreadAliasResolutionOptions {
  readonly knownEnvironmentIds?: ReadonlySet<EnvironmentId> | undefined;
}

const EMPTY_INDEX_MAP: ReadonlyMap<string, ClusterThreadAliasIndex> = new Map();
const EMPTY_LINK_REFS: ReadonlyArray<ScopedThreadRef> = Object.freeze([]);

export const EMPTY_MESH_THREAD_ALIAS_RESOLUTION: MeshThreadAliasResolution = {
  indexesByClusterId: EMPTY_INDEX_MAP,
  resolveWriterRef: (ref) => ref,
  resolveAlias: () => null,
  resolveCanonicalRef: (ref) => ref,
  knownLinkRefs: EMPTY_LINK_REFS,
};

const RESERVED_TOP_LEVEL_SEGMENTS = new Set([
  "approve-agent",
  "connect",
  "connect-agent",
  "draft",
  "guest",
  "issues",
  "new",
  "pair",
  "projects",
  "pull-requests",
  "settings",
  "threads",
  "usage",
  "welcome",
]);

function readTrimmedString(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : null;
}

function parseScopedThreadRef(value: unknown): ScopedThreadRef | null {
  if (typeof value !== "object" || value === null) return null;
  const record = value as Record<string, unknown>;
  const environmentId = readTrimmedString(record.environmentId);
  const threadId = readTrimmedString(record.threadId);
  if (environmentId === null || threadId === null) return null;
  return {
    environmentId: EnvironmentId.make(environmentId),
    threadId: ThreadId.make(threadId),
  };
}

export function extractMeshThreadAliasEntries(snapshot: unknown): ReadonlyArray<AliasEntry> {
  if (typeof snapshot !== "object" || snapshot === null) return [];
  const rawAliases = (snapshot as Record<string, unknown>).threadAliases;
  if (!Array.isArray(rawAliases) || rawAliases.length === 0) return [];
  const entries: Array<AliasEntry> = [];
  for (const item of rawAliases) {
    if (typeof item !== "object" || item === null) continue;
    const record = item as Record<string, unknown>;
    const clusterId = readTrimmedString(record.clusterId);
    const logicalThreadId = readTrimmedString(record.logicalThreadId);
    if (clusterId === null || logicalThreadId === null) continue;
    const legacyRefs: Array<ScopedThreadRef> = [];
    const originEnvironmentId = readTrimmedString(record.originEnvironmentId);
    const threadId = readTrimmedString(record.threadId);
    if (originEnvironmentId !== null && threadId !== null) {
      legacyRefs.push({
        environmentId: EnvironmentId.make(originEnvironmentId),
        threadId: ThreadId.make(threadId),
      });
    }
    if (Array.isArray(record.legacyRefs)) {
      for (const candidate of record.legacyRefs) {
        const parsed = parseScopedThreadRef(candidate);
        if (parsed !== null) legacyRefs.push(parsed);
      }
    }
    const writerRef = parseScopedThreadRef(record.writerRef);
    entries.push({
      ...(writerRef && { writerRef }),
      clusterId,
      logicalThreadId: ThreadId.make(logicalThreadId),
      ...(legacyRefs.length > 0 ? { legacyRefs } : {}),
    });
  }
  return entries;
}

export function createMeshThreadAliasResolution(
  entries: ReadonlyArray<AliasEntry>,
  options?: MeshThreadAliasResolutionOptions,
): MeshThreadAliasResolution {
  const knownEnvironmentIds = options?.knownEnvironmentIds;
  if (entries.length === 0) {
    if (knownEnvironmentIds === undefined) return EMPTY_MESH_THREAD_ALIAS_RESOLUTION;
    return {
      indexesByClusterId: EMPTY_INDEX_MAP,
      resolveWriterRef: (ref) => (knownEnvironmentIds.has(ref.environmentId) ? ref : null),
      resolveAlias: () => null,
      resolveCanonicalRef: (ref) => ref,
      knownLinkRefs: EMPTY_LINK_REFS,
    };
  }

  const entriesByCluster = new Map<string, Array<AliasEntry>>();
  for (const entry of entries) {
    const existing = entriesByCluster.get(entry.clusterId);
    if (existing !== undefined) {
      existing.push(entry);
    } else {
      entriesByCluster.set(entry.clusterId, [entry]);
    }
  }

  const indexesByClusterId = new Map<string, ClusterThreadAliasIndex>();
  const clustersByLegacyKey = new Map<string, Set<string>>();

  for (const [clusterId, clusterEntries] of entriesByCluster) {
    const logicalIdsByLegacyKey = new Map<string, Set<ThreadId>>();
    for (const entry of clusterEntries) {
      for (const legacyRef of entry.legacyRefs ?? []) {
        const key = threadKey(legacyRef);
        let logicalIds = logicalIdsByLegacyKey.get(key);
        if (logicalIds === undefined) {
          logicalIds = new Set();
          logicalIdsByLegacyKey.set(key, logicalIds);
        }
        logicalIds.add(entry.logicalThreadId);
        let clusters = clustersByLegacyKey.get(key);
        if (clusters === undefined) {
          clusters = new Set();
          clustersByLegacyKey.set(key, clusters);
        }
        clusters.add(clusterId);
      }
    }

    const sanitizedEntries: Array<AliasEntry> = clusterEntries.map((entry) => {
      if (!entry.legacyRefs || entry.legacyRefs.length === 0) {
        return { clusterId: entry.clusterId, logicalThreadId: entry.logicalThreadId };
      }
      const safeLegacyRefs = entry.legacyRefs.filter(
        (legacyRef) => (logicalIdsByLegacyKey.get(threadKey(legacyRef))?.size ?? 0) === 1,
      );
      return {
        clusterId: entry.clusterId,
        logicalThreadId: entry.logicalThreadId,
        ...(safeLegacyRefs.length > 0 ? { legacyRefs: safeLegacyRefs } : {}),
      };
    });

    indexesByClusterId.set(clusterId, createClusterThreadAliasIndex(clusterId, sanitizedEntries));
  }

  const conflictingCrossClusterKeys = new Set<string>();
  for (const [key, clusters] of clustersByLegacyKey) {
    if (clusters.size > 1) {
      conflictingCrossClusterKeys.add(key);
    }
  }

  const resolveAlias = (ref: ScopedThreadRef): ScopedThreadRef | null => {
    const directCluster = indexesByClusterId.get(ref.environmentId);
    if (directCluster !== undefined) {
      const direct = directCluster.resolveScopedRef(ref);
      if (direct !== null) return direct;
    }
    const key = threadKey(ref);
    if (conflictingCrossClusterKeys.has(key)) return null;
    let resolved: ScopedThreadRef | null = null;
    let resolvedKey: string | null = null;
    for (const index of indexesByClusterId.values()) {
      const candidate = index.resolveScopedRef(ref);
      if (candidate === null) continue;
      const candidateKey = threadKey(candidate);
      if (resolvedKey !== null && resolvedKey !== candidateKey) return null;
      resolved = candidate;
      resolvedKey = candidateKey;
    }
    return resolved;
  };

  const writers = new Map<string, ScopedThreadRef | null>();
  for (const entry of entries) {
    const key = threadKey({
      environmentId: EnvironmentId.make(entry.clusterId),
      threadId: entry.logicalThreadId,
    });
    const writer = entry.writerRef ?? (entry.legacyRefs?.length === 1 ? entry.legacyRefs[0] : null);
    const canonical = writer && resolveAlias(writer);
    const previous = writers.get(key);
    writers.set(
      key,
      writer &&
        canonical &&
        threadKey(canonical) === key &&
        (previous === undefined || (previous && threadKey(previous) === threadKey(writer)))
        ? writer
        : null,
    );
  }
  const resolveWriterRef = (ref: ScopedThreadRef) => {
    const canonical = resolveAlias(ref);
    if (canonical) return writers.get(threadKey(canonical)) ?? null;
    if (indexesByClusterId.has(ref.environmentId) || clustersByLegacyKey.has(threadKey(ref))) {
      return null;
    }
    if (knownEnvironmentIds !== undefined && !knownEnvironmentIds.has(ref.environmentId)) {
      return null;
    }
    return ref;
  };

  const knownLinkRefsMap = new Map<string, ScopedThreadRef>();
  for (const index of indexesByClusterId.values()) {
    for (const ref of index.knownLinkRefs()) {
      const key = threadKey(ref);
      if (conflictingCrossClusterKeys.has(key)) continue;
      knownLinkRefsMap.set(key, ref);
    }
  }

  return {
    indexesByClusterId,
    resolveAlias,
    resolveWriterRef,
    resolveCanonicalRef: (ref) => resolveAlias(ref) ?? ref,
    knownLinkRefs: [...knownLinkRefsMap.values()],
  };
}

export function createMeshThreadAliasResolutionFromSnapshot(
  snapshot: unknown,
  options?: MeshThreadAliasResolutionOptions,
): MeshThreadAliasResolution {
  return createMeshThreadAliasResolution(extractMeshThreadAliasEntries(snapshot), options);
}

export function serializeMeshThreadAliasesJson(snapshot: unknown): string | null {
  const entries = extractMeshThreadAliasEntries(snapshot);
  if (entries.length === 0) return null;
  const clusterIds = new Set<string>();
  const threadAliases = entries.map((entry) => {
    clusterIds.add(entry.clusterId);
    return {
      clusterId: entry.clusterId,
      logicalThreadId: entry.logicalThreadId,
      legacyRefs: (entry.legacyRefs ?? []).map((ref) => ({
        environmentId: ref.environmentId,
        threadId: ref.threadId,
      })),
    };
  });
  return JSON.stringify(
    clusterIds.size === 1 ? { clusterId: [...clusterIds][0], threadAliases } : { threadAliases },
  );
}

export function resolveThreadAppPath(
  appPath: string,
  resolution: Pick<MeshThreadAliasResolution, "resolveAlias">,
): string {
  let url: URL;
  try {
    url = new URL(appPath, "https://app.invalid");
  } catch {
    return appPath;
  }
  const prefixedMatch = /^\/threads\/([^/]+)\/([^/]+)\/?$/.exec(url.pathname);
  const hasThreadsPrefix = prefixedMatch !== null;
  const match = prefixedMatch ?? /^\/([^/]+)\/([^/]+)\/?$/.exec(url.pathname);
  if (match === null) return appPath;
  let environmentId: string;
  let threadId: string;
  try {
    environmentId = decodeURIComponent(match[1]!);
    threadId = decodeURIComponent(match[2]!);
  } catch {
    return appPath;
  }
  if (!hasThreadsPrefix && RESERVED_TOP_LEVEL_SEGMENTS.has(environmentId)) return appPath;
  const rawRef: ScopedThreadRef = {
    environmentId: EnvironmentId.make(environmentId),
    threadId: ThreadId.make(threadId),
  };
  const resolved = resolution.resolveAlias(rawRef);
  if (resolved === null) {
    return hasThreadsPrefix
      ? `/${encodeURIComponent(rawRef.environmentId)}/${encodeURIComponent(rawRef.threadId)}${url.search}${url.hash}`
      : appPath;
  }
  if (
    !hasThreadsPrefix &&
    resolved.environmentId === rawRef.environmentId &&
    resolved.threadId === rawRef.threadId
  ) {
    return appPath;
  }
  return `/${encodeURIComponent(resolved.environmentId)}/${encodeURIComponent(resolved.threadId)}${url.search}${url.hash}`;
}
