// @effect-diagnostics nodeBuiltinImport:off globalDate:off
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import {
  EnvironmentId,
  ExecutionEnvironmentDescriptor,
  type ClusterRevocationList,
  type PeerLink,
  type PeerLinkSummary,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type { ClusterRoster } from "./ClusterRoster.ts";
import {
  DEFAULT_CLUSTER_ID,
  getClusterTrustState,
  listKnownClusterNodeAnnouncements,
  verifyRevocationList,
  type ClusterNodeEndpointAnnouncement,
} from "./ClusterTrust.ts";

export type KnownNodeAddressSource =
  | "cluster-announcement"
  | "peer-link"
  | "roster-beacon"
  | "direct-contact";

export interface PersistedKnownNodeEntry {
  readonly environmentId: EnvironmentId;
  readonly clusterId: string;
  readonly label: string;
  readonly endpoints: ReadonlyArray<string>;
  readonly updatedAt: number;
  readonly lastVerifiedAt?: number;
  readonly descriptor?: ExecutionEnvironmentDescriptor;
  readonly source: KnownNodeAddressSource;
}

export interface PersistedKnownNodeStoreFile {
  readonly version: 1;
  readonly clusterId: string;
  readonly nodes: ReadonlyArray<PersistedKnownNodeEntry>;
}

export type DirectEndpointResolution =
  | {
      readonly status: "ok";
      readonly endpoints: ReadonlyArray<string>;
      readonly entry?: PersistedKnownNodeEntry;
    }
  | {
      readonly status: "revoked";
      readonly reason: "revoked";
    }
  | {
      readonly status: "not_found";
      readonly reason: "no_known_endpoints";
    };

const KNOWN_NODES_FILENAME = "mesh-known-nodes.json";
const MAX_ENDPOINTS_PER_NODE = 8;
const VALID_SOURCES = new Set<KnownNodeAddressSource>([
  "cluster-announcement",
  "peer-link",
  "roster-beacon",
  "direct-contact",
]);

const decodeEnvironmentDescriptor = Schema.decodeUnknownOption(ExecutionEnvironmentDescriptor);
let tempFileCounter = 0;

interface TrustGuard {
  readonly clusterId: string;
  readonly selfEnvironmentId: EnvironmentId | null;
  readonly caPublicKeyPem: string | null;
  readonly revokedEnvironmentIds: ReadonlySet<EnvironmentId>;
}

interface RawTrustFileSubset {
  readonly clusterId?: unknown;
  readonly selfEnvironmentId?: unknown;
  readonly caPublicKeyPem?: unknown;
  readonly crl?: unknown;
}

function isRevocationListShape(value: unknown): value is ClusterRevocationList {
  if (value === null || typeof value !== "object") return false;
  const record = value as Record<string, unknown>;
  if (typeof record.signature !== "string") return false;
  const payload = record.payload as Record<string, unknown> | undefined;
  return (
    payload !== undefined &&
    payload !== null &&
    typeof payload === "object" &&
    payload.version === 1 &&
    typeof payload.clusterId === "string" &&
    typeof payload.clusterEpoch === "number" &&
    Array.isArray(payload.revokedEnvironmentIds) &&
    typeof payload.issuedAt === "number"
  );
}

function readDiskTrustSubset(stateDir: string): RawTrustFileSubset | null {
  try {
    const filePath = NodePath.join(stateDir, "cluster-trust.json");
    if (!NodeFS.existsSync(filePath)) return null;
    const parsed = JSON.parse(NodeFS.readFileSync(filePath, "utf8")) as unknown;
    return parsed !== null && typeof parsed === "object" ? (parsed as RawTrustFileSubset) : null;
  } catch {
    return null;
  }
}

function readEnvironmentIdFile(stateDir: string): EnvironmentId | null {
  try {
    const filePath = NodePath.join(stateDir, "environment-id");
    if (!NodeFS.existsSync(filePath)) return null;
    const raw = NodeFS.readFileSync(filePath, "utf8").trim();
    return raw.length > 0 ? EnvironmentId.make(raw) : null;
  } catch {
    return null;
  }
}

function addVerifiedRevocations(
  target: Set<EnvironmentId>,
  crl: ClusterRevocationList | null | undefined,
  clusterId: string,
  caPublicKeyPem: string | null,
): void {
  if (!crl) return;
  if (crl.payload.clusterId !== clusterId) return;
  if (caPublicKeyPem !== null && !verifyRevocationList(caPublicKeyPem, clusterId, crl)) {
    return;
  }
  for (const id of crl.payload.revokedEnvironmentIds) {
    if (typeof id === "string" && id.trim().length > 0) {
      target.add(EnvironmentId.make(id.trim()));
    }
  }
}

export function readKnownNodeTrustGuard(
  stateDir: string,
  extraCrl?: ClusterRevocationList | null,
): TrustGuard {
  const resolvedDir = NodePath.resolve(stateDir);
  const runtimeState = getClusterTrustState(resolvedDir);
  const diskSubset = runtimeState === null ? readDiskTrustSubset(resolvedDir) : null;

  const clusterId =
    runtimeState?.clusterId ??
    (typeof diskSubset?.clusterId === "string" && diskSubset.clusterId.trim().length > 0
      ? diskSubset.clusterId
      : DEFAULT_CLUSTER_ID);
  const selfEnvironmentId =
    runtimeState?.selfEnvironmentId ??
    (typeof diskSubset?.selfEnvironmentId === "string" &&
    diskSubset.selfEnvironmentId.trim().length > 0
      ? EnvironmentId.make(diskSubset.selfEnvironmentId)
      : readEnvironmentIdFile(resolvedDir));
  const caPublicKeyPem =
    runtimeState?.caPublicKeyPem ??
    (typeof diskSubset?.caPublicKeyPem === "string" ? diskSubset.caPublicKeyPem : null);

  const revoked = new Set<EnvironmentId>();
  const primaryCrl =
    runtimeState?.crl ?? (isRevocationListShape(diskSubset?.crl) ? diskSubset.crl : null);
  addVerifiedRevocations(revoked, primaryCrl, clusterId, caPublicKeyPem);
  addVerifiedRevocations(revoked, extraCrl, clusterId, caPublicKeyPem);

  return {
    clusterId,
    selfEnvironmentId,
    caPublicKeyPem,
    revokedEnvironmentIds: revoked,
  };
}

export function normalizeDirectKnownEndpoint(raw: string): string | null {
  const trimmed = raw.trim();
  if (trimmed.length === 0) return null;
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return null;
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return null;
  if (parsed.username !== "" || parsed.password !== "") return null;
  if (parsed.hostname.length === 0) return null;
  if (parsed.pathname.includes("/api/mesh/nats-proxy/")) return null;
  if (
    parsed.protocol === "http:" &&
    (parsed.hostname === "127.0.0.1" || parsed.hostname === "localhost") &&
    parsed.port === "1"
  ) {
    return null;
  }
  const cleanPath = parsed.pathname.replace(/\/+$/, "");
  return cleanPath.length === 0 ? parsed.origin : `${parsed.origin}${cleanPath}`;
}

function dedupeEndpoints(
  candidates: ReadonlyArray<string>,
  limit = MAX_ENDPOINTS_PER_NODE,
): ReadonlyArray<string> {
  const seen = new Set<string>();
  const out: Array<string> = [];
  for (const raw of candidates) {
    const normalized = normalizeDirectKnownEndpoint(raw);
    if (normalized === null || seen.has(normalized)) continue;
    seen.add(normalized);
    out.push(normalized);
    if (out.length >= limit) break;
  }
  return out;
}

function pickBestLabel(
  environmentId: EnvironmentId,
  incoming: string | undefined,
  existing: string | undefined,
): string {
  const cleanIncoming = incoming?.trim();
  if (cleanIncoming && cleanIncoming !== environmentId) return cleanIncoming;
  const cleanExisting = existing?.trim();
  if (cleanExisting && cleanExisting !== environmentId) return cleanExisting;
  return cleanIncoming || cleanExisting || environmentId;
}

function sanitizeDescriptor(
  environmentId: EnvironmentId,
  raw: unknown,
): ExecutionEnvironmentDescriptor | undefined {
  if (raw === undefined || raw === null) return undefined;
  const decoded = decodeEnvironmentDescriptor(raw);
  if (Option.isNone(decoded)) return undefined;
  if (decoded.value.environmentId !== environmentId) return undefined;
  return decoded.value;
}

function storeFilePath(stateDir: string): string {
  return NodePath.join(NodePath.resolve(stateDir), KNOWN_NODES_FILENAME);
}

const runtimeStores = new WeakMap<
  NonNullable<ReturnType<typeof getClusterTrustState>>,
  PersistedKnownNodeStoreFile
>();

function readRawStoreFile(stateDir: string): PersistedKnownNodeStoreFile | null {
  try {
    const runtime = getClusterTrustState(stateDir);
    const cached = runtime && runtimeStores.get(runtime);
    if (cached) return cached;
    const filePath = storeFilePath(stateDir);
    if (!NodeFS.existsSync(filePath)) return null;
    const parsed = JSON.parse(NodeFS.readFileSync(filePath, "utf8")) as unknown;
    if (parsed === null || typeof parsed !== "object") return null;
    const record = parsed as Record<string, unknown>;
    if (
      record.version !== 1 ||
      typeof record.clusterId !== "string" ||
      !Array.isArray(record.nodes)
    ) {
      return null;
    }
    const file = record as unknown as PersistedKnownNodeStoreFile;
    if (runtime) runtimeStores.set(runtime, file);
    return file;
  } catch {
    return null;
  }
}

function writeStoreFile(stateDir: string, file: PersistedKnownNodeStoreFile): void {
  const filePath = storeFilePath(stateDir);
  tempFileCounter += 1;
  const tmpPath = `${filePath}.tmp-${process.pid}-${tempFileCounter}`;
  try {
    NodeFS.mkdirSync(NodePath.dirname(filePath), { recursive: true });
    NodeFS.writeFileSync(tmpPath, JSON.stringify(file, null, 2), { mode: 0o600 });
    NodeFS.renameSync(tmpPath, filePath);
    const runtime = getClusterTrustState(stateDir);
    if (runtime) runtimeStores.set(runtime, file);
  } catch {
    try {
      if (NodeFS.existsSync(tmpPath)) NodeFS.unlinkSync(tmpPath);
    } catch {}
  }
}

function sanitizeEntry(raw: unknown, clusterId: string): PersistedKnownNodeEntry | null {
  if (raw === null || typeof raw !== "object") return null;
  const record = raw as Record<string, unknown>;
  if (typeof record.environmentId !== "string" || record.environmentId.trim().length === 0) {
    return null;
  }
  const environmentId = EnvironmentId.make(record.environmentId.trim());
  if (record.clusterId !== clusterId) return null;
  if (!Array.isArray(record.endpoints)) return null;
  const endpoints = dedupeEndpoints(
    record.endpoints.filter((item): item is string => typeof item === "string"),
  );
  const descriptor = sanitizeDescriptor(environmentId, record.descriptor);
  if (endpoints.length === 0 && descriptor === undefined) return null;
  const updatedAt =
    typeof record.updatedAt === "number" && Number.isFinite(record.updatedAt)
      ? record.updatedAt
      : 0;
  const lastVerifiedAt =
    typeof record.lastVerifiedAt === "number" && Number.isFinite(record.lastVerifiedAt)
      ? record.lastVerifiedAt
      : undefined;
  const source: KnownNodeAddressSource =
    typeof record.source === "string" && VALID_SOURCES.has(record.source as KnownNodeAddressSource)
      ? (record.source as KnownNodeAddressSource)
      : "cluster-announcement";
  const label = pickBestLabel(
    environmentId,
    typeof record.label === "string" ? record.label : undefined,
    descriptor?.label,
  );
  return {
    environmentId,
    clusterId,
    label,
    endpoints,
    updatedAt,
    ...(lastVerifiedAt === undefined ? {} : { lastVerifiedAt }),
    ...(descriptor === undefined ? {} : { descriptor }),
    source,
  };
}

function entriesEqual(
  left: ReadonlyArray<PersistedKnownNodeEntry>,
  right: ReadonlyArray<PersistedKnownNodeEntry>,
): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

export function isKnownNodeRevoked(
  stateDir: string,
  environmentId: EnvironmentId,
  extraCrl?: ClusterRevocationList | null,
): boolean {
  const guard = readKnownNodeTrustGuard(stateDir, extraCrl);
  return guard.revokedEnvironmentIds.has(environmentId);
}

export function loadPersistedKnownNodes(
  stateDir: string,
  options?: {
    readonly excludeSelf?: boolean;
    readonly extraCrl?: ClusterRevocationList | null;
  },
): ReadonlyArray<PersistedKnownNodeEntry> {
  const guard = readKnownNodeTrustGuard(stateDir, options?.extraCrl);
  const rawFile = readRawStoreFile(stateDir);
  if (rawFile === null || rawFile.clusterId !== guard.clusterId) {
    return [];
  }
  const byId = new Map<EnvironmentId, PersistedKnownNodeEntry>();
  let prunedRevoked = false;
  for (const rawNode of rawFile.nodes) {
    const entry = sanitizeEntry(rawNode, guard.clusterId);
    if (entry === null) continue;
    if (guard.revokedEnvironmentIds.has(entry.environmentId)) {
      prunedRevoked = true;
      continue;
    }
    byId.set(entry.environmentId, entry);
  }
  const persistedNodes = [...byId.values()].sort((a, b) =>
    a.environmentId.localeCompare(b.environmentId),
  );
  if (prunedRevoked) {
    writeStoreFile(stateDir, {
      version: 1,
      clusterId: guard.clusterId,
      nodes: persistedNodes,
    });
  }
  if (options?.excludeSelf === false || guard.selfEnvironmentId === null) {
    return persistedNodes;
  }
  return persistedNodes.filter((entry) => entry.environmentId !== guard.selfEnvironmentId);
}

export function upsertPersistedKnownNode(
  stateDir: string,
  input: {
    readonly environmentId: EnvironmentId;
    readonly label?: string;
    readonly endpoints?: ReadonlyArray<string>;
    readonly preferredEndpoint?: string;
    readonly updatedAt?: number;
    readonly lastVerifiedAt?: number;
    readonly descriptor?: ExecutionEnvironmentDescriptor;
    readonly source: KnownNodeAddressSource;
    readonly extraCrl?: ClusterRevocationList | null;
  },
): PersistedKnownNodeEntry | null {
  const guard = readKnownNodeTrustGuard(stateDir, input.extraCrl);
  const existingList = loadPersistedKnownNodes(stateDir, {
    excludeSelf: false,
    ...(input.extraCrl === undefined ? {} : { extraCrl: input.extraCrl }),
  });
  const byId = new Map(existingList.map((entry) => [entry.environmentId, entry] as const));

  if (guard.revokedEnvironmentIds.has(input.environmentId)) {
    if (byId.delete(input.environmentId)) {
      writeStoreFile(stateDir, {
        version: 1,
        clusterId: guard.clusterId,
        nodes: [...byId.values()].sort((a, b) => a.environmentId.localeCompare(b.environmentId)),
      });
    }
    return null;
  }
  if (guard.selfEnvironmentId !== null && input.environmentId === guard.selfEnvironmentId) {
    return null;
  }

  const prev = byId.get(input.environmentId);
  const descriptor = sanitizeDescriptor(input.environmentId, input.descriptor) ?? prev?.descriptor;
  const endpoints = dedupeEndpoints([
    ...(input.preferredEndpoint === undefined ? [] : [input.preferredEndpoint]),
    ...(input.endpoints ?? []),
    ...(prev?.endpoints ?? []),
  ]);
  if (endpoints.length === 0 && descriptor === undefined) {
    return null;
  }
  const now = input.updatedAt ?? prev?.updatedAt ?? Date.now();
  const nextLastVerifiedAt =
    input.lastVerifiedAt !== undefined
      ? Math.max(prev?.lastVerifiedAt ?? 0, input.lastVerifiedAt)
      : prev?.lastVerifiedAt;
  const next: PersistedKnownNodeEntry = {
    environmentId: input.environmentId,
    clusterId: guard.clusterId,
    label: pickBestLabel(input.environmentId, input.label ?? descriptor?.label, prev?.label),
    endpoints,
    updatedAt: Math.max(prev?.updatedAt ?? 0, now),
    ...(nextLastVerifiedAt === undefined ? {} : { lastVerifiedAt: nextLastVerifiedAt }),
    ...(descriptor === undefined ? {} : { descriptor }),
    source: input.source,
  };
  byId.set(input.environmentId, next);
  const nextNodes = [...byId.values()].sort((a, b) =>
    a.environmentId.localeCompare(b.environmentId),
  );
  if (!entriesEqual(existingList, nextNodes)) {
    writeStoreFile(stateDir, {
      version: 1,
      clusterId: guard.clusterId,
      nodes: nextNodes,
    });
  }
  return next;
}

export function removePersistedKnownNode(stateDir: string, environmentId: EnvironmentId): boolean {
  const guard = readKnownNodeTrustGuard(stateDir);
  const existingList = loadPersistedKnownNodes(stateDir, { excludeSelf: false });
  const filtered = existingList.filter((entry) => entry.environmentId !== environmentId);
  if (filtered.length === existingList.length) return false;
  writeStoreFile(stateDir, {
    version: 1,
    clusterId: guard.clusterId,
    nodes: filtered,
  });
  return true;
}

export function markPersistedKnownNodeEndpointResult(
  stateDir: string,
  environmentId: EnvironmentId,
  endpoint: string,
  result: {
    readonly ok: boolean;
    readonly identityMismatch?: boolean;
    readonly nowMs?: number;
    readonly extraCrl?: ClusterRevocationList | null;
  },
): void {
  const normalized = normalizeDirectKnownEndpoint(endpoint);
  if (normalized === null) return;
  const guard = readKnownNodeTrustGuard(stateDir, result.extraCrl);
  if (guard.revokedEnvironmentIds.has(environmentId)) return;
  if (guard.selfEnvironmentId !== null && environmentId === guard.selfEnvironmentId) return;

  const existingList = loadPersistedKnownNodes(stateDir, {
    excludeSelf: false,
    ...(result.extraCrl === undefined ? {} : { extraCrl: result.extraCrl }),
  });
  const byId = new Map(existingList.map((entry) => [entry.environmentId, entry] as const));
  const prev = byId.get(environmentId);
  const now = result.nowMs ?? Date.now();

  if (result.ok) {
    if (prev?.endpoints[0] === normalized && prev.lastVerifiedAt !== undefined) return;
    const nextEndpoints = dedupeEndpoints([normalized, ...(prev?.endpoints ?? [])]);
    byId.set(environmentId, {
      environmentId,
      clusterId: guard.clusterId,
      label: prev?.label ?? environmentId,
      endpoints: nextEndpoints,
      updatedAt: Math.max(prev?.updatedAt ?? 0, now),
      lastVerifiedAt: Math.max(prev?.lastVerifiedAt ?? 0, now),
      ...(prev?.descriptor === undefined ? {} : { descriptor: prev.descriptor }),
      source: prev?.source ?? "direct-contact",
    });
  } else if (prev !== undefined && result.identityMismatch) {
    const remaining = prev.endpoints.filter((candidate) => candidate !== normalized);
    if (remaining.length === 0 && prev.descriptor === undefined) {
      byId.delete(environmentId);
    } else {
      byId.set(environmentId, {
        ...prev,
        endpoints: remaining,
        updatedAt: Math.max(prev.updatedAt, now),
      });
    }
  } else {
    return;
  }

  const nextNodes = [...byId.values()].sort((a, b) =>
    a.environmentId.localeCompare(b.environmentId),
  );
  if (!entriesEqual(existingList, nextNodes)) {
    writeStoreFile(stateDir, {
      version: 1,
      clusterId: guard.clusterId,
      nodes: nextNodes,
    });
  }
}

export function syncPersistedKnownNodes(
  stateDir: string,
  input?: {
    readonly announcements?: ReadonlyArray<ClusterNodeEndpointAnnouncement>;
    readonly peers?: ReadonlyArray<PeerLinkSummary | PeerLink>;
    readonly roster?: ClusterRoster;
    readonly nowMs?: number;
  },
): ReadonlyArray<PersistedKnownNodeEntry> {
  const extraCrl = input?.roster?.currentCrl ?? null;
  const guard = readKnownNodeTrustGuard(stateDir, extraCrl);
  const existingList = loadPersistedKnownNodes(stateDir, {
    excludeSelf: false,
    extraCrl,
  });
  const byId = new Map(existingList.map((entry) => [entry.environmentId, entry] as const));
  const now = input?.nowMs ?? Date.now();

  const mergeNode = (candidate: {
    readonly environmentId: EnvironmentId;
    readonly label?: string;
    readonly endpoints: ReadonlyArray<string>;
    readonly updatedAt: number;
    readonly lastVerifiedAt?: number;
    readonly descriptor?: ExecutionEnvironmentDescriptor;
    readonly source: KnownNodeAddressSource;
  }) => {
    if (guard.revokedEnvironmentIds.has(candidate.environmentId)) {
      byId.delete(candidate.environmentId);
      return;
    }
    if (guard.selfEnvironmentId !== null && candidate.environmentId === guard.selfEnvironmentId) {
      return;
    }
    const prev = byId.get(candidate.environmentId);
    const descriptor =
      sanitizeDescriptor(candidate.environmentId, candidate.descriptor) ?? prev?.descriptor;
    const endpoints = dedupeEndpoints([...candidate.endpoints, ...(prev?.endpoints ?? [])]);
    if (endpoints.length === 0 && descriptor === undefined) return;
    const lastVerifiedAt =
      candidate.lastVerifiedAt !== undefined
        ? Math.max(prev?.lastVerifiedAt ?? 0, candidate.lastVerifiedAt)
        : prev?.lastVerifiedAt;
    byId.set(candidate.environmentId, {
      environmentId: candidate.environmentId,
      clusterId: guard.clusterId,
      label: pickBestLabel(
        candidate.environmentId,
        candidate.label ?? descriptor?.label,
        prev?.label,
      ),
      endpoints,
      updatedAt: Math.max(prev?.updatedAt ?? 0, candidate.updatedAt),
      ...(lastVerifiedAt === undefined ? {} : { lastVerifiedAt }),
      ...(descriptor === undefined ? {} : { descriptor }),
      source: candidate.source,
    });
  };

  const announcements = [
    ...listKnownClusterNodeAnnouncements(stateDir),
    ...(input?.announcements ?? []),
  ];
  for (const announcement of announcements) {
    mergeNode({
      environmentId: announcement.environmentId,
      label: announcement.label,
      endpoints: announcement.endpoints,
      updatedAt: announcement.updatedAt,
      ...(announcement.descriptor === undefined ? {} : { descriptor: announcement.descriptor }),
      source: "cluster-announcement",
    });
  }

  for (const peer of input?.peers ?? []) {
    mergeNode({
      environmentId: peer.environmentId,
      label: peer.label,
      endpoints: peer.urls,
      updatedAt: byId.get(peer.environmentId)?.updatedAt ?? now,
      source: "peer-link",
    });
  }

  for (const entry of input?.roster?.listNodes() ?? []) {
    const best = input?.roster?.selectBestEndpoint(entry.beacon.environmentId, now);
    mergeNode({
      environmentId: entry.beacon.environmentId,
      label: entry.localAlias ?? entry.beacon.displayName,
      endpoints: [
        ...(best === null || best === undefined ? [] : [best]),
        ...entry.beacon.endpoints,
      ],
      updatedAt: entry.beacon.seenAt,
      source: "roster-beacon",
    });
  }

  const nextNodes = [...byId.values()].sort((a, b) =>
    a.environmentId.localeCompare(b.environmentId),
  );
  if (!entriesEqual(existingList, nextNodes)) {
    writeStoreFile(stateDir, {
      version: 1,
      clusterId: guard.clusterId,
      nodes: nextNodes,
    });
  }
  return guard.selfEnvironmentId === null
    ? nextNodes
    : nextNodes.filter((entry) => entry.environmentId !== guard.selfEnvironmentId);
}

export function resolveTrustedDirectEndpoints(
  stateDir: string,
  targetEnvironmentId: EnvironmentId,
  options?: {
    readonly peerLinkUrl?: string;
    readonly announcements?: ReadonlyArray<ClusterNodeEndpointAnnouncement>;
    readonly roster?: ClusterRoster;
    readonly nowMs?: number;
  },
): DirectEndpointResolution {
  const extraCrl = options?.roster?.currentCrl ?? null;
  const guard = readKnownNodeTrustGuard(stateDir, extraCrl);
  if (guard.revokedEnvironmentIds.has(targetEnvironmentId)) {
    return { status: "revoked", reason: "revoked" };
  }
  const now = options?.nowMs ?? Date.now();
  const persisted = loadPersistedKnownNodes(stateDir, { extraCrl }).find(
    (entry) => entry.environmentId === targetEnvironmentId,
  );
  const liveAnnouncements = [
    ...listKnownClusterNodeAnnouncements(stateDir),
    ...(options?.announcements ?? []),
  ].filter((node) => node.environmentId === targetEnvironmentId);
  const rosterEntry = options?.roster?.getNode(targetEnvironmentId);
  const rosterBest = options?.roster?.selectBestEndpoint(targetEnvironmentId, now);

  const endpoints = dedupeEndpoints([
    ...(options?.peerLinkUrl === undefined ? [] : [options.peerLinkUrl]),
    ...liveAnnouncements.flatMap((node) => node.endpoints),
    ...(rosterBest === null || rosterBest === undefined ? [] : [rosterBest]),
    ...(rosterEntry?.beacon.endpoints ?? []),
    ...(persisted?.endpoints ?? []),
  ]);

  if (endpoints.length === 0) {
    return { status: "not_found", reason: "no_known_endpoints" };
  }
  return {
    status: "ok",
    endpoints,
    ...(persisted === undefined ? {} : { entry: persisted }),
  };
}
