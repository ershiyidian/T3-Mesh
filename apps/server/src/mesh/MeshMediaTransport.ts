// @effect-diagnostics globalDate:off globalDateInEffect:off
import {
  EnvironmentId,
  isMeshMediaId,
  MESH_MEDIA_MAX_BYTES,
  type MeshMediaId,
  type PeerLinkSummary,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import { ingestMeshMediaBuffer, readMeshMedia, type StoredMeshMedia } from "./MeshMediaPlane.ts";

export const MESH_MEDIA_DEFAULT_MAX_HOPS = 2;
export const MESH_MEDIA_HARD_MAX_HOPS = 3;
export const MESH_MEDIA_HOPS_HEADER = "x-t3-media-hops";
export const MESH_MEDIA_VISITED_HEADER = "x-t3-media-visited";
export const MESH_MEDIA_OWNER_HEADER = "x-t3-media-owner";

export type MeshMediaTransferDirection = "pull" | "serve" | "upload";

export type MeshMediaTransferRoute =
  | "local-cache"
  | "direct-owner"
  | "relay-peer"
  | "http-upload"
  | "http-download"
  | "http-not-modified"
  | "http-head";

export interface MeshMediaTransferRecord {
  readonly nodeEnvironmentId: EnvironmentId;
  readonly peerEnvironmentId?: EnvironmentId;
  readonly mediaId?: MeshMediaId;
  readonly direction: MeshMediaTransferDirection;
  readonly route: MeshMediaTransferRoute;
  readonly bytesTransferred: number;
  readonly status: "completed" | "aborted" | "failed";
  readonly timestamp: number;
}

export interface MeshMediaPeerTransferTotals {
  readonly bytesReceived: number;
  readonly bytesSent: number;
  readonly transfers: number;
}

export interface MeshMediaNodeTransferStats {
  readonly nodeEnvironmentId: EnvironmentId;
  readonly bytesReceived: number;
  readonly bytesSent: number;
  readonly localCacheHits: number;
  readonly directOwnerPulls: number;
  readonly relayPeerPulls: number;
  readonly abortedTransfers: number;
  readonly failedTransfers: number;
  readonly byPeer: Readonly<Record<string, MeshMediaPeerTransferTotals>>;
}

interface MutableNodeTransferStats {
  readonly nodeEnvironmentId: EnvironmentId;
  bytesReceived: number;
  bytesSent: number;
  localCacheHits: number;
  directOwnerPulls: number;
  relayPeerPulls: number;
  abortedTransfers: number;
  failedTransfers: number;
  readonly byPeer: Map<string, { bytesReceived: number; bytesSent: number; transfers: number }>;
}

const transferStatsByNode = new Map<EnvironmentId, MutableNodeTransferStats>();

function getOrCreateNodeTransferStats(nodeEnvironmentId: EnvironmentId): MutableNodeTransferStats {
  let entry = transferStatsByNode.get(nodeEnvironmentId);
  if (!entry) {
    entry = {
      nodeEnvironmentId,
      bytesReceived: 0,
      bytesSent: 0,
      localCacheHits: 0,
      directOwnerPulls: 0,
      relayPeerPulls: 0,
      abortedTransfers: 0,
      failedTransfers: 0,
      byPeer: new Map(),
    };
    transferStatsByNode.set(nodeEnvironmentId, entry);
  }
  return entry;
}

export function recordMeshMediaTransfer(record: MeshMediaTransferRecord): void {
  const bytes = Math.max(0, Math.trunc(record.bytesTransferred));
  const stats = getOrCreateNodeTransferStats(record.nodeEnvironmentId);
  if (record.direction === "serve") {
    stats.bytesSent += bytes;
  } else {
    stats.bytesReceived += bytes;
  }
  if (record.route === "local-cache" && record.status === "completed") {
    stats.localCacheHits += 1;
  } else if (record.route === "direct-owner" && record.status === "completed") {
    stats.directOwnerPulls += 1;
  } else if (record.route === "relay-peer" && record.status === "completed") {
    stats.relayPeerPulls += 1;
  }
  if (record.status === "aborted") {
    stats.abortedTransfers += 1;
  } else if (record.status === "failed") {
    stats.failedTransfers += 1;
  }
  if (record.peerEnvironmentId !== undefined) {
    const peerKey = record.peerEnvironmentId;
    let peerTotals = stats.byPeer.get(peerKey);
    if (!peerTotals) {
      peerTotals = { bytesReceived: 0, bytesSent: 0, transfers: 0 };
      stats.byPeer.set(peerKey, peerTotals);
    }
    if (record.direction === "serve") {
      peerTotals.bytesSent += bytes;
    } else {
      peerTotals.bytesReceived += bytes;
    }
    peerTotals.transfers += 1;
  }
}

function snapshotNodeTransferStats(stats: MutableNodeTransferStats): MeshMediaNodeTransferStats {
  const byPeer: Record<string, MeshMediaPeerTransferTotals> = {};
  for (const [peerId, totals] of stats.byPeer.entries()) {
    byPeer[peerId] = { ...totals };
  }
  return {
    nodeEnvironmentId: stats.nodeEnvironmentId,
    bytesReceived: stats.bytesReceived,
    bytesSent: stats.bytesSent,
    localCacheHits: stats.localCacheHits,
    directOwnerPulls: stats.directOwnerPulls,
    relayPeerPulls: stats.relayPeerPulls,
    abortedTransfers: stats.abortedTransfers,
    failedTransfers: stats.failedTransfers,
    byPeer,
  };
}

export function getMeshMediaTransferStats(
  nodeEnvironmentId: EnvironmentId,
): MeshMediaNodeTransferStats {
  const existing = transferStatsByNode.get(nodeEnvironmentId);
  if (!existing) {
    return {
      nodeEnvironmentId,
      bytesReceived: 0,
      bytesSent: 0,
      localCacheHits: 0,
      directOwnerPulls: 0,
      relayPeerPulls: 0,
      abortedTransfers: 0,
      failedTransfers: 0,
      byPeer: {},
    };
  }
  return snapshotNodeTransferStats(existing);
}

export function listMeshMediaTransferStats(): ReadonlyArray<MeshMediaNodeTransferStats> {
  return [...transferStatsByNode.values()].map(snapshotNodeTransferStats);
}

export function resetMeshMediaTransferStatsForTests(): void {
  transferStatsByNode.clear();
}

function isDeclaredContentLengthOverLimit(raw: string | null, maxBytes: number): boolean {
  const trimmed = raw?.trim() ?? "";
  if (!/^\d+$/.test(trimmed)) return false;
  return BigInt(trimmed) > BigInt(maxBytes);
}

async function readBoundedResponseBytes(
  response: Response,
  maxBytes: number,
  signal?: AbortSignal,
): Promise<{
  readonly bytes: Uint8Array | null;
  readonly bytesRead: number;
  readonly aborted: boolean;
}> {
  if (signal?.aborted) {
    await response.body?.cancel().catch(() => undefined);
    return { bytes: null, bytesRead: 0, aborted: true };
  }
  if (isDeclaredContentLengthOverLimit(response.headers.get("content-length"), maxBytes)) {
    await response.body?.cancel().catch(() => undefined);
    return { bytes: null, bytesRead: 0, aborted: false };
  }
  if (!response.body) {
    const buf = new Uint8Array(await response.arrayBuffer());
    return {
      bytes: buf.byteLength <= maxBytes ? buf : null,
      bytesRead: buf.byteLength,
      aborted: false,
    };
  }
  const reader = response.body.getReader();
  const chunks: Array<Uint8Array> = [];
  let total = 0;
  let aborted = false;
  const onAbort = () => {
    aborted = true;
    void reader.cancel().catch(() => undefined);
  };
  signal?.addEventListener("abort", onAbort, { once: true });
  try {
    while (true) {
      if (signal?.aborted) {
        aborted = true;
        await reader.cancel().catch(() => undefined);
        return { bytes: null, bytesRead: total, aborted: true };
      }
      const { done, value } = await reader.read();
      if (done) break;
      if (!value || value.byteLength === 0) continue;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        return { bytes: null, bytesRead: total, aborted: false };
      }
      chunks.push(value);
    }
  } catch {
    await reader.cancel().catch(() => undefined);
    return { bytes: null, bytesRead: total, aborted: aborted || Boolean(signal?.aborted) };
  } finally {
    signal?.removeEventListener("abort", onAbort);
    try {
      reader.releaseLock();
    } catch {}
  }
  if (aborted || signal?.aborted) {
    return { bytes: null, bytesRead: total, aborted: true };
  }
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return { bytes: merged, bytesRead: total, aborted: false };
}

export interface MeshMediaPeerTarget {
  readonly environmentId: EnvironmentId;
  readonly baseUrl: string;
  readonly verifiedBaseUrl?: string;
  readonly fallbackBaseUrls?: ReadonlyArray<string>;
  readonly bearerToken: string;
  readonly reachable: boolean;
  readonly isRelay?: boolean;
}

export interface FetchMeshMediaFromPeersInput {
  readonly mediaId: MeshMediaId;
  readonly ownerEnvironmentId?: EnvironmentId;
  readonly selfEnvironmentId: EnvironmentId;
  readonly peers: ReadonlyArray<MeshMediaPeerTarget>;
  readonly visitedEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly revokedEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
  readonly remainingHops?: number;
  readonly timeoutMs?: number;
  readonly rootDir?: string;
  readonly maxBytes?: number;
  readonly fetchImpl?: typeof fetch;
  readonly signal?: AbortSignal;
  readonly onTransfer?: (record: MeshMediaTransferRecord) => void;
}

interface InFlightPull {
  promise: Promise<StoredMeshMedia | null>;
  readonly controller: AbortController;
  waiters: number;
  settled: boolean;
}

const inFlightPulls = new Map<string, InFlightPull>();

export function getInFlightMeshMediaPullCount(): number {
  return inFlightPulls.size;
}

function collectPeerBaseUrls(peer: MeshMediaPeerTarget): ReadonlyArray<string> {
  const seen = new Set<string>();
  const urls: Array<string> = [];
  for (const raw of [peer.baseUrl, ...(peer.fallbackBaseUrls ?? [])]) {
    const trimmed = raw.trim();
    if (!trimmed || seen.has(trimmed)) continue;
    seen.add(trimmed);
    urls.push(trimmed);
  }
  return urls;
}

function orderMediaPeerTargets(
  peers: ReadonlyArray<MeshMediaPeerTarget>,
  ownerEnvironmentId: EnvironmentId | undefined,
): ReadonlyArray<MeshMediaPeerTarget> {
  const ownerTargets =
    ownerEnvironmentId === undefined
      ? []
      : peers.filter((peer) => peer.environmentId === ownerEnvironmentId);
  const directPeers = peers.filter(
    (peer) => peer.environmentId !== ownerEnvironmentId && peer.isRelay !== true,
  );
  const relayPeers = peers.filter(
    (peer) => peer.environmentId !== ownerEnvironmentId && peer.isRelay === true,
  );
  return [...ownerTargets, ...directPeers, ...relayPeers];
}

export function parseMediaVisitedHeader(
  raw: string | null | undefined,
): ReadonlyArray<EnvironmentId> {
  if (!raw) return [];
  return raw
    .split(",")
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0)
    .map((entry) => EnvironmentId.make(entry));
}

export function parseMediaHopsHeader(raw: string | null | undefined): number {
  if (!raw) return MESH_MEDIA_DEFAULT_MAX_HOPS;
  const parsed = Number.parseInt(raw.trim(), 10);
  if (!Number.isFinite(parsed) || parsed < 0) return 0;
  return Math.min(parsed, MESH_MEDIA_HARD_MAX_HOPS);
}

/**
 * Transparently pulls a content-addressed Mesh media asset from known Peer-Links
 * with bounded multi-hop forwarding, strict loop prevention, per-hop credentials,
 * SHA-256 + magic-byte verification, in-flight coalescing, and atomic local caching.
 */
export function fetchMeshMediaFromPeers(
  input: FetchMeshMediaFromPeersInput,
): Effect.Effect<StoredMeshMedia | null> {
  return Effect.promise(async (fiberSignal) => {
    const callerSignal = input.signal ? AbortSignal.any([fiberSignal, input.signal]) : fiberSignal;
    if (callerSignal.aborted) return null;
    if (!isMeshMediaId(input.mediaId)) return null;

    const emitTransfer = (record: MeshMediaTransferRecord) => {
      recordMeshMediaTransfer(record);
      input.onTransfer?.(record);
    };

    const coalesceKey = `${input.selfEnvironmentId}\0${input.rootDir ?? "default"}\0${input.mediaId}\0${input.ownerEnvironmentId ?? ""}`;
    const attachToFlight = (activeFlight: InFlightPull) => {
      activeFlight.waiters += 1;
      let released = false;
      const releaseWaiter = () => {
        if (released) return;
        released = true;
        activeFlight.waiters -= 1;
        if (activeFlight.waiters <= 0 && !activeFlight.settled) {
          activeFlight.controller.abort();
          if (inFlightPulls.get(coalesceKey) === activeFlight) {
            inFlightPulls.delete(coalesceKey);
          }
        }
      };
      return new Promise<StoredMeshMedia | null>((resolve) => {
        const onAbort = () => {
          releaseWaiter();
          resolve(null);
        };
        if (callerSignal.aborted) {
          onAbort();
          return;
        }
        callerSignal.addEventListener("abort", onAbort, { once: true });
        void activeFlight.promise.then(
          (result) => {
            callerSignal.removeEventListener("abort", onAbort);
            releaseWaiter();
            resolve(result);
          },
          () => {
            callerSignal.removeEventListener("abort", onAbort);
            releaseWaiter();
            resolve(null);
          },
        );
      });
    };

    const existingFlight = inFlightPulls.get(coalesceKey);
    if (existingFlight) {
      return await attachToFlight(existingFlight);
    }

    // Check local cache first.
    const local = await readMeshMedia(input.mediaId, {
      ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
      ...(input.ownerEnvironmentId === undefined
        ? {}
        : { expectedOwnerEnvironmentId: input.ownerEnvironmentId }),
    }).catch(() => null);
    if (local) {
      emitTransfer({
        nodeEnvironmentId: input.selfEnvironmentId,
        mediaId: input.mediaId,
        direction: "pull",
        route: "local-cache",
        bytesTransferred: 0,
        status: "completed",
        timestamp: Date.now(),
      });
      return local;
    }

    const hops = Math.min(
      Math.max(0, input.remainingHops ?? MESH_MEDIA_DEFAULT_MAX_HOPS),
      MESH_MEDIA_HARD_MAX_HOPS,
    );
    if (hops <= 0) return null;

    const visited = new Set<EnvironmentId>(input.visitedEnvironmentIds ?? []);
    // Loop guard: if self is already in incoming visited list, stop forwarding immediately.
    if (visited.has(input.selfEnvironmentId)) return null;
    if (
      input.ownerEnvironmentId !== undefined &&
      input.ownerEnvironmentId === input.selfEnvironmentId
    ) {
      return null;
    }
    if (input.ownerEnvironmentId !== undefined && visited.has(input.ownerEnvironmentId)) {
      return null;
    }
    visited.add(input.selfEnvironmentId);
    const revoked = new Set<EnvironmentId>(input.revokedEnvironmentIds ?? []);

    const reachablePeers = input.peers.filter(
      (peer) =>
        peer.reachable &&
        peer.environmentId !== input.selfEnvironmentId &&
        !visited.has(peer.environmentId) &&
        !revoked.has(peer.environmentId) &&
        peer.baseUrl.trim().length > 0 &&
        peer.bearerToken.trim().length > 0,
    );
    if (reachablePeers.length === 0) return null;

    // If owner is directly linked and reachable, query owner first; otherwise relay via known reachable peers.
    const orderedPeers = orderMediaPeerTargets(reachablePeers, input.ownerEnvironmentId);

    let flight = inFlightPulls.get(coalesceKey);
    if (!flight) {
      const controller = new AbortController();
      const createdFlight: InFlightPull = {
        promise: Promise.resolve(null),
        controller,
        waiters: 0,
        settled: false,
      };
      inFlightPulls.set(coalesceKey, createdFlight);
      createdFlight.promise = (async (): Promise<StoredMeshMedia | null> => {
        const fetchFn = input.fetchImpl ?? fetch;
        const timeoutMs = input.timeoutMs ?? 8_000;
        const nextVisitedHeader = [...visited].join(",");
        const nextHopsHeader = String(hops - 1);

        for (const peer of orderedPeers) {
          if (controller.signal.aborted) break;
          const route: MeshMediaTransferRoute =
            input.ownerEnvironmentId !== undefined &&
            peer.environmentId === input.ownerEnvironmentId
              ? "direct-owner"
              : "relay-peer";
          const candidateBaseUrls = collectPeerBaseUrls(peer);
          for (const candidateBaseUrl of candidateBaseUrls) {
            if (controller.signal.aborted) break;
            // Never forward to a target that's only a relay when hops === 1 and it's not the requested owner,
            // EXCEPT when hops >= 1 we still allow checking if that peer already caches the blob.
            const targetUrl = new URL(
              `/api/mesh/media/${input.mediaId}${
                input.ownerEnvironmentId
                  ? `?owner=${encodeURIComponent(input.ownerEnvironmentId)}`
                  : ""
              }`,
              candidateBaseUrl.endsWith("/") ? candidateBaseUrl : `${candidateBaseUrl}/`,
            );
            const attemptSignal = AbortSignal.any([
              controller.signal,
              AbortSignal.timeout(timeoutMs),
            ]);
            let bytesRead = 0;
            try {
              if (peer.verifiedBaseUrl && candidateBaseUrl !== peer.verifiedBaseUrl) {
                const descriptor = await fetchFn(
                  new URL("/.well-known/t3/environment", targetUrl).toString(),
                  { signal: attemptSignal, redirect: "error" },
                );
                if (!descriptor.ok) {
                  await descriptor.body?.cancel();
                  continue;
                }
                const identity: unknown = await descriptor.json();
                if (
                  !identity ||
                  typeof identity !== "object" ||
                  !("environmentId" in identity) ||
                  identity.environmentId !== peer.environmentId
                )
                  continue;
              }
              const response = await fetchFn(targetUrl.toString(), {
                redirect: "error",
                method: "GET",
                headers: {
                  // Per-hop Peer-Link credential only — never forward caller Authorization.
                  authorization: `Bearer ${peer.bearerToken}`,
                  [MESH_MEDIA_HOPS_HEADER]: nextHopsHeader,
                  [MESH_MEDIA_VISITED_HEADER]: nextVisitedHeader,
                },
                signal: attemptSignal,
              });
              if (!response.ok) {
                await response.body?.cancel().catch(() => undefined);
                emitTransfer({
                  nodeEnvironmentId: input.selfEnvironmentId,
                  peerEnvironmentId: peer.environmentId,
                  mediaId: input.mediaId,
                  direction: "pull",
                  route,
                  bytesTransferred: 0,
                  status: "failed",
                  timestamp: Date.now(),
                });
                continue;
              }

              const responseOwnerRaw = response.headers.get(MESH_MEDIA_OWNER_HEADER)?.trim();
              if (
                input.ownerEnvironmentId !== undefined &&
                responseOwnerRaw &&
                responseOwnerRaw !== input.ownerEnvironmentId
              ) {
                // Owner identity mismatch — reject and do not cache.
                await response.body?.cancel().catch(() => undefined);
                emitTransfer({
                  nodeEnvironmentId: input.selfEnvironmentId,
                  peerEnvironmentId: peer.environmentId,
                  mediaId: input.mediaId,
                  direction: "pull",
                  route,
                  bytesTransferred: 0,
                  status: "failed",
                  timestamp: Date.now(),
                });
                continue;
              }

              const readResult = await readBoundedResponseBytes(
                response,
                input.maxBytes ?? MESH_MEDIA_MAX_BYTES,
                attemptSignal,
              );
              bytesRead = readResult.bytesRead;
              if (readResult.aborted || controller.signal.aborted) {
                emitTransfer({
                  nodeEnvironmentId: input.selfEnvironmentId,
                  peerEnvironmentId: peer.environmentId,
                  mediaId: input.mediaId,
                  direction: "pull",
                  route,
                  bytesTransferred: bytesRead,
                  status: "aborted",
                  timestamp: Date.now(),
                });
                return null;
              }
              if (!readResult.bytes) {
                emitTransfer({
                  nodeEnvironmentId: input.selfEnvironmentId,
                  peerEnvironmentId: peer.environmentId,
                  mediaId: input.mediaId,
                  direction: "pull",
                  route,
                  bytesTransferred: bytesRead,
                  status: "failed",
                  timestamp: Date.now(),
                });
                continue;
              }
              const resolvedOwner =
                input.ownerEnvironmentId ??
                (responseOwnerRaw ? EnvironmentId.make(responseOwnerRaw) : peer.environmentId);

              // Strict verification: SHA-256 must match mediaId, magic bytes must be allowed image,
              // size must be within limit. Any failure throws and is discarded without caching.
              const ingested = await ingestMeshMediaBuffer({
                bytes: readResult.bytes,
                ownerEnvironmentId: resolvedOwner,
                declaredSha256: input.mediaId,
                source: `peer-pull:${peer.environmentId}`,
                ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
                ...(input.maxBytes === undefined ? {} : { maxBytes: input.maxBytes }),
              });
              emitTransfer({
                nodeEnvironmentId: input.selfEnvironmentId,
                peerEnvironmentId: peer.environmentId,
                mediaId: input.mediaId,
                direction: "pull",
                route,
                bytesTransferred: bytesRead,
                status: "completed",
                timestamp: Date.now(),
              });
              return {
                descriptor: ingested.descriptor,
                blobPath: ingested.blobPath,
                etag: `"${ingested.descriptor.mediaId}"`,
              };
            } catch {
              emitTransfer({
                nodeEnvironmentId: input.selfEnvironmentId,
                peerEnvironmentId: peer.environmentId,
                mediaId: input.mediaId,
                direction: "pull",
                route,
                bytesTransferred: bytesRead,
                status: controller.signal.aborted ? "aborted" : "failed",
                timestamp: Date.now(),
              });
              if (controller.signal.aborted) return null;
              // Peer unreachable, timeout, digest mismatch, or invalid MIME -> try next known peer.
              continue;
            }
          }
        }
        return null;
      })().finally(() => {
        createdFlight.settled = true;
        if (inFlightPulls.get(coalesceKey) === createdFlight) {
          inFlightPulls.delete(coalesceKey);
        }
      });
      flight = createdFlight;
    }

    return await attachToFlight(flight);
  });
}

export function buildPeerTargetsFromLinks(
  links: ReadonlyArray<PeerLinkSummary>,
  resolveLinkCredential: (environmentId: EnvironmentId) => {
    readonly baseUrl: string;
    readonly bearerToken: string;
  } | null,
): ReadonlyArray<MeshMediaPeerTarget> {
  const targets: Array<MeshMediaPeerTarget> = [];
  for (const link of links) {
    if (link.status !== "reachable") continue;
    const cred = resolveLinkCredential(link.environmentId);
    if (!cred) continue;
    targets.push({
      environmentId: link.environmentId,
      baseUrl: cred.baseUrl,
      bearerToken: cred.bearerToken,
      reachable: true,
    });
  }
  return targets;
}
