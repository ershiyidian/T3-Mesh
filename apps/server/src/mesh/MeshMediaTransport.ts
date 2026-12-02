import {
  EnvironmentId,
  isMeshMediaId,
  MESH_MEDIA_MAX_BYTES,
  type MeshMediaId,
  type PeerLinkSummary,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import {
  ingestMeshMediaBuffer,
  readMeshMedia,
  type StoredMeshMedia,
} from "./MeshMediaPlane.ts";

export const MESH_MEDIA_DEFAULT_MAX_HOPS = 2;
export const MESH_MEDIA_HARD_MAX_HOPS = 3;
export const MESH_MEDIA_HOPS_HEADER = "x-t3-media-hops";
export const MESH_MEDIA_VISITED_HEADER = "x-t3-media-visited";
export const MESH_MEDIA_OWNER_HEADER = "x-t3-media-owner";

function isDeclaredContentLengthOverLimit(raw: string | null, maxBytes: number): boolean {
  const trimmed = raw?.trim() ?? "";
  if (!/^\d+$/.test(trimmed)) return false;
  return BigInt(trimmed) > BigInt(maxBytes);
}

async function readBoundedResponseBytes(
  response: Response,
  maxBytes: number,
): Promise<Uint8Array | null> {
  if (isDeclaredContentLengthOverLimit(response.headers.get("content-length"), maxBytes)) {
    await response.body?.cancel().catch(() => undefined);
    return null;
  }
  if (!response.body) {
    const buf = new Uint8Array(await response.arrayBuffer());
    return buf.byteLength <= maxBytes ? buf : null;
  }
  const reader = response.body.getReader();
  const chunks: Array<Uint8Array> = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value || value.byteLength === 0) continue;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        return null;
      }
      chunks.push(value);
    }
  } catch {
    await reader.cancel().catch(() => undefined);
    return null;
  }
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return merged;
}

export interface MeshMediaPeerTarget {
  readonly environmentId: EnvironmentId;
  readonly baseUrl: string;
  readonly bearerToken: string;
  readonly reachable: boolean;
}

export interface FetchMeshMediaFromPeersInput {
  readonly mediaId: MeshMediaId;
  readonly ownerEnvironmentId?: EnvironmentId;
  readonly selfEnvironmentId: EnvironmentId;
  readonly peers: ReadonlyArray<MeshMediaPeerTarget>;
  readonly visitedEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly remainingHops?: number;
  readonly timeoutMs?: number;
  readonly rootDir?: string;
  readonly maxBytes?: number;
  readonly fetchImpl?: typeof fetch;
}

const inFlightPulls = new Map<string, Promise<StoredMeshMedia | null>>();

export function parseMediaVisitedHeader(raw: string | null | undefined): ReadonlyArray<EnvironmentId> {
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
  return Effect.promise(async () => {
    if (!isMeshMediaId(input.mediaId)) return null;

    // Check local cache first.
    const local = await readMeshMedia(input.mediaId, {
      ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
    }).catch(() => null);
    if (local) return local;

    const hops = Math.min(
      Math.max(0, input.remainingHops ?? MESH_MEDIA_DEFAULT_MAX_HOPS),
      MESH_MEDIA_HARD_MAX_HOPS,
    );
    if (hops <= 0) return null;

    const visited = new Set<EnvironmentId>(input.visitedEnvironmentIds ?? []);
    // Loop guard: if self is already in incoming visited list, stop forwarding immediately.
    if (visited.has(input.selfEnvironmentId)) return null;
    if (input.ownerEnvironmentId !== undefined && input.ownerEnvironmentId === input.selfEnvironmentId) {
      return null;
    }
    if (input.ownerEnvironmentId !== undefined && visited.has(input.ownerEnvironmentId)) {
      return null;
    }
    visited.add(input.selfEnvironmentId);

    const reachablePeers = input.peers.filter(
      (peer) =>
        peer.reachable &&
        peer.environmentId !== input.selfEnvironmentId &&
        !visited.has(peer.environmentId) &&
        peer.baseUrl.trim().length > 0 &&
        peer.bearerToken.trim().length > 0,
    );
    if (reachablePeers.length === 0) return null;

    // If owner is directly linked and reachable, query owner first; otherwise relay via known reachable peers.
    const orderedPeers =
      input.ownerEnvironmentId !== undefined
        ? [
            ...reachablePeers.filter((peer) => peer.environmentId === input.ownerEnvironmentId),
            ...reachablePeers.filter((peer) => peer.environmentId !== input.ownerEnvironmentId),
          ]
        : reachablePeers;

    const coalesceKey = `${input.rootDir ?? "default"}\0${input.mediaId}\0${input.ownerEnvironmentId ?? ""}`;
    const existingFlight = inFlightPulls.get(coalesceKey);
    if (existingFlight) return existingFlight;

    const run = (async (): Promise<StoredMeshMedia | null> => {
      const fetchFn = input.fetchImpl ?? fetch;
      const timeoutMs = input.timeoutMs ?? 8_000;
      const nextVisitedHeader = [...visited].join(",");
      const nextHopsHeader = String(hops - 1);

      for (const peer of orderedPeers) {
        // Never forward to a target that's only a relay when hops === 1 and it's not the requested owner,
        // EXCEPT when hops >= 1 we still allow checking if that peer already caches the blob.
        const targetUrl = new URL(
          `/api/mesh/media/${input.mediaId}${
            input.ownerEnvironmentId
              ? `?owner=${encodeURIComponent(input.ownerEnvironmentId)}`
              : ""
          }`,
          peer.baseUrl.endsWith("/") ? peer.baseUrl : `${peer.baseUrl}/`,
        );
        try {
          const response = await fetchFn(targetUrl.toString(), {
            method: "GET",
            headers: {
              // Per-hop Peer-Link credential only — never forward caller Authorization.
              authorization: `Bearer ${peer.bearerToken}`,
              [MESH_MEDIA_HOPS_HEADER]: nextHopsHeader,
              [MESH_MEDIA_VISITED_HEADER]: nextVisitedHeader,
            },
            signal: AbortSignal.timeout(timeoutMs),
          });
          if (!response.ok) continue;

          const responseOwnerRaw = response.headers.get(MESH_MEDIA_OWNER_HEADER)?.trim();
          if (
            input.ownerEnvironmentId !== undefined &&
            responseOwnerRaw &&
            responseOwnerRaw !== input.ownerEnvironmentId
          ) {
            // Owner identity mismatch — reject and do not cache.
            continue;
          }

          const bytes = await readBoundedResponseBytes(
            response,
            input.maxBytes ?? MESH_MEDIA_MAX_BYTES,
          );
          if (!bytes) continue;
          const resolvedOwner =
            input.ownerEnvironmentId ??
            (responseOwnerRaw ? EnvironmentId.make(responseOwnerRaw) : peer.environmentId);

          // Strict verification: SHA-256 must match mediaId, magic bytes must be allowed image,
          // size must be within limit. Any failure throws and is discarded without caching.
          const ingested = await ingestMeshMediaBuffer({
            bytes,
            ownerEnvironmentId: resolvedOwner,
            declaredSha256: input.mediaId,
            source: `peer-pull:${peer.environmentId}`,
            ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
            ...(input.maxBytes === undefined ? {} : { maxBytes: input.maxBytes }),
          });
          return {
            descriptor: ingested.descriptor,
            blobPath: ingested.blobPath,
            etag: `"${ingested.descriptor.mediaId}"`,
          };
        } catch {
          // Peer unreachable, timeout, digest mismatch, or invalid MIME -> try next known peer.
          continue;
        }
      }
      return null;
    })();

    inFlightPulls.set(coalesceKey, run);
    try {
      return await run;
    } finally {
      inFlightPulls.delete(coalesceKey);
    }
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
