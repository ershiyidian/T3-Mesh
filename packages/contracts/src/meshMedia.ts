import * as Schema from "effect/Schema";
import { EnvironmentId, TrimmedNonEmptyString } from "./baseSchemas.ts";

export const MESH_MEDIA_ID_PATTERN = /^sha256-[0-9a-f]{64}$/;
export const MESH_MEDIA_MAX_BYTES = 25 * 1024 * 1024;
export const MESH_MEDIA_ALLOWED_IMAGE_MIMES = [
  "image/png",
  "image/jpeg",
  "image/gif",
  "image/webp",
  "image/avif",
  "image/bmp",
] as const;

export type MeshMediaAllowedMime = (typeof MESH_MEDIA_ALLOWED_IMAGE_MIMES)[number];

export const MeshMediaId = Schema.String.check(Schema.isPattern(MESH_MEDIA_ID_PATTERN)).pipe(
  Schema.brand("MeshMediaId"),
);
export type MeshMediaId = typeof MeshMediaId.Type;

export const MeshMediaDescriptor = Schema.Struct({
  mediaId: MeshMediaId,
  ownerEnvironmentId: EnvironmentId,
  mimeType: Schema.Literals(MESH_MEDIA_ALLOWED_IMAGE_MIMES),
  byteLength: Schema.Int.check(Schema.isGreaterThan(0)),
  fileName: Schema.optionalKey(TrimmedNonEmptyString.check(Schema.isMaxLength(255))),
  source: Schema.optionalKey(TrimmedNonEmptyString.check(Schema.isMaxLength(128))),
  createdAt: Schema.Number,
});
export type MeshMediaDescriptor = typeof MeshMediaDescriptor.Type;

export interface ParsedMeshMediaRef {
  readonly mediaId: MeshMediaId;
  readonly ownerEnvironmentId?: EnvironmentId;
}

export function isMeshMediaId(value: string): value is MeshMediaId {
  return MESH_MEDIA_ID_PATTERN.test(value);
}

export function formatMeshMediaRef(input: {
  readonly mediaId: MeshMediaId;
  readonly ownerEnvironmentId?: EnvironmentId | string | null;
}): string {
  const owner = typeof input.ownerEnvironmentId === "string" ? input.ownerEnvironmentId.trim() : "";
  return owner
    ? `/api/mesh/media/${input.mediaId}?owner=${encodeURIComponent(owner)}`
    : `/api/mesh/media/${input.mediaId}`;
}

export function parseMeshMediaRef(raw: string | null | undefined): ParsedMeshMediaRef | null {
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;

  // Support t3-mesh-media://sha256-<hex>?owner=<envId>
  if (trimmed.startsWith("t3-mesh-media://")) {
    try {
      const parsed = new URL(trimmed);
      const candidate = (parsed.hostname || parsed.pathname.replace(/^\/+/, "")).trim();
      if (!isMeshMediaId(candidate)) return null;
      const owner = parsed.searchParams.get("owner")?.trim();
      return {
        mediaId: MeshMediaId.make(candidate),
        ...(owner ? { ownerEnvironmentId: EnvironmentId.make(owner) } : {}),
      };
    } catch {
      return null;
    }
  }

  // Support relative /api/mesh/media/sha256-<hex> or full http(s)://host/api/mesh/media/sha256-<hex>
  try {
    const parsed = trimmed.startsWith("/")
      ? new URL(trimmed, "http://t3-mesh.local")
      : /^https?:\/\//i.test(trimmed)
        ? new URL(trimmed)
        : null;
    if (!parsed) return null;
    const match = /^\/api\/mesh\/media\/(sha256-[0-9a-f]{64})$/.exec(parsed.pathname);
    if (!match?.[1]) return null;
    const owner = parsed.searchParams.get("owner")?.trim();
    return {
      mediaId: MeshMediaId.make(match[1]),
      ...(owner ? { ownerEnvironmentId: EnvironmentId.make(owner) } : {}),
    };
  } catch {
    return null;
  }
}
