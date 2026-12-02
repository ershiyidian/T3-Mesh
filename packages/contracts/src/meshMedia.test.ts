import { describe, expect, it } from "vite-plus/test";
import { EnvironmentId } from "./baseSchemas.ts";
import { formatMeshMediaRef, isMeshMediaId, MeshMediaId, parseMeshMediaRef } from "./meshMedia.ts";

const VALID_ID = MeshMediaId.make(
  "sha256-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
);

describe("meshMedia contracts", () => {
  it("validates canonical sha256 media IDs", () => {
    expect(isMeshMediaId(VALID_ID)).toBe(true);
    expect(isMeshMediaId("sha256-UPPERCASE")).toBe(false);
    expect(isMeshMediaId("sha256-1234")).toBe(false);
    expect(isMeshMediaId("../etc/passwd")).toBe(false);
  });

  it("formats and parses relative, absolute-origin, and scheme mesh media refs", () => {
    const envId = EnvironmentId.make("env-s1-node");
    const formatted = formatMeshMediaRef({ mediaId: VALID_ID, ownerEnvironmentId: envId });
    expect(formatted).toBe(`/api/mesh/media/${VALID_ID}?owner=env-s1-node`);

    expect(parseMeshMediaRef(formatted)).toEqual({
      mediaId: VALID_ID,
      ownerEnvironmentId: envId,
    });
    expect(
      parseMeshMediaRef(`https://gateway.local/api/mesh/media/${VALID_ID}?owner=env-s1-node#fig`),
    ).toEqual({
      mediaId: VALID_ID,
      ownerEnvironmentId: envId,
    });
    expect(parseMeshMediaRef(`t3-mesh-media://${VALID_ID}?owner=env-s1-node`)).toEqual({
      mediaId: VALID_ID,
      ownerEnvironmentId: envId,
    });
    expect(parseMeshMediaRef(`/api/mesh/media/${VALID_ID}`)).toEqual({
      mediaId: VALID_ID,
    });
    expect(parseMeshMediaRef("https://example.com/photo.png")).toBeNull();
    expect(parseMeshMediaRef("/tmp/fig2_v2.png")).toBeNull();
  });
});
