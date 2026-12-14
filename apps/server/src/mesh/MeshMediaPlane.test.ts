// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { EnvironmentId, formatMeshMediaRef, parseMeshMediaRef } from "@t3tools/contracts";
import { afterEach, beforeEach, describe, expect, it } from "vite-plus/test";
import {
  configureMeshMediaPlane,
  detectAllowedImageMime,
  ingestMeshMediaBase64,
  ingestMeshMediaBuffer,
  ingestMeshMediaFile,
  listObservedMeshMedia,
  readMeshMedia,
  readMeshMediaBytes,
  recordObservedMeshMedia,
  resetObservedMeshMediaForTests,
  resolveObservedMeshMedia,
  rewriteObservedMediaMarkdown,
} from "./MeshMediaPlane.ts";

const PNG_BYTES = Uint8Array.from([
  0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
  0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
  0xde, 0x00, 0x00, 0x00, 0x0c, 0x49, 0x44, 0x41, 0x54, 0x08, 0xd7, 0x63, 0xf8, 0xcf, 0xc0, 0x00,
  0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xdd, 0x8d, 0xb0, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e,
  0x44, 0xae, 0x42, 0x60, 0x82,
]);

const JPEG_BYTES = Uint8Array.from([
  0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 0x4a, 0x46, 0x49, 0x46, 0x00, 0x01, 0xff, 0xd9,
]);

const envS1 = EnvironmentId.make("env-s1");
const envS2 = EnvironmentId.make("env-s2");
let stateDir: string;

beforeEach(async () => {
  stateDir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-media-test-"));
  configureMeshMediaPlane(stateDir);
  resetObservedMeshMediaForTests();
});

afterEach(async () => {
  resetObservedMeshMediaForTests();
  await NodeFSP.rm(stateDir, { recursive: true, force: true });
});

describe("MeshMediaPlane", () => {
  it("ingests binary and base64 images with content-addressed deduplication and safe path isolation", async () => {
    const first = await ingestMeshMediaBuffer({
      bytes: PNG_BYTES,
      ownerEnvironmentId: envS1,
      fileName: "../../../../etc/passwd.png",
      source: "view_image",
    });
    expect(first.deduplicated).toBe(false);
    expect(first.descriptor.mediaId).toMatch(/^sha256-[0-9a-f]{64}$/);
    expect(first.descriptor.mimeType).toBe("image/png");
    expect(first.descriptor.fileName).toBe("passwd.png");
    expect(first.blobPath.startsWith(NodePath.join(stateDir, "mesh-media", "blobs"))).toBe(true);

    const parsed = parseMeshMediaRef(first.url);
    expect(parsed).toEqual({
      mediaId: first.descriptor.mediaId,
      ownerEnvironmentId: envS1,
    });
    expect(
      formatMeshMediaRef({ mediaId: first.descriptor.mediaId, ownerEnvironmentId: envS1 }),
    ).toBe(first.url);

    const second = await ingestMeshMediaBase64({
      base64: `data:image/png;base64,${Buffer.from(PNG_BYTES).toString("base64")}`,
      ownerEnvironmentId: envS1,
    });
    expect(second.deduplicated).toBe(true);
    expect(second.descriptor.mediaId).toBe(first.descriptor.mediaId);

    const loaded = await readMeshMedia(first.descriptor.mediaId);
    expect(loaded?.descriptor.mediaId).toBe(first.descriptor.mediaId);
    expect(loaded?.etag).toBe(`"${first.descriptor.mediaId}"`);
  });

  it("rejects empty payloads, oversized payloads, SVG/active content, MIME spoofing, and digest mismatch", async () => {
    await expect(
      ingestMeshMediaBuffer({ bytes: new Uint8Array(0), ownerEnvironmentId: envS1 }),
    ).rejects.toMatchObject({ code: "empty_payload" });

    await expect(
      ingestMeshMediaBuffer({ bytes: PNG_BYTES, ownerEnvironmentId: envS1, maxBytes: 10 }),
    ).rejects.toMatchObject({ code: "payload_too_large" });

    const svgBytes = new TextEncoder().encode(
      '<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>',
    );
    expect(detectAllowedImageMime(svgBytes)).toBeNull();
    await expect(
      ingestMeshMediaBuffer({
        bytes: svgBytes,
        ownerEnvironmentId: envS1,
        declaredMimeType: "image/png",
      }),
    ).rejects.toMatchObject({ code: "unsupported_mime" });

    await expect(
      ingestMeshMediaBuffer({
        bytes: PNG_BYTES,
        ownerEnvironmentId: envS1,
        declaredMimeType: "image/jpeg",
      }),
    ).rejects.toMatchObject({ code: "mime_mismatch" });

    await expect(
      ingestMeshMediaBuffer({
        bytes: PNG_BYTES,
        ownerEnvironmentId: envS1,
        declaredSha256: "0".repeat(64),
      }),
    ).rejects.toMatchObject({ code: "digest_mismatch" });

    const tmpEntries = await NodeFSP.readdir(NodePath.join(stateDir, "mesh-media", "tmp")).catch(
      () => [],
    );
    expect(tmpEntries).toEqual([]);
  });

  it("ingests files from /tmp and rewrites only observed Markdown image references (including spaces and parens)", async () => {
    const tmpImgDir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "vicor-tikz-"));
    const figPath = NodePath.join(tmpImgDir, "fig2 (v2) preview.png");
    const unviewedPath = NodePath.join(tmpImgDir, "unviewed.jpg");
    try {
      await NodeFSP.writeFile(figPath, PNG_BYTES);
      await NodeFSP.writeFile(unviewedPath, JPEG_BYTES);

      const ingested = await ingestMeshMediaFile({
        filePath: figPath,
        ownerEnvironmentId: envS1,
        source: "view_image",
      });
      recordObservedMeshMedia({
        scopeKey: "turn-1",
        filePath: figPath,
        mediaId: ingested.descriptor.mediaId,
        ownerEnvironmentId: envS1,
      });

      const observed = listObservedMeshMedia("turn-1");
      const md = [
        `![fig2](<${figPath}>)`,
        `![short](fig2 (v2) preview.png "Title")`,
        `![unviewed](<${unviewedPath}>)`,
        `![external](https://example.com/ok.png)`,
      ].join("\n");

      const rewritten = rewriteObservedMediaMarkdown(md, observed);
      expect(rewritten).toContain(`![fig2](${ingested.url})`);
      expect(rewritten).toContain(`![short](${ingested.url} "Title")`);
      expect(rewritten).toContain(`![unviewed](<${unviewedPath}>)`);
      expect(rewritten).toContain(`![external](https://example.com/ok.png)`);
    } finally {
      await NodeFSP.rm(tmpImgDir, { recursive: true, force: true });
    }
  });

  it("handles concurrent writes of the same blob atomically without corruption", async () => {
    const results = await Promise.all(
      Array.from({ length: 8 }, (_, idx) =>
        ingestMeshMediaBuffer({
          bytes: PNG_BYTES,
          ownerEnvironmentId: envS1,
          fileName: `concurrent-${idx}.png`,
        }),
      ),
    );
    const ids = new Set(results.map((r) => r.descriptor.mediaId));
    expect(ids.size).toBe(1);
    const stored = await readMeshMedia(results[0]!.descriptor.mediaId);
    expect(stored?.descriptor.byteLength).toBe(PNG_BYTES.byteLength);
  });

  it("rejects HTML active content and enforces the real 25 MiB default size limit", async () => {
    await expect(
      ingestMeshMediaBuffer({
        bytes: Buffer.from(
          "<!doctype html><html><body><script>alert(1)</script></body></html>",
          "utf8",
        ),
        ownerEnvironmentId: envS1,
        declaredMimeType: "text/html",
      }),
    ).rejects.toMatchObject({ code: "unsupported_mime" });

    const over25MiB = Buffer.alloc(25 * 1024 * 1024 + 1);
    over25MiB.set(PNG_BYTES, 0);
    await expect(
      ingestMeshMediaBuffer({
        bytes: over25MiB,
        ownerEnvironmentId: envS1,
      }),
    ).rejects.toMatchObject({ code: "payload_too_large" });
  });

  it("does not rewrite Markdown image syntax inside fenced code blocks, inline code spans, or escaped \\![ sequences", async () => {
    const ingested = await ingestMeshMediaBuffer({
      bytes: PNG_BYTES,
      ownerEnvironmentId: envS1,
      fileName: "fig2.png",
    });
    const observed = [
      recordObservedMeshMedia({
        scopeKey: "turn-code-guard",
        filePath: "/tmp/fig2.png",
        mediaId: ingested.descriptor.mediaId,
        ownerEnvironmentId: envS1,
      }),
    ];
    const md = [
      "Real image: ![fig](/tmp/fig2.png)",
      "Inline code: `![fig](/tmp/fig2.png)` and ``![fig](fig2.png)``",
      "Escaped: \\![fig](/tmp/fig2.png)",
      "```markdown",
      "![inside-fence](/tmp/fig2.png)",
      "```",
      "~~~md",
      "![inside-tilde](/tmp/fig2.png)",
      "~~~",
      "After fence: ![after](fig2.png)",
    ].join("\n");

    const out = rewriteObservedMediaMarkdown(md, observed);
    expect(out).toContain(`Real image: ![fig](${ingested.url})`);
    expect(out).toContain("Inline code: `![fig](/tmp/fig2.png)` and ``![fig](fig2.png)``");
    expect(out).toContain("Escaped: \\![fig](/tmp/fig2.png)");
    expect(out).toContain("![inside-fence](/tmp/fig2.png)");
    expect(out).toContain("![inside-tilde](/tmp/fig2.png)");
    expect(out).toContain(`After fence: ![after](${ingested.url})`);
  });

  it("preserves blockquote code fences, HTML comments, and fences after backslash-LF/CRLF", async () => {
    const ingested = await ingestMeshMediaBuffer({
      bytes: PNG_BYTES,
      ownerEnvironmentId: envS1,
      fileName: "fig2.png",
    });
    const observed = [
      recordObservedMeshMedia({
        scopeKey: "turn-quote-fence",
        filePath: "/tmp/fig2.png",
        mediaId: ingested.descriptor.mediaId,
        ownerEnvironmentId: envS1,
      }),
    ];
    const md =
      "Real: ![ok](/tmp/fig2.png)\\\n" +
      "~~~md\n" +
      "![fence-lf](/tmp/fig2.png)\n" +
      "~~~\n" +
      "Trail\\\r\n" +
      "> ~~~md\r\n" +
      "> ![quote-crlf](/tmp/fig2.png)\r\n" +
      "> ~~~\r\n" +
      "<!-- ![comment](/tmp/fig2.png) -->\n" +
      "Final: ![end](fig2.png)";

    const out = rewriteObservedMediaMarkdown(md, observed);
    expect(out).toContain(`Real: ![ok](${ingested.url})\\\n`);
    expect(out).toContain("![fence-lf](/tmp/fig2.png)");
    expect(out).toContain("> ![quote-crlf](/tmp/fig2.png)");
    expect(out).toContain("<!-- ![comment](/tmp/fig2.png) -->");
    expect(out).toContain(`Final: ![end](${ingested.url})`);
  });

  it("does not allow a blockquote-prefixed fence line inside a plain fence to close the plain fence", async () => {
    const ingested = await ingestMeshMediaBuffer({
      bytes: PNG_BYTES,
      ownerEnvironmentId: envS1,
      fileName: "fig2.png",
    });
    const observed = [
      recordObservedMeshMedia({
        scopeKey: "turn-nested-quote-fence",
        filePath: "/tmp/fig2.png",
        mediaId: ingested.descriptor.mediaId,
        ownerEnvironmentId: envS1,
      }),
    ];
    const md = [
      "```md",
      "> ```",
      "![still-in-code](/tmp/fig2.png)",
      "```",
      "Outside: ![outside](/tmp/fig2.png)",
    ].join("\n");

    const out = rewriteObservedMediaMarkdown(md, observed);
    expect(out).toContain("![still-in-code](/tmp/fig2.png)");
    expect(out).toContain(`Outside: ![outside](${ingested.url})`);
  });

  it("isolates identical absolute paths across machines by owner and refuses ambiguous rewrites", async () => {
    const ingestedS1 = await ingestMeshMediaBuffer({
      bytes: PNG_BYTES,
      ownerEnvironmentId: envS1,
      fileName: "screenshot.png",
    });
    const ingestedS2 = await ingestMeshMediaBuffer({
      bytes: JPEG_BYTES,
      ownerEnvironmentId: envS2,
      fileName: "screenshot.png",
    });

    recordObservedMeshMedia({
      scopeKey: "turn-same-path",
      filePath: "/workspace/api/screenshot.png",
      mediaId: ingestedS1.descriptor.mediaId,
      ownerEnvironmentId: envS1,
    });
    recordObservedMeshMedia({
      scopeKey: "turn-same-path",
      filePath: "/workspace/api/screenshot.png",
      mediaId: ingestedS2.descriptor.mediaId,
      ownerEnvironmentId: envS2,
    });

    const observed = listObservedMeshMedia("turn-same-path");
    expect(observed).toHaveLength(2);

    const ambiguous = resolveObservedMeshMedia({
      scopeKey: "turn-same-path",
      filePath: "/workspace/api/screenshot.png",
    });
    expect(ambiguous.status).toBe("ambiguous");

    const resolvedS1 = resolveObservedMeshMedia({
      scopeKey: "turn-same-path",
      filePath: "/workspace/api/screenshot.png",
      ownerEnvironmentId: envS1,
    });
    expect(resolvedS1.status).toBe("matched");
    if (resolvedS1.status === "matched") {
      expect(resolvedS1.entry.mediaId).toBe(ingestedS1.descriptor.mediaId);
      expect(resolvedS1.entry.ownerEnvironmentId).toBe(envS1);
    }

    const resolvedS2 = resolveObservedMeshMedia({
      scopeKey: "turn-same-path",
      filePath: "/workspace/api/screenshot.png",
      ownerEnvironmentId: envS2,
    });
    expect(resolvedS2.status).toBe("matched");
    if (resolvedS2.status === "matched") {
      expect(resolvedS2.entry.mediaId).toBe(ingestedS2.descriptor.mediaId);
      expect(resolvedS2.entry.ownerEnvironmentId).toBe(envS2);
    }

    const md = "![shot](/workspace/api/screenshot.png)";
    expect(rewriteObservedMediaMarkdown(md, observed)).toBe(md);
    expect(rewriteObservedMediaMarkdown(md, observed, { ownerEnvironmentId: envS1 })).toBe(
      `![shot](${ingestedS1.url})`,
    );
    expect(rewriteObservedMediaMarkdown(md, observed, { ownerEnvironmentId: envS2 })).toBe(
      `![shot](${ingestedS2.url})`,
    );
  });

  it("enforces expectedOwnerEnvironmentId and AbortSignal in readMeshMediaBytes and ingestMeshMediaFile", async () => {
    const ingested = await ingestMeshMediaBuffer({
      bytes: PNG_BYTES,
      ownerEnvironmentId: envS1,
      fileName: "owned.png",
    });
    expect(
      await readMeshMedia(ingested.descriptor.mediaId, { expectedOwnerEnvironmentId: envS2 }),
    ).toBeNull();
    const loaded = await readMeshMediaBytes(ingested.descriptor.mediaId, {
      expectedOwnerEnvironmentId: envS1,
    });
    expect(loaded?.stored.descriptor.mediaId).toBe(ingested.descriptor.mediaId);
    expect(Buffer.from(loaded!.bytes).equals(Buffer.from(PNG_BYTES))).toBe(true);

    const aborted = new AbortController();
    aborted.abort(new Error("cancelled"));
    await expect(
      readMeshMediaBytes(ingested.descriptor.mediaId, { signal: aborted.signal }),
    ).rejects.toThrow("cancelled");
    await expect(
      ingestMeshMediaFile({
        filePath: ingested.blobPath,
        ownerEnvironmentId: envS1,
        signal: aborted.signal,
      }),
    ).rejects.toThrow("cancelled");
  });
});
