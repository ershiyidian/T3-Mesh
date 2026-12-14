// @effect-diagnostics nodeBuiltinImport:off abortControllerInEffect:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";
import {
  formatGenericMcpImageResult,
  MeshMediaAdapterError,
  resolveGenericMediaForConsumer,
} from "./MeshMediaAdapter.ts";
import {
  configureMeshMediaPlane,
  ingestMeshMediaFile,
  recordObservedMeshMedia,
  resetObservedMeshMediaForTests,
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

describe("MeshMediaAdapter", () => {
  it.effect(
    "resolves same-path cross-machine images by owner, materializes standard MCP image blocks only for terminal consumers, and rejects ambiguous paths",
    () =>
      Effect.gen(function* () {
        const tmpRoot = yield* Effect.promise(() =>
          NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-media-adapter-")),
        );
        const s1Dir = NodePath.join(tmpRoot, "s1", "api");
        const s2Dir = NodePath.join(tmpRoot, "s2", "api");
        const mediaRoot = NodePath.join(tmpRoot, "media");
        configureMeshMediaPlane(mediaRoot);
        resetObservedMeshMediaForTests();
        try {
          yield* Effect.promise(() => NodeFSP.mkdir(s1Dir, { recursive: true }));
          yield* Effect.promise(() => NodeFSP.mkdir(s2Dir, { recursive: true }));
          const s1File = NodePath.join(s1Dir, "shot.png");
          const s2File = NodePath.join(s2Dir, "shot.png");
          yield* Effect.promise(() => NodeFSP.writeFile(s1File, PNG_BYTES));
          yield* Effect.promise(() => NodeFSP.writeFile(s2File, JPEG_BYTES));

          const ingestedS1 = yield* Effect.promise(() =>
            ingestMeshMediaFile({
              filePath: s1File,
              ownerEnvironmentId: envS1,
              source: "view_image",
              rootDir: mediaRoot,
            }),
          );
          const ingestedS2 = yield* Effect.promise(() =>
            ingestMeshMediaFile({
              filePath: s2File,
              ownerEnvironmentId: envS2,
              source: "view_image",
              rootDir: mediaRoot,
            }),
          );

          recordObservedMeshMedia({
            scopeKey: "turn-b5",
            filePath: "/workspace/api/shot.png",
            mediaId: ingestedS1.descriptor.mediaId,
            ownerEnvironmentId: envS1,
          });
          recordObservedMeshMedia({
            scopeKey: "turn-b5",
            filePath: "/workspace/api/shot.png",
            mediaId: ingestedS2.descriptor.mediaId,
            ownerEnvironmentId: envS2,
          });

          const ambiguous = yield* Effect.result(
            resolveGenericMediaForConsumer({
              target: {
                kind: "observed-path",
                scopeKey: "turn-b5",
                filePath: "/workspace/api/shot.png",
              },
              materializeBytes: true,
              rootDir: mediaRoot,
            }),
          );
          expect(Result.isFailure(ambiguous)).toBe(true);
          if (Result.isFailure(ambiguous)) {
            expect(ambiguous.failure).toBeInstanceOf(MeshMediaAdapterError);
            expect(ambiguous.failure.code).toBe("ambiguous_path");
          }

          const refOnly = yield* resolveGenericMediaForConsumer({
            target: {
              kind: "observed-path",
              scopeKey: "turn-b5",
              filePath: "/workspace/api/shot.png",
              ownerEnvironmentId: envS1,
            },
            materializeBytes: false,
            rootDir: mediaRoot,
          });
          expect(refOnly.media.mediaId).toBe(ingestedS1.descriptor.mediaId);
          expect(refOnly.media.ownerEnvironmentId).toBe(envS1);
          expect(refOnly.contentBlock).toBeUndefined();
          expect(refOnly.inlineBytesMaterialized).toBe(0);
          expect(formatGenericMcpImageResult(refOnly).content).toEqual([]);

          const terminalS1 = yield* resolveGenericMediaForConsumer({
            target: {
              kind: "observed-path",
              scopeKey: "turn-b5",
              filePath: "/workspace/api/shot.png",
              ownerEnvironmentId: envS1,
            },
            materializeBytes: true,
            rootDir: mediaRoot,
          });
          expect(terminalS1.inlineBytesMaterialized).toBe(PNG_BYTES.byteLength);
          expect(terminalS1.contentBlock?.type).toBe("image");
          expect(terminalS1.contentBlock?.mimeType).toBe("image/png");
          expect(
            Buffer.from(terminalS1.contentBlock!.data, "base64").equals(Buffer.from(PNG_BYTES)),
          ).toBe(true);

          const terminalS2 = yield* resolveGenericMediaForConsumer({
            target: { kind: "media-ref", ref: ingestedS2.url },
            materializeBytes: true,
            rootDir: mediaRoot,
          });
          expect(terminalS2.media.ownerEnvironmentId).toBe(envS2);
          expect(terminalS2.contentBlock?.mimeType).toBe("image/jpeg");
          expect(
            Buffer.from(terminalS2.contentBlock!.data, "base64").equals(Buffer.from(JPEG_BYTES)),
          ).toBe(true);
          const mcpFormatted = formatGenericMcpImageResult(terminalS2);
          expect(mcpFormatted.content).toHaveLength(1);
          expect(mcpFormatted.structuredContent.meshMedia.url).toBe(ingestedS2.url);
        } finally {
          resetObservedMeshMediaForTests();
          yield* Effect.promise(() => NodeFSP.rm(tmpRoot, { recursive: true, force: true }));
        }
      }),
  );

  it.effect("enforces maxInlineBytes and AbortSignal cancellation", () =>
    Effect.gen(function* () {
      const tmpRoot = yield* Effect.promise(() =>
        NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-media-adapter-guard-")),
      );
      const filePath = NodePath.join(tmpRoot, "sample.png");
      const mediaRoot = NodePath.join(tmpRoot, "media");
      configureMeshMediaPlane(mediaRoot);
      try {
        yield* Effect.promise(() => NodeFSP.writeFile(filePath, PNG_BYTES));

        const tooLarge = yield* Effect.result(
          resolveGenericMediaForConsumer({
            target: {
              kind: "workspace-file",
              ownerEnvironmentId: envS1,
              filePath,
            },
            materializeBytes: true,
            maxInlineBytes: 10,
            rootDir: mediaRoot,
          }),
        );
        expect(Result.isFailure(tooLarge)).toBe(true);
        if (Result.isFailure(tooLarge)) {
          expect(tooLarge.failure.code).toBe("payload_too_large");
        }

        const controller = new AbortController();
        controller.abort();
        const aborted = yield* Effect.result(
          resolveGenericMediaForConsumer({
            target: {
              kind: "workspace-file",
              ownerEnvironmentId: envS1,
              filePath,
            },
            materializeBytes: true,
            rootDir: mediaRoot,
            signal: controller.signal,
          }),
        );
        expect(Result.isFailure(aborted)).toBe(true);
        if (Result.isFailure(aborted)) {
          expect(aborted.failure.code).toBe("aborted");
        }
      } finally {
        yield* Effect.promise(() => NodeFSP.rm(tmpRoot, { recursive: true, force: true }));
      }
    }),
  );
});
