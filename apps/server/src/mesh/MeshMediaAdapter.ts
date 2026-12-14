// @effect-diagnostics nodeBuiltinImport:off extendsNativeError:off
import * as NodeFSP from "node:fs/promises";
import {
  type EnvironmentId,
  formatMeshMediaRef,
  isMeshMediaId,
  MESH_MEDIA_MAX_BYTES,
  type MeshMediaAllowedMime,
  type MeshMediaId,
  parseMeshMediaRef,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as MeshMediaHost from "./MeshMediaHost.ts";
import {
  ingestMeshMediaFile,
  MeshMediaError,
  resolveObservedMeshMedia,
  type StoredMeshMedia,
} from "./MeshMediaPlane.ts";
import type { MeshMediaPeerTarget, MeshMediaTransferRecord } from "./MeshMediaTransport.ts";

export class MeshMediaAdapterError extends Error {
  readonly code:
    | "invalid_reference"
    | "ambiguous_path"
    | "not_found"
    | "payload_too_large"
    | "aborted"
    | "internal_error";

  constructor(code: MeshMediaAdapterError["code"], message: string) {
    super(message);
    this.name = "MeshMediaAdapterError";
    this.code = code;
  }
}

export type MeshMediaReferenceInput =
  | { readonly kind: "media-ref"; readonly ref: string }
  | {
      readonly kind: "media-id";
      readonly mediaId: MeshMediaId;
      readonly ownerEnvironmentId?: EnvironmentId;
    }
  | {
      readonly kind: "observed-path";
      readonly scopeKey: string;
      readonly filePath: string;
      readonly ownerEnvironmentId?: EnvironmentId;
      readonly cwd?: string | null;
    }
  | {
      readonly kind: "workspace-file";
      readonly ownerEnvironmentId: EnvironmentId;
      readonly filePath: string;
      readonly source?: string;
    };

export interface GenericMcpImageContentBlock {
  readonly type: "image";
  readonly data: string;
  readonly mimeType: MeshMediaAllowedMime;
}

export interface GenericMeshMediaSummary {
  readonly mediaId: MeshMediaId;
  readonly ownerEnvironmentId: EnvironmentId;
  readonly mimeType: MeshMediaAllowedMime;
  readonly byteLength: number;
  readonly url: string;
  readonly fileName?: string;
}

export interface ResolvedGenericMedia {
  readonly media: GenericMeshMediaSummary;
  readonly contentBlock?: GenericMcpImageContentBlock;
  readonly inlineBytesMaterialized: number;
}

export interface ResolveGenericMediaInput {
  readonly target: MeshMediaReferenceInput;
  readonly materializeBytes?: boolean;
  readonly maxInlineBytes?: number;
  readonly rootDir?: string;
  readonly stateDir?: string;
  readonly signal?: AbortSignal;
  readonly fetchImpl?: typeof fetch;
  readonly onTransfer?: (record: MeshMediaTransferRecord) => void;
  readonly peersOverride?: ReadonlyArray<MeshMediaPeerTarget>;
  readonly resolveStoredMedia?: (input: {
    readonly mediaId: MeshMediaId;
    readonly ownerEnvironmentId?: EnvironmentId;
    readonly rootDir?: string;
    readonly stateDir?: string;
    readonly signal?: AbortSignal;
    readonly fetchImpl?: typeof fetch;
    readonly onTransfer?: (record: MeshMediaTransferRecord) => void;
    readonly peersOverride?: ReadonlyArray<MeshMediaPeerTarget>;
  }) => Effect.Effect<StoredMeshMedia | null>;
}

function isAbortError(cause: unknown, signal?: AbortSignal): boolean {
  if (signal?.aborted) return true;
  return cause instanceof Error && cause.name === "AbortError";
}

function toSummary(stored: StoredMeshMedia): GenericMeshMediaSummary {
  return {
    mediaId: stored.descriptor.mediaId,
    ownerEnvironmentId: stored.descriptor.ownerEnvironmentId,
    mimeType: stored.descriptor.mimeType,
    byteLength: stored.descriptor.byteLength,
    url: formatMeshMediaRef({
      mediaId: stored.descriptor.mediaId,
      ownerEnvironmentId: stored.descriptor.ownerEnvironmentId,
    }),
    ...(stored.descriptor.fileName ? { fileName: stored.descriptor.fileName } : {}),
  };
}

export const resolveGenericMediaForConsumer = Effect.fn("MeshMediaAdapter.resolveForConsumer")(
  function* (
    input: ResolveGenericMediaInput,
  ): Effect.fn.Return<ResolvedGenericMedia, MeshMediaAdapterError> {
    if (input.signal?.aborted) {
      return yield* Effect.fail(new MeshMediaAdapterError("aborted", "Media resolution aborted."));
    }

    let stored: StoredMeshMedia | null = null;
    if (input.target.kind === "workspace-file") {
      const target = input.target;
      const ingested = yield* Effect.tryPromise({
        try: (fiberSignal) => {
          const combinedSignal = input.signal
            ? AbortSignal.any([fiberSignal, input.signal])
            : fiberSignal;
          return ingestMeshMediaFile({
            filePath: target.filePath,
            ownerEnvironmentId: target.ownerEnvironmentId,
            source: target.source ?? "generic-media-adapter",
            ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
            signal: combinedSignal,
          });
        },
        catch: (cause) => {
          if (isAbortError(cause, input.signal)) {
            return new MeshMediaAdapterError("aborted", "Workspace media ingest aborted.");
          }
          if (cause instanceof MeshMediaError) {
            if (cause.code === "payload_too_large") {
              return new MeshMediaAdapterError("payload_too_large", cause.message);
            }
            if (cause.code === "invalid_file" || cause.code === "not_found") {
              return new MeshMediaAdapterError("not_found", cause.message);
            }
            return new MeshMediaAdapterError("invalid_reference", cause.message);
          }
          return new MeshMediaAdapterError(
            "internal_error",
            cause instanceof Error ? cause.message : String(cause),
          );
        },
      });
      stored = {
        descriptor: ingested.descriptor,
        blobPath: ingested.blobPath,
        etag: `"${ingested.descriptor.mediaId}"`,
      };
    } else {
      let mediaId: MeshMediaId;
      let ownerEnvironmentId: EnvironmentId | undefined;
      if (input.target.kind === "media-ref") {
        const parsed = parseMeshMediaRef(input.target.ref);
        if (!parsed) {
          return yield* Effect.fail(
            new MeshMediaAdapterError(
              "invalid_reference",
              `Invalid mesh media reference: ${input.target.ref}`,
            ),
          );
        }
        mediaId = parsed.mediaId;
        ownerEnvironmentId = parsed.ownerEnvironmentId;
      } else if (input.target.kind === "media-id") {
        if (!isMeshMediaId(input.target.mediaId)) {
          return yield* Effect.fail(
            new MeshMediaAdapterError(
              "invalid_reference",
              `Invalid mesh media id: ${input.target.mediaId}`,
            ),
          );
        }
        mediaId = input.target.mediaId;
        ownerEnvironmentId = input.target.ownerEnvironmentId;
      } else {
        const observed = resolveObservedMeshMedia({
          scopeKey: input.target.scopeKey,
          filePath: input.target.filePath,
          ...(input.target.ownerEnvironmentId === undefined
            ? {}
            : { ownerEnvironmentId: input.target.ownerEnvironmentId }),
          ...(input.target.cwd === undefined ? {} : { cwd: input.target.cwd }),
        });
        if (observed.status === "ambiguous") {
          return yield* Effect.fail(
            new MeshMediaAdapterError(
              "ambiguous_path",
              `Ambiguous media path "${input.target.filePath}" across ${observed.candidates.length} environments; specify ownerEnvironmentId.`,
            ),
          );
        }
        if (observed.status === "not_found") {
          return yield* Effect.fail(
            new MeshMediaAdapterError(
              "not_found",
              `Observed media not found for path: ${input.target.filePath}`,
            ),
          );
        }
        mediaId = observed.entry.mediaId;
        ownerEnvironmentId = observed.entry.ownerEnvironmentId;
      }

      const resolver = input.resolveStoredMedia ?? MeshMediaHost.resolveMeshMedia;
      stored = yield* resolver({
        mediaId,
        ...(ownerEnvironmentId === undefined ? {} : { ownerEnvironmentId }),
        ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
        ...(input.stateDir === undefined ? {} : { stateDir: input.stateDir }),
        ...(input.signal === undefined ? {} : { signal: input.signal }),
        ...(input.fetchImpl === undefined ? {} : { fetchImpl: input.fetchImpl }),
        ...(input.onTransfer === undefined ? {} : { onTransfer: input.onTransfer }),
        ...(input.peersOverride === undefined ? {} : { peersOverride: input.peersOverride }),
      });
    }

    if (input.signal?.aborted) {
      return yield* Effect.fail(new MeshMediaAdapterError("aborted", "Media resolution aborted."));
    }
    if (!stored) {
      return yield* Effect.fail(new MeshMediaAdapterError("not_found", "Mesh media not found."));
    }

    const media = toSummary(stored);
    if (input.materializeBytes !== true) {
      return {
        media,
        inlineBytesMaterialized: 0,
      };
    }

    const maxInlineBytes = input.maxInlineBytes ?? MESH_MEDIA_MAX_BYTES;
    if (stored.descriptor.byteLength > maxInlineBytes) {
      return yield* Effect.fail(
        new MeshMediaAdapterError(
          "payload_too_large",
          `Media size (${stored.descriptor.byteLength} bytes) exceeds inline consumer limit (${maxInlineBytes} bytes).`,
        ),
      );
    }

    const blobPath = stored.blobPath;
    const rawBytes = yield* Effect.tryPromise({
      try: (fiberSignal) => {
        const combinedSignal = input.signal
          ? AbortSignal.any([fiberSignal, input.signal])
          : fiberSignal;
        return NodeFSP.readFile(blobPath, { signal: combinedSignal });
      },
      catch: (cause) =>
        isAbortError(cause, input.signal)
          ? new MeshMediaAdapterError("aborted", "Media materialization aborted.")
          : new MeshMediaAdapterError(
              "internal_error",
              cause instanceof Error ? cause.message : String(cause),
            ),
    });

    return {
      media,
      contentBlock: {
        type: "image",
        data: Buffer.from(rawBytes).toString("base64"),
        mimeType: stored.descriptor.mimeType,
      },
      inlineBytesMaterialized: rawBytes.byteLength,
    };
  },
);

export function formatGenericMcpImageResult(resolved: ResolvedGenericMedia): {
  readonly content: ReadonlyArray<GenericMcpImageContentBlock>;
  readonly structuredContent: { readonly meshMedia: GenericMeshMediaSummary };
} {
  return {
    content: resolved.contentBlock ? [resolved.contentBlock] : [],
    structuredContent: {
      meshMedia: resolved.media,
    },
  };
}
