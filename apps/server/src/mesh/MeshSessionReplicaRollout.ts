// @effect-diagnostics nodeBuiltinImport:off -- SHA-256 hashing of rollout files and chunks.
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as NodeCrypto from "node:crypto";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import {
  EMPTY_SHA256,
  MeshSessionReplicaError,
  RolloutFileName,
  Sha256Hex,
  type NativeThreadId,
  type ReplicaBoundary,
  type RolloutChunkFrame,
  type RolloutTransferMode,
} from "./MeshSessionReplicaProtocol.ts";

const DEFAULT_CHUNK_SIZE_BYTES = 256 * 1024;
const matchRolloutFileName = Schema.is(RolloutFileName);
const jsonUnknownCodec = Schema.fromJsonString(Schema.Unknown);
const decodeJsonUnknown = Schema.decodeUnknownSync(jsonUnknownCodec);
const encodeJsonUnknown = Schema.encodeSync(jsonUnknownCodec);

export interface RolloutImageRef {
  readonly kind: string;
  readonly ref: string;
  readonly callId?: string;
}

export interface RolloutToolCallRef {
  readonly callId: string;
  readonly name: string;
}

export interface RolloutToolResultRef {
  readonly callId: string;
  readonly output: string;
}

export interface RolloutNativeSummary {
  readonly nativeThreadId: NativeThreadId;
  readonly cwd: string | null;
  readonly lineCount: number;
  readonly totalBytes: number;
  readonly sha256: Sha256Hex;
  readonly images: ReadonlyArray<RolloutImageRef>;
  readonly toolCalls: ReadonlyArray<RolloutToolCallRef>;
  readonly toolResults: ReadonlyArray<RolloutToolResultRef>;
  readonly completedTurnCount: number;
}

export interface RolloutTransferCursor {
  readonly rolloutFile: RolloutFileName;
  readonly generation: number;
  readonly confirmedBytes: number;
  readonly confirmedSha256: Sha256Hex;
}

export interface RolloutTransferPlan {
  readonly rolloutFile: RolloutFileName;
  readonly mode: RolloutTransferMode;
  readonly generation: number;
  readonly baseOffsetBytes: number;
  readonly basePrefixSha256: Sha256Hex;
  readonly payloadStartOffset: number;
  readonly payloadLength: number;
  readonly totalBytes: number;
  readonly finalSha256: Sha256Hex;
  readonly summary: RolloutNativeSummary;
  readonly resetReason: "initial" | "file_changed" | "truncated" | "prefix_mismatch" | null;
}

export function sha256Hex(bytes: Uint8Array): Sha256Hex {
  return NodeCrypto.createHash("sha256").update(bytes).digest("hex") as Sha256Hex;
}

export function parseRolloutDateSegments(
  rolloutFile: RolloutFileName,
): readonly [string, string, string] {
  const datePart = rolloutFile.slice("rollout-".length, "rollout-".length + 10);
  const parts = datePart.split("-");
  return [parts[0] ?? "1970", parts[1] ?? "01", parts[2] ?? "01"];
}

export function resolveCodexRolloutPath(
  path: Path.Path,
  codexHome: string,
  rolloutFile: RolloutFileName,
): string {
  const [year, month, day] = parseRolloutDateSegments(rolloutFile);
  return path.join(codexHome, "sessions", year, month, day, rolloutFile);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function collectImagesFromValue(
  value: unknown,
  out: Array<RolloutImageRef>,
  callId?: string,
): void {
  if (Array.isArray(value)) {
    for (const item of value) {
      collectImagesFromValue(item, out, callId);
    }
    return;
  }
  if (!isRecord(value)) return;
  const type = typeof value.type === "string" ? value.type : "";
  if (
    type === "input_image" ||
    type === "image_url" ||
    type === "local_image" ||
    type === "image" ||
    type === "imageView" ||
    type === "image_view"
  ) {
    const directRef =
      typeof value.image_url === "string"
        ? value.image_url
        : typeof value.url === "string"
          ? value.url
          : typeof value.path === "string"
            ? value.path
            : typeof value.mediaId === "string"
              ? value.mediaId
              : isRecord(value.image_url) && typeof value.image_url.url === "string"
                ? value.image_url.url
                : null;
    if (directRef !== null && directRef.length > 0) {
      out.push({
        kind: type,
        ref: directRef,
        ...(callId === undefined ? {} : { callId }),
      });
    }
  }
  for (const [key, nested] of Object.entries(value)) {
    if (key === "content" || key === "items" || key === "attachments" || key === "output") {
      collectImagesFromValue(nested, out, callId);
    }
  }
}

export function validateRolloutBytes(
  bytes: Uint8Array,
  expectedNativeThreadId: NativeThreadId,
): Effect.Effect<RolloutNativeSummary, MeshSessionReplicaError> {
  return Effect.try({
    try: () => {
      const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
      const rawLines = text.split(/\r?\n/u).filter((line) => line.trim().length > 0);
      if (rawLines.length === 0) {
        throw new Error("Rollout file is empty.");
      }
      let headerId: string | null = null;
      let cwd: string | null = null;
      const images: Array<RolloutImageRef> = [];
      const toolCalls: Array<RolloutToolCallRef> = [];
      const toolResults: Array<RolloutToolResultRef> = [];
      let completedTurnCount = 0;

      for (let index = 0; index < rawLines.length; index += 1) {
        const parsed = decodeJsonUnknown(rawLines[index]!);
        if (!isRecord(parsed)) {
          throw new Error(`Rollout line ${index + 1} is not a JSON object.`);
        }
        const recordType = typeof parsed.type === "string" ? parsed.type : "";
        const payload = isRecord(parsed.payload) ? parsed.payload : null;
        if (index === 0) {
          if (recordType !== "session_meta" || payload === null || typeof payload.id !== "string") {
            throw new Error("Rollout line 1 must be a valid session_meta header.");
          }
          headerId = payload.id;
          if (typeof payload.cwd === "string" && payload.cwd.length > 0) {
            cwd = payload.cwd;
          }
        }
        if (recordType === "response_item" && payload !== null) {
          const itemType = typeof payload.type === "string" ? payload.type : "";
          const callId =
            typeof payload.call_id === "string"
              ? payload.call_id
              : typeof payload.id === "string"
                ? payload.id
                : undefined;
          if (
            itemType === "function_call" ||
            itemType === "custom_tool_call" ||
            itemType === "local_shell_call"
          ) {
            const name =
              typeof payload.name === "string"
                ? payload.name
                : itemType === "local_shell_call"
                  ? "local_shell"
                  : itemType;
            if (callId !== undefined) {
              toolCalls.push({ callId, name });
            }
          } else if (
            itemType === "function_call_output" ||
            itemType === "custom_tool_call_output"
          ) {
            const output =
              typeof payload.output === "string"
                ? payload.output
                : encodeJsonUnknown(payload.output ?? "");
            if (callId !== undefined) {
              toolResults.push({ callId, output });
            }
            collectImagesFromValue(payload.output, images, callId);
          } else if (itemType === "message") {
            collectImagesFromValue(payload.content, images);
          } else if (itemType === "image_view" || itemType === "imageView") {
            collectImagesFromValue(payload, images, callId);
          }
        } else if (recordType === "event_msg" && payload !== null) {
          const eventType = typeof payload.type === "string" ? payload.type : "";
          if (eventType === "turn_complete" || eventType === "task_complete") {
            completedTurnCount += 1;
          }
          collectImagesFromValue(payload, images);
        } else if (recordType === "turn_context" && payload !== null) {
          if (cwd === null && typeof payload.cwd === "string" && payload.cwd.length > 0) {
            cwd = payload.cwd;
          }
        }
      }

      if (headerId !== expectedNativeThreadId) {
        throw new Error(
          `Rollout session_meta id mismatch: expected ${expectedNativeThreadId}, got ${headerId ?? "null"}.`,
        );
      }

      return {
        nativeThreadId: expectedNativeThreadId,
        cwd,
        lineCount: rawLines.length,
        totalBytes: bytes.byteLength,
        sha256: sha256Hex(bytes),
        images,
        toolCalls,
        toolResults,
        completedTurnCount,
      };
    },
    catch: (cause) =>
      new MeshSessionReplicaError({
        stage: "inspect",
        reason: cause instanceof Error ? cause.message : "Invalid rollout file content.",
        cause,
      }),
  });
}

export const inspectRolloutFile = Effect.fn("MeshSessionReplica.inspectRolloutFile")(
  function* (input: {
    readonly filePath: string;
    readonly expectedNativeThreadId: NativeThreadId;
  }) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fileName = path.basename(input.filePath);
    if (
      !matchRolloutFileName(fileName) ||
      !fileName.endsWith(`-${input.expectedNativeThreadId}.jsonl`)
    ) {
      return yield* new MeshSessionReplicaError({
        stage: "inspect",
        reason: "Rollout filename does not match expected Codex native thread id.",
      });
    }
    const bytes = yield* fs.readFile(input.filePath).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "inspect",
            reason: "Could not read rollout file.",
            cause,
          }),
      ),
    );
    const summary = yield* validateRolloutBytes(bytes, input.expectedNativeThreadId);
    return {
      rolloutFile: fileName,
      bytes,
      summary,
    };
  },
);

export function planRolloutTransferFromSnapshot(input: {
  readonly rolloutFile: RolloutFileName;
  readonly bytes: Uint8Array;
  readonly summary: RolloutNativeSummary;
  readonly cursor: RolloutTransferCursor | null;
}): { readonly plan: RolloutTransferPlan; readonly bytes: Uint8Array } {
  const { rolloutFile, bytes, summary, cursor } = input;
  if (cursor === null) {
    return {
      plan: {
        rolloutFile,
        mode: "baseline",
        generation: 1,
        baseOffsetBytes: 0,
        basePrefixSha256: EMPTY_SHA256,
        payloadStartOffset: 0,
        payloadLength: bytes.byteLength,
        totalBytes: bytes.byteLength,
        finalSha256: summary.sha256,
        summary,
        resetReason: "initial",
      } satisfies RolloutTransferPlan,
      bytes,
    };
  }
  if (cursor.rolloutFile !== rolloutFile) {
    return {
      plan: {
        rolloutFile,
        mode: "baseline",
        generation: cursor.generation + 1,
        baseOffsetBytes: 0,
        basePrefixSha256: EMPTY_SHA256,
        payloadStartOffset: 0,
        payloadLength: bytes.byteLength,
        totalBytes: bytes.byteLength,
        finalSha256: summary.sha256,
        summary,
        resetReason: "file_changed",
      } satisfies RolloutTransferPlan,
      bytes,
    };
  }
  if (bytes.byteLength < cursor.confirmedBytes) {
    return {
      plan: {
        rolloutFile,
        mode: "baseline",
        generation: cursor.generation + 1,
        baseOffsetBytes: 0,
        basePrefixSha256: EMPTY_SHA256,
        payloadStartOffset: 0,
        payloadLength: bytes.byteLength,
        totalBytes: bytes.byteLength,
        finalSha256: summary.sha256,
        summary,
        resetReason: "truncated",
      } satisfies RolloutTransferPlan,
      bytes,
    };
  }
  const actualPrefixSha256 = sha256Hex(bytes.subarray(0, cursor.confirmedBytes));
  if (actualPrefixSha256 !== cursor.confirmedSha256) {
    return {
      plan: {
        rolloutFile,
        mode: "baseline",
        generation: cursor.generation + 1,
        baseOffsetBytes: 0,
        basePrefixSha256: EMPTY_SHA256,
        payloadStartOffset: 0,
        payloadLength: bytes.byteLength,
        totalBytes: bytes.byteLength,
        finalSha256: summary.sha256,
        summary,
        resetReason: "prefix_mismatch",
      } satisfies RolloutTransferPlan,
      bytes,
    };
  }
  return {
    plan: {
      rolloutFile,
      mode: "delta",
      generation: cursor.generation,
      baseOffsetBytes: cursor.confirmedBytes,
      basePrefixSha256: cursor.confirmedSha256,
      payloadStartOffset: cursor.confirmedBytes,
      payloadLength: bytes.byteLength - cursor.confirmedBytes,
      totalBytes: bytes.byteLength,
      finalSha256: summary.sha256,
      summary,
      resetReason: null,
    } satisfies RolloutTransferPlan,
    bytes,
  };
}

export const planRolloutTransfer = Effect.fn("MeshSessionReplica.planRolloutTransfer")(
  function* (input: {
    readonly filePath: string;
    readonly expectedNativeThreadId: NativeThreadId;
    readonly cursor: RolloutTransferCursor | null;
  }) {
    const { rolloutFile, bytes, summary } = yield* inspectRolloutFile({
      filePath: input.filePath,
      expectedNativeThreadId: input.expectedNativeThreadId,
    });
    return planRolloutTransferFromSnapshot({
      rolloutFile,
      bytes,
      summary,
      cursor: input.cursor,
    });
  },
);

export function buildRolloutChunkFrames(input: {
  readonly transferId: string;
  readonly sourceEnvironmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly nativeThreadId: NativeThreadId;
  readonly boundary: ReplicaBoundary;
  readonly plan: RolloutTransferPlan;
  readonly bytes: Uint8Array;
  readonly chunkSizeBytes?: number;
  readonly resumeFromOffset?: number;
}): ReadonlyArray<RolloutChunkFrame> {
  const chunkSize = Math.max(1, Math.floor(input.chunkSizeBytes ?? DEFAULT_CHUNK_SIZE_BYTES));
  const payload = input.bytes.subarray(
    input.plan.payloadStartOffset,
    input.plan.payloadStartOffset + input.plan.payloadLength,
  );
  const startOffset = Math.min(Math.max(0, input.resumeFromOffset ?? 0), payload.byteLength);
  if (payload.byteLength === 0 || startOffset === payload.byteLength) {
    return [
      {
        version: 1,
        transferId: input.transferId,
        sourceEnvironmentId: input.sourceEnvironmentId,
        threadId: input.threadId,
        nativeThreadId: input.nativeThreadId,
        rolloutFile: input.plan.rolloutFile,
        generation: input.plan.generation,
        mode: input.plan.mode,
        boundary: input.boundary,
        baseOffsetBytes: input.plan.baseOffsetBytes,
        basePrefixSha256: input.plan.basePrefixSha256,
        chunkOffsetBytes: startOffset,
        chunkLengthBytes: 0,
        totalBytes: input.plan.totalBytes,
        finalSha256: input.plan.finalSha256,
        chunkSha256: EMPTY_SHA256,
        isLastChunk: true,
        dataBase64: "",
      },
    ];
  }

  const frames: Array<RolloutChunkFrame> = [];
  for (let offset = startOffset; offset < payload.byteLength; offset += chunkSize) {
    const end = Math.min(offset + chunkSize, payload.byteLength);
    const slice = payload.subarray(offset, end);
    frames.push({
      version: 1,
      transferId: input.transferId,
      sourceEnvironmentId: input.sourceEnvironmentId,
      threadId: input.threadId,
      nativeThreadId: input.nativeThreadId,
      rolloutFile: input.plan.rolloutFile,
      generation: input.plan.generation,
      mode: input.plan.mode,
      boundary: input.boundary,
      baseOffsetBytes: input.plan.baseOffsetBytes,
      basePrefixSha256: input.plan.basePrefixSha256,
      chunkOffsetBytes: offset,
      chunkLengthBytes: slice.byteLength,
      totalBytes: input.plan.totalBytes,
      finalSha256: input.plan.finalSha256,
      chunkSha256: sha256Hex(slice),
      isLastChunk: end === payload.byteLength,
      dataBase64: Buffer.from(slice).toString("base64"),
    });
  }
  return frames;
}

export const materializeRolloutToCodexHome = Effect.fn(
  "MeshSessionReplica.materializeRolloutToCodexHome",
)(function* (input: {
  readonly codexHome: string;
  readonly rolloutFile: RolloutFileName;
  readonly nativeThreadId: NativeThreadId;
  readonly bytes: Uint8Array;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const summary = yield* validateRolloutBytes(input.bytes, input.nativeThreadId);
  const destination = resolveCodexRolloutPath(path, input.codexHome, input.rolloutFile);
  const directory = path.dirname(destination);
  yield* fs.makeDirectory(directory, { recursive: true }).pipe(
    Effect.mapError(
      (cause) =>
        new MeshSessionReplicaError({
          stage: "recover",
          reason: "Could not prepare target Codex sessions directory.",
          cause,
        }),
    ),
  );
  const tempDir = yield* fs
    .makeTempDirectoryScoped({ directory, prefix: ".t3-replica-materialize-" })
    .pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "recover",
            reason: "Could not create staging directory for rollout materialization.",
            cause,
          }),
      ),
    );
  const tempFile = path.join(tempDir, input.rolloutFile);
  yield* fs.writeFile(tempFile, input.bytes).pipe(
    Effect.mapError(
      (cause) =>
        new MeshSessionReplicaError({
          stage: "recover",
          reason: "Could not write staged rollout file.",
          cause,
        }),
    ),
  );
  const prior = yield* fs.readFile(destination).pipe(
    Effect.catch((cause) =>
      cause.reason._tag === "NotFound"
        ? Effect.succeed(null)
        : Effect.fail(
            new MeshSessionReplicaError({
              stage: "recover",
              reason: "Could not check the existing native session.",
              cause,
            }),
          ),
    ),
  );
  if (prior !== null) {
    if (
      prior.byteLength > input.bytes.byteLength ||
      !Buffer.from(input.bytes.buffer, input.bytes.byteOffset, prior.byteLength).equals(prior)
    ) {
      return yield* new MeshSessionReplicaError({
        stage: "recover",
        reason: "Refused to overwrite a divergent local rollout.",
      });
    }
    if (prior.byteLength === input.bytes.byteLength) return { rolloutPath: destination, summary };
  }
  yield* fs.rename(tempFile, destination).pipe(
    Effect.mapError(
      (cause) =>
        new MeshSessionReplicaError({
          stage: "recover",
          reason: "Could not atomically install rollout file into target CODEX_HOME.",
          cause,
        }),
    ),
  );
  return {
    rolloutPath: destination,
    summary,
  };
}, Effect.scoped);
