// @effect-diagnostics nodeBuiltinImport:off -- AES-256-GCM encryption and random UUID staging.
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as NodeCrypto from "node:crypto";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import {
  boundariesEqual,
  compareBoundaries,
  isHomeEnvironment,
  MeshSessionReplicaError,
  ReplicaBoundary,
  ReplicaNodeRole,
  ReplicaT3HistoryRecord,
  RolloutFileName,
  Sha256Hex,
  type NativeThreadId,
  type ReplicaAck,
  type RolloutChunkFrame,
} from "./MeshSessionReplicaProtocol.ts";
import {
  materializeRolloutToCodexHome,
  sha256Hex,
  validateRolloutBytes,
  type RolloutNativeSummary,
} from "./MeshSessionReplicaRollout.ts";

export const MESH_SESSION_REPLICA_ENCRYPTION_SECRET_NAME = "mesh-session-replica-encryption";
export const MESH_SESSION_REPLICA_DIR_NAME = "mesh-session-replicas";

const NONCE_BYTES = 12;
const TAG_BYTES = 16;
const CIPHER = "aes-256-gcm";
const matchReplicaNodeRole = Schema.is(ReplicaNodeRole);

const PendingRolloutMeta = Schema.Struct({
  nativeThreadId: Schema.String,
  rolloutFile: RolloutFileName,
  generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  boundary: ReplicaBoundary,
  totalBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  sha256: Sha256Hex,
  stagedAt: Schema.Int,
});
type PendingRolloutMeta = typeof PendingRolloutMeta.Type;

const CommittedReplicaMeta = Schema.Struct({
  nativeThreadId: Schema.String,
  rolloutFile: RolloutFileName,
  generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  boundary: ReplicaBoundary,
  totalBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  sha256: Sha256Hex,
  committedAt: Schema.Int,
  t3History: ReplicaT3HistoryRecord,
});
type CommittedReplicaMeta = typeof CommittedReplicaMeta.Type;

const PersistedReplicaThreadState = Schema.Struct({
  version: Schema.Literal(1),
  sourceEnvironmentId: Schema.String,
  threadId: Schema.String,
  committed: Schema.NullOr(CommittedReplicaMeta),
  pendingRollout: Schema.NullOr(PendingRolloutMeta),
  pendingHistory: Schema.NullOr(ReplicaT3HistoryRecord),
});
type PersistedReplicaThreadState = typeof PersistedReplicaThreadState.Type;

const TransferChunkEntry = Schema.Struct({
  offset: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  length: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
});
type TransferChunkEntry = typeof TransferChunkEntry.Type;

const TransferStageMeta = Schema.Struct({
  transferId: Schema.String,
  generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  mode: Schema.Literals(["baseline", "delta"]),
  rolloutFile: RolloutFileName,
  baseOffsetBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  basePrefixSha256: Sha256Hex,
  totalBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  finalSha256: Sha256Hex,
  receivedBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  chunks: Schema.Array(TransferChunkEntry),
});
type TransferStageMeta = typeof TransferStageMeta.Type;

const decodePersistedState = Schema.decodeUnknownEffect(
  Schema.fromJsonString(PersistedReplicaThreadState),
);
const encodePersistedState = Schema.encodeEffect(
  Schema.fromJsonString(PersistedReplicaThreadState),
);
const decodeTransferMeta = Schema.decodeUnknownEffect(Schema.fromJsonString(TransferStageMeta));
const encodeTransferMeta = Schema.encodeEffect(Schema.fromJsonString(TransferStageMeta));

function encryptBytes(plaintext: Uint8Array, key: Uint8Array): Uint8Array {
  const nonce = NodeCrypto.randomBytes(NONCE_BYTES);
  const cipher = NodeCrypto.createCipheriv(CIPHER, key, nonce);
  const encrypted = Buffer.concat([cipher.update(plaintext), cipher.final()]);
  const tag = cipher.getAuthTag();
  return Buffer.concat([nonce, encrypted, tag]);
}

function decryptBytes(
  payload: Uint8Array,
  key: Uint8Array,
): Effect.Effect<Uint8Array, MeshSessionReplicaError> {
  return Effect.try({
    try: () => {
      if (payload.byteLength < NONCE_BYTES + TAG_BYTES) {
        throw new Error("Encrypted replica payload is truncated.");
      }
      const nonce = payload.subarray(0, NONCE_BYTES);
      const tag = payload.subarray(payload.byteLength - TAG_BYTES);
      const ciphertext = payload.subarray(NONCE_BYTES, payload.byteLength - TAG_BYTES);
      const decipher = NodeCrypto.createDecipheriv(CIPHER, key, nonce).setAuthTag(tag);
      return new Uint8Array(Buffer.concat([decipher.update(ciphertext), decipher.final()]));
    },
    catch: (cause) =>
      new MeshSessionReplicaError({
        stage: "store",
        reason: "Could not decrypt stored replica rollout.",
        cause,
      }),
  });
}

function sanitizeSegment(raw: string): string {
  return NodeCrypto.createHash("sha256").update(raw).digest("hex");
}

function makeAck(
  state: PersistedReplicaThreadState | null,
  overrides: {
    readonly accepted: boolean;
    readonly status: ReplicaAck["status"];
    readonly generation?: number;
    readonly receivedBytes?: number;
    readonly reason?: string;
  },
): ReplicaAck {
  const committed = state?.committed ?? null;
  return {
    accepted: overrides.accepted,
    status: overrides.status,
    generation: overrides.generation ?? committed?.generation ?? 0,
    receivedBytes: overrides.receivedBytes ?? 0,
    committedRolloutBytes: committed?.totalBytes ?? 0,
    committedRolloutSha256: committed?.sha256 ?? null,
    committedBoundary: committed?.boundary ?? null,
    recoverableRunOrdinal: committed?.boundary.runOrdinal ?? -1,
    ...(overrides.reason === undefined ? {} : { reason: overrides.reason }),
  };
}

function toStoredSnapshot(state: PersistedReplicaThreadState): StoredReplicaSnapshot | null {
  if (state.committed === null) return null;
  return {
    sourceEnvironmentId: state.sourceEnvironmentId as EnvironmentId,
    threadId: state.threadId as ThreadId,
    nativeThreadId: state.committed.nativeThreadId as NativeThreadId,
    rolloutFile: state.committed.rolloutFile,
    generation: state.committed.generation,
    committedBoundary: state.committed.boundary,
    committedRolloutBytes: state.committed.totalBytes,
    committedRolloutSha256: state.committed.sha256,
    committedAt: state.committed.committedAt,
    t3History: state.committed.t3History,
    hasPendingRollout: state.pendingRollout !== null,
    hasPendingHistory: state.pendingHistory !== null,
  };
}

export function resolveLocalReplicaNodeRole(options?: {
  readonly localRole?: ReplicaNodeRole;
  readonly isHomeNode?: boolean;
}): { readonly localRole: ReplicaNodeRole; readonly isHomeNode: boolean } {
  const envHomeFlag = process.env.T3_MESH_HOME_NODE?.trim().toLowerCase();
  const envIsHome = envHomeFlag === "1" || envHomeFlag === "true" || envHomeFlag === "yes";
  const envRoleRaw = process.env.T3_MESH_NODE_ROLE?.trim().toLowerCase();
  const envRole: ReplicaNodeRole | undefined =
    envRoleRaw !== undefined && matchReplicaNodeRole(envRoleRaw) ? envRoleRaw : undefined;
  const isHomeNode =
    options?.isHomeNode ?? (envIsHome || options?.localRole === "home" || envRole === "home");
  const localRole: ReplicaNodeRole =
    options?.localRole ?? (isHomeNode ? "home" : (envRole ?? "compute"));
  return { localRole, isHomeNode };
}

export const resolveReplicaEncryptionKey = Effect.fn(
  "MeshSessionReplicaStore.resolveEncryptionKey",
)(function* (secretName: string = MESH_SESSION_REPLICA_ENCRYPTION_SECRET_NAME) {
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const key = yield* secrets.getOrCreateRandom(secretName, 32).pipe(
    Effect.mapError(
      (cause) =>
        new MeshSessionReplicaError({
          stage: "store",
          reason: `Could not load replica encryption key ${secretName} from ServerSecretStore.`,
          cause,
        }),
    ),
  );
  if (key.byteLength !== 32) {
    return yield* new MeshSessionReplicaError({
      stage: "store",
      reason: `Replica encryption key ${secretName} must be 32 bytes.`,
    });
  }
  return key;
});

export interface MeshSessionReplicaStoreConfig {
  readonly rootDir: string;
  readonly localEnvironmentId: EnvironmentId;
  readonly localRole: ReplicaNodeRole;
  readonly isHomeNode?: boolean;
  readonly homeEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
  readonly encryptionKey: Uint8Array;
}

export interface MeshSessionReplicaStoreLiveOptions {
  readonly rootDir?: string;
  readonly localRole?: ReplicaNodeRole;
  readonly isHomeNode?: boolean;
  readonly homeEnvironmentIds?: ReadonlySet<EnvironmentId> | ReadonlyArray<EnvironmentId>;
  readonly secretName?: string;
  readonly encryptionKey?: Uint8Array;
}

export interface StoredReplicaSnapshot {
  readonly sourceEnvironmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly nativeThreadId: NativeThreadId;
  readonly rolloutFile: RolloutFileName;
  readonly generation: number;
  readonly committedBoundary: ReplicaBoundary;
  readonly committedRolloutBytes: number;
  readonly committedRolloutSha256: Sha256Hex;
  readonly committedAt: number;
  readonly t3History: ReplicaT3HistoryRecord;
  readonly hasPendingRollout: boolean;
  readonly hasPendingHistory: boolean;
}

export interface RecoveredReplicaResult {
  readonly sourceEnvironmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly nativeThreadId: NativeThreadId;
  readonly rolloutFile: RolloutFileName;
  readonly rolloutPath: string;
  readonly boundary: ReplicaBoundary;
  readonly recoverableRunOrdinal: number;
  readonly t3History: ReplicaT3HistoryRecord;
  readonly nativeSummary: RolloutNativeSummary;
  readonly hasUncommittedNewerStage: boolean;
}

export const makeMeshSessionReplicaStore = Effect.fn("MeshSessionReplicaStore.make")(function* (
  config: MeshSessionReplicaStoreConfig,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const mutex = yield* Semaphore.make(1);
  const localRejectedAsHome = isHomeEnvironment({
    environmentId: config.localEnvironmentId,
    role: config.localRole,
    ...(config.isHomeNode === undefined ? {} : { isHome: config.isHomeNode }),
    ...(config.homeEnvironmentIds === undefined
      ? {}
      : { homeEnvironmentIds: config.homeEnvironmentIds }),
  });

  const replicasRootDir = path.join(config.rootDir, "replicas");
  const threadDir = (sourceEnvironmentId: EnvironmentId, threadId: ThreadId) =>
    path.join(replicasRootDir, sanitizeSegment(sourceEnvironmentId), sanitizeSegment(threadId));
  const statePath = (dir: string) => path.join(dir, "state.enc");
  const replicaBlobPath = (dir: string, hash: string) => path.join(dir, hash + ".enc");
  const transferStageDir = (dir: string, transferId: string) =>
    path.join(dir, "staging", sanitizeSegment(transferId));
  const transferChunkPath = (dir: string, transferId: string, offset: number) =>
    path.join(transferStageDir(dir, transferId), `chunk-${offset}.enc`);
  const transferMetaPath = (dir: string, transferId: string) =>
    path.join(transferStageDir(dir, transferId), "meta.json");

  const writeFileAtomic = Effect.fnUntraced(function* (
    targetPath: string,
    bytes: Uint8Array,
    stage: MeshSessionReplicaError["stage"],
  ) {
    const dir = path.dirname(targetPath);
    yield* fs.makeDirectory(dir, { recursive: true }).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage,
            reason: "Could not create replica storage directory.",
            cause,
          }),
      ),
    );
    const tempPath = path.join(dir, `.tmp-${NodeCrypto.randomUUID()}-${path.basename(targetPath)}`);
    yield* fs.writeFile(tempPath, bytes).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage,
            reason: "Could not write temporary replica file.",
            cause,
          }),
      ),
    );
    yield* fs.rename(tempPath, targetPath).pipe(
      Effect.tapError(() => fs.remove(tempPath).pipe(Effect.ignore)),
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage,
            reason: "Could not atomically replace replica file.",
            cause,
          }),
      ),
    );
  });

  const loadStateFromFile = Effect.fnUntraced(function* (file: string, threadId?: ThreadId) {
    const exists = yield* fs.exists(file).pipe(Effect.orElseSucceed(() => false));
    if (!exists) return null;
    const encryptedState = yield* fs.readFile(file).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "store",
            reason: "Could not read persisted replica thread state.",
            ...(threadId === undefined ? {} : { threadId }),
            cause,
          }),
      ),
    );
    const raw = new TextDecoder().decode(yield* decryptBytes(encryptedState, config.encryptionKey));
    return yield* decodePersistedState(raw).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "store",
            reason: "Persisted replica thread state is invalid.",
            ...(threadId === undefined ? {} : { threadId }),
            cause,
          }),
      ),
    );
  });

  const loadThreadState = Effect.fnUntraced(function* (
    sourceEnvironmentId: EnvironmentId,
    threadId: ThreadId,
  ) {
    const dir = threadDir(sourceEnvironmentId, threadId);
    return yield* loadStateFromFile(statePath(dir), threadId);
  });

  const saveThreadState = Effect.fnUntraced(function* (
    sourceEnvironmentId: EnvironmentId,
    threadId: ThreadId,
    state: PersistedReplicaThreadState,
  ) {
    const dir = threadDir(sourceEnvironmentId, threadId);
    const encoded = yield* encodePersistedState(state).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "store",
            reason: "Could not encode replica thread state.",
            threadId,
            cause,
          }),
      ),
    );
    yield* writeFileAtomic(
      statePath(dir),
      encryptBytes(new TextEncoder().encode(encoded), config.encryptionKey),
      "store",
    );
  });

  const tryCommitDualHistoryBarrier = Effect.fnUntraced(function* (
    sourceEnvironmentId: EnvironmentId,
    threadId: ThreadId,
    state: PersistedReplicaThreadState,
  ) {
    const pendingRollout = state.pendingRollout;
    const pendingHistory = state.pendingHistory;
    if (pendingRollout === null || pendingHistory === null) {
      return { committedNow: false, nextState: state };
    }
    if (!boundariesEqual(pendingRollout.boundary, pendingHistory.boundary)) {
      return { committedNow: false, nextState: state };
    }
    const dir = threadDir(sourceEnvironmentId, threadId);
    const stagedFile = replicaBlobPath(dir, pendingRollout.sha256);
    const stagedExists = yield* fs.exists(stagedFile).pipe(Effect.orElseSucceed(() => false));
    if (!stagedExists) {
      return { committedNow: false, nextState: state };
    }
    const now = yield* Clock.currentTimeMillis;
    const nextState: PersistedReplicaThreadState = {
      ...state,
      committed: {
        nativeThreadId: pendingRollout.nativeThreadId,
        rolloutFile: pendingRollout.rolloutFile,
        generation: pendingRollout.generation,
        boundary: pendingRollout.boundary,
        totalBytes: pendingRollout.totalBytes,
        sha256: pendingRollout.sha256,
        committedAt: now,
        t3History: pendingHistory,
      },
      pendingRollout: null,
      pendingHistory: null,
    };
    yield* saveThreadState(sourceEnvironmentId, threadId, nextState);
    if (state.committed && state.committed.sha256 !== pendingRollout.sha256) {
      yield* fs.remove(replicaBlobPath(dir, state.committed.sha256)).pipe(Effect.ignore);
    }
    return { committedNow: true, nextState };
  });

  const cleanupTransferStage = Effect.fnUntraced(function* (dir: string, transferId: string) {
    yield* fs
      .remove(transferStageDir(dir, transferId), { recursive: true, force: true })
      .pipe(Effect.ignore);
  });

  const assembleStagedChunks = Effect.fnUntraced(function* (
    dir: string,
    transferId: string,
    chunks: ReadonlyArray<TransferChunkEntry>,
    totalStagedBytes: number,
  ) {
    const combined = new Uint8Array(totalStagedBytes);
    for (const entry of chunks) {
      if (entry.length === 0) continue;
      const chunkFile = transferChunkPath(dir, transferId, entry.offset);
      const encryptedResult = yield* Effect.result(fs.readFile(chunkFile));
      if (Result.isFailure(encryptedResult)) {
        return null;
      }
      const decryptedResult = yield* Effect.result(
        decryptBytes(encryptedResult.success, config.encryptionKey),
      );
      if (Result.isFailure(decryptedResult)) {
        return null;
      }
      if (
        decryptedResult.success.byteLength !== entry.length ||
        entry.offset + entry.length > totalStagedBytes
      ) {
        return null;
      }
      combined.set(decryptedResult.success, entry.offset);
    }
    return combined;
  });

  const receiveChunk = Effect.fn("MeshSessionReplicaStore.receiveChunk")(function* (
    frame: RolloutChunkFrame,
  ) {
    if (localRejectedAsHome) {
      return makeAck(null, {
        accepted: false,
        status: "rejected_home",
        reason: "Home nodes do not store raw native rollout replicas.",
      });
    }
    if (frame.sourceEnvironmentId === config.localEnvironmentId) {
      return makeAck(null, {
        accepted: false,
        status: "rejected_invalid",
        reason: "Source node cannot replicate a session onto itself.",
      });
    }
    const existing = yield* loadThreadState(frame.sourceEnvironmentId, frame.threadId);
    const currentState: PersistedReplicaThreadState = existing ?? {
      version: 1,
      sourceEnvironmentId: frame.sourceEnvironmentId,
      threadId: frame.threadId,
      committed: null,
      pendingRollout: null,
      pendingHistory: null,
    };
    if (
      currentState.committed !== null &&
      compareBoundaries(frame.boundary, currentState.committed.boundary) < 0
    ) {
      return makeAck(currentState, {
        accepted: true,
        status: "duplicate",
        generation: currentState.committed.generation,
        reason: "Stale boundary already superseded by a newer committed replica.",
      });
    }
    if (
      currentState.committed !== null &&
      boundariesEqual(frame.boundary, currentState.committed.boundary) &&
      frame.finalSha256 === currentState.committed.sha256
    ) {
      return makeAck(currentState, {
        accepted: true,
        status: "duplicate",
        generation: currentState.committed.generation,
      });
    }

    const chunkBytes = new Uint8Array(Buffer.from(frame.dataBase64, "base64"));
    if (
      chunkBytes.byteLength !== frame.chunkLengthBytes ||
      sha256Hex(chunkBytes) !== frame.chunkSha256
    ) {
      return makeAck(currentState, {
        accepted: false,
        status: "rejected_invalid",
        generation: frame.generation,
        reason: "Rollout chunk length or SHA-256 digest mismatch.",
      });
    }

    const dir = threadDir(frame.sourceEnvironmentId, frame.threadId);
    const metaFile = transferMetaPath(dir, frame.transferId);
    const metaExists = yield* fs.exists(metaFile).pipe(Effect.orElseSucceed(() => false));
    let stageMeta: TransferStageMeta | null = null;
    if (metaExists) {
      const rawMeta = yield* fs.readFileString(metaFile).pipe(Effect.orElseSucceed(() => ""));
      const decoded = yield* decodeTransferMeta(rawMeta).pipe(Effect.option);
      if (decoded._tag === "Some") {
        stageMeta = decoded.value;
      }
    }

    const metaMatches =
      stageMeta !== null &&
      stageMeta.generation === frame.generation &&
      stageMeta.mode === frame.mode &&
      stageMeta.rolloutFile === frame.rolloutFile &&
      stageMeta.finalSha256 === frame.finalSha256;

    if (stageMeta !== null && !metaMatches) {
      yield* cleanupTransferStage(dir, frame.transferId);
      stageMeta = null;
    }

    let stagedReceived = metaMatches && stageMeta !== null ? stageMeta.receivedBytes : 0;
    const stagedChunks: Array<TransferChunkEntry> =
      metaMatches && stageMeta !== null ? [...stageMeta.chunks] : [];

    if (frame.mode === "delta") {
      const committed = currentState.committed;
      if (
        committed === null ||
        committed.generation !== frame.generation ||
        committed.rolloutFile !== frame.rolloutFile ||
        committed.totalBytes !== frame.baseOffsetBytes ||
        committed.sha256 !== frame.basePrefixSha256
      ) {
        yield* cleanupTransferStage(dir, frame.transferId);
        return makeAck(currentState, {
          accepted: false,
          status: "need_baseline",
          generation: committed?.generation ?? 0,
          reason: "Committed rollout base does not match incoming delta prefix.",
        });
      }
    }

    if (frame.chunkOffsetBytes > stagedReceived) {
      return makeAck(currentState, {
        accepted: false,
        status: "need_chunk",
        generation: frame.generation,
        receivedBytes: stagedReceived,
        reason: "Incoming chunk offset exceeds staged transfer progress.",
      });
    }

    if (frame.chunkOffsetBytes < stagedReceived) {
      if (frame.chunkOffsetBytes + chunkBytes.byteLength <= stagedReceived && !frame.isLastChunk) {
        return makeAck(currentState, {
          accepted: true,
          status: "need_chunk",
          generation: frame.generation,
          receivedBytes: stagedReceived,
        });
      }
      if (frame.chunkOffsetBytes + chunkBytes.byteLength > stagedReceived) {
        return makeAck(currentState, {
          accepted: false,
          status: "need_chunk",
          generation: frame.generation,
          receivedBytes: stagedReceived,
          reason: "Incoming chunk overlaps staged transfer progress.",
        });
      }
    }

    if (frame.chunkOffsetBytes === stagedReceived && chunkBytes.byteLength > 0) {
      yield* writeFileAtomic(
        transferChunkPath(dir, frame.transferId, frame.chunkOffsetBytes),
        encryptBytes(chunkBytes, config.encryptionKey),
        "receive",
      );
      stagedChunks.push({
        offset: frame.chunkOffsetBytes,
        length: chunkBytes.byteLength,
      });
      stagedReceived += chunkBytes.byteLength;
    }

    const nextStageMeta: TransferStageMeta = {
      transferId: frame.transferId,
      generation: frame.generation,
      mode: frame.mode,
      rolloutFile: frame.rolloutFile,
      baseOffsetBytes: frame.baseOffsetBytes,
      basePrefixSha256: frame.basePrefixSha256,
      totalBytes: frame.totalBytes,
      finalSha256: frame.finalSha256,
      receivedBytes: stagedReceived,
      chunks: stagedChunks,
    };
    const encodedMeta = yield* encodeTransferMeta(nextStageMeta).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "receive",
            reason: "Could not encode transfer staging metadata.",
            threadId: frame.threadId,
            cause,
          }),
      ),
    );
    yield* writeFileAtomic(metaFile, new TextEncoder().encode(encodedMeta), "receive");

    if (!frame.isLastChunk) {
      return makeAck(currentState, {
        accepted: true,
        status: "need_chunk",
        generation: frame.generation,
        receivedBytes: stagedReceived,
      });
    }

    const combinedStageBytes = yield* assembleStagedChunks(
      dir,
      frame.transferId,
      stagedChunks,
      stagedReceived,
    );
    if (combinedStageBytes === null) {
      yield* cleanupTransferStage(dir, frame.transferId);
      return makeAck(currentState, {
        accepted: false,
        status: "need_chunk",
        generation: frame.generation,
        receivedBytes: 0,
        reason: "Staged rollout chunk is missing or corrupted.",
      });
    }

    let fullRolloutBytes: Uint8Array;
    if (frame.mode === "baseline") {
      fullRolloutBytes = combinedStageBytes;
    } else {
      if (!currentState.committed)
        return makeAck(currentState, {
          accepted: false,
          status: "need_baseline",
          generation: frame.generation,
        });
      const committedEnc = yield* fs
        .readFile(replicaBlobPath(dir, currentState.committed.sha256))
        .pipe(
          Effect.mapError(
            (cause) =>
              new MeshSessionReplicaError({
                stage: "receive",
                reason: "Could not read committed rollout base for delta assembly.",
                threadId: frame.threadId,
                cause,
              }),
          ),
        );
      const committedPlain = yield* decryptBytes(committedEnc, config.encryptionKey);
      if (
        committedPlain.byteLength !== frame.baseOffsetBytes ||
        sha256Hex(committedPlain) !== frame.basePrefixSha256
      ) {
        yield* cleanupTransferStage(dir, frame.transferId);
        return makeAck(currentState, {
          accepted: false,
          status: "need_baseline",
          generation: currentState.committed?.generation ?? 0,
          reason: "Decrypted committed rollout prefix did not match delta base.",
        });
      }
      const merged = new Uint8Array(committedPlain.byteLength + combinedStageBytes.byteLength);
      merged.set(committedPlain, 0);
      merged.set(combinedStageBytes, committedPlain.byteLength);
      fullRolloutBytes = merged;
    }

    if (
      fullRolloutBytes.byteLength !== frame.totalBytes ||
      sha256Hex(fullRolloutBytes) !== frame.finalSha256
    ) {
      yield* cleanupTransferStage(dir, frame.transferId);
      return makeAck(currentState, {
        accepted: false,
        status: "rejected_invalid",
        generation: frame.generation,
        reason: "Assembled rollout size or final SHA-256 verification failed.",
      });
    }

    const validated = yield* Effect.result(
      validateRolloutBytes(fullRolloutBytes, frame.nativeThreadId),
    );
    if (Result.isFailure(validated)) {
      yield* cleanupTransferStage(dir, frame.transferId);
      return makeAck(currentState, {
        accepted: false,
        status: "rejected_invalid",
        generation: frame.generation,
        reason: validated.failure.reason,
      });
    }

    const encryptedStage = encryptBytes(fullRolloutBytes, config.encryptionKey);
    yield* writeFileAtomic(replicaBlobPath(dir, frame.finalSha256), encryptedStage, "store");
    yield* cleanupTransferStage(dir, frame.transferId);

    const now = yield* Clock.currentTimeMillis;
    const updatedState: PersistedReplicaThreadState = {
      ...currentState,
      pendingRollout: {
        nativeThreadId: frame.nativeThreadId,
        rolloutFile: frame.rolloutFile,
        generation: frame.generation,
        boundary: frame.boundary,
        totalBytes: fullRolloutBytes.byteLength,
        sha256: frame.finalSha256,
        stagedAt: now,
      },
    };
    yield* saveThreadState(frame.sourceEnvironmentId, frame.threadId, updatedState);

    const { committedNow, nextState } = yield* tryCommitDualHistoryBarrier(
      frame.sourceEnvironmentId,
      frame.threadId,
      updatedState,
    );
    return makeAck(nextState, {
      accepted: true,
      status: committedNow ? "applied" : "staged_rollout",
      generation: frame.generation,
      receivedBytes: combinedStageBytes.byteLength,
    });
  }, mutex.withPermit);

  const receiveT3History = Effect.fn("MeshSessionReplicaStore.receiveT3History")(function* (
    record: ReplicaT3HistoryRecord,
  ) {
    if (localRejectedAsHome) {
      return makeAck(null, {
        accepted: false,
        status: "rejected_home",
        reason: "Home nodes do not accept full session replica history records.",
      });
    }
    if (record.sourceEnvironmentId === config.localEnvironmentId) {
      return makeAck(null, {
        accepted: false,
        status: "rejected_invalid",
        reason: "Source node cannot replicate T3 history onto itself.",
      });
    }
    const existing = yield* loadThreadState(record.sourceEnvironmentId, record.threadId);
    const currentState: PersistedReplicaThreadState = existing ?? {
      version: 1,
      sourceEnvironmentId: record.sourceEnvironmentId,
      threadId: record.threadId,
      committed: null,
      pendingRollout: null,
      pendingHistory: null,
    };
    if (
      currentState.committed !== null &&
      (compareBoundaries(record.boundary, currentState.committed.boundary) < 0 ||
        boundariesEqual(record.boundary, currentState.committed.boundary))
    ) {
      return makeAck(currentState, {
        accepted: true,
        status: "duplicate",
        generation: currentState.committed.generation,
      });
    }
    const updatedState: PersistedReplicaThreadState = {
      ...currentState,
      pendingHistory: record,
    };
    yield* saveThreadState(record.sourceEnvironmentId, record.threadId, updatedState);

    const { committedNow, nextState } = yield* tryCommitDualHistoryBarrier(
      record.sourceEnvironmentId,
      record.threadId,
      updatedState,
    );
    return makeAck(nextState, {
      accepted: true,
      status: committedNow ? "applied" : "staged_history",
    });
  }, mutex.withPermit);

  const getSnapshot = Effect.fn("MeshSessionReplicaStore.getSnapshot")(function* (
    sourceEnvironmentId: EnvironmentId,
    threadId: ThreadId,
  ) {
    const state = yield* loadThreadState(sourceEnvironmentId, threadId);
    if (state === null) return null;
    return toStoredSnapshot(state);
  }, mutex.withPermit);

  const listSnapshots = Effect.fn("MeshSessionReplicaStore.listSnapshots")(function* () {
    const rootExists = yield* fs.exists(replicasRootDir).pipe(Effect.orElseSucceed(() => false));
    if (!rootExists) return [] as ReadonlyArray<StoredReplicaSnapshot>;
    const envEntries = yield* fs
      .readDirectory(replicasRootDir)
      .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<string>));
    const snapshots: Array<StoredReplicaSnapshot> = [];
    for (const envEntry of envEntries) {
      const envDir = path.join(replicasRootDir, envEntry);
      const threadEntries = yield* fs
        .readDirectory(envDir)
        .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<string>));
      for (const threadEntry of threadEntries) {
        const file = statePath(path.join(envDir, threadEntry));
        const loaded = yield* loadStateFromFile(file).pipe(Effect.orElseSucceed(() => null));
        if (loaded !== null) {
          const snapshot = toStoredSnapshot(loaded);
          if (snapshot !== null) {
            snapshots.push(snapshot);
          }
        }
      }
    }
    return snapshots.toSorted((a, b) => b.committedAt - a.committedAt);
  }, mutex.withPermit);

  const findLatestSnapshotForThread = Effect.fn(
    "MeshSessionReplicaStore.findLatestSnapshotForThread",
  )(function* (threadId: ThreadId) {
    const snapshots = yield* listSnapshots();
    const matching = snapshots.filter((item) => item.threadId === threadId);
    if (matching.length === 0) return null;
    return matching.length === 1 ? matching[0]! : null;
  });

  const recoverReplica = Effect.fn("MeshSessionReplicaStore.recoverReplica")(function* (input: {
    readonly sourceEnvironmentId: EnvironmentId;
    readonly threadId: ThreadId;
    readonly targetCodexHome: string;
    readonly expectedNativeId?: string;
    readonly expectedBoundary?: ReplicaBoundary;
  }) {
    const state = yield* loadThreadState(input.sourceEnvironmentId, input.threadId);
    if (state === null || state.committed === null) {
      return yield* new MeshSessionReplicaError({
        stage: "recover",
        reason: "No committed dual-history replica exists for this thread.",
        threadId: input.threadId,
      });
    }
    if (
      (input.expectedNativeId !== undefined &&
        input.expectedNativeId !== state.committed.nativeThreadId) ||
      (input.expectedBoundary !== undefined &&
        !boundariesEqual(input.expectedBoundary, state.committed.boundary))
    ) {
      return yield* new MeshSessionReplicaError({
        stage: "recover",
        reason: "Committed replica does not match the requested native session and boundary.",
        threadId: input.threadId,
      });
    }
    const dir = threadDir(input.sourceEnvironmentId, input.threadId);
    const encrypted = yield* fs.readFile(replicaBlobPath(dir, state.committed.sha256)).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "recover",
            reason: "Could not read committed replica rollout from disk.",
            threadId: input.threadId,
            cause,
          }),
      ),
    );
    const plainBytes = yield* decryptBytes(encrypted, config.encryptionKey);
    if (
      plainBytes.byteLength !== state.committed.totalBytes ||
      sha256Hex(plainBytes) !== state.committed.sha256
    ) {
      return yield* new MeshSessionReplicaError({
        stage: "recover",
        reason: "Committed replica rollout failed integrity verification.",
        threadId: input.threadId,
      });
    }
    const nativeThreadId = state.committed.nativeThreadId as NativeThreadId;
    const { rolloutPath, summary } = yield* materializeRolloutToCodexHome({
      codexHome: input.targetCodexHome,
      rolloutFile: state.committed.rolloutFile,
      nativeThreadId,
      bytes: plainBytes,
    }).pipe(
      Effect.provideService(FileSystem.FileSystem, fs),
      Effect.provideService(Path.Path, path),
    );
    return {
      sourceEnvironmentId: input.sourceEnvironmentId,
      threadId: input.threadId,
      nativeThreadId,
      rolloutFile: state.committed.rolloutFile,
      rolloutPath,
      boundary: state.committed.boundary,
      recoverableRunOrdinal: state.committed.boundary.runOrdinal,
      t3History: state.committed.t3History,
      nativeSummary: summary,
      hasUncommittedNewerStage: state.pendingRollout !== null || state.pendingHistory !== null,
    } satisfies RecoveredReplicaResult;
  }, mutex.withPermit);

  const getTransferProgress = Effect.fn("MeshSessionReplicaStore.getTransferProgress")(function* (
    sourceEnvironmentId: EnvironmentId,
    threadId: ThreadId,
    transferId: string,
  ) {
    const dir = threadDir(sourceEnvironmentId, threadId);
    const metaFile = transferMetaPath(dir, transferId);
    const exists = yield* fs.exists(metaFile).pipe(Effect.orElseSucceed(() => false));
    if (!exists) return 0;
    const raw = yield* fs.readFileString(metaFile).pipe(Effect.orElseSucceed(() => ""));
    const decoded = yield* decodeTransferMeta(raw).pipe(Effect.option);
    return decoded._tag === "Some" ? decoded.value.receivedBytes : 0;
  }, mutex.withPermit);

  return {
    receiveChunk,
    receiveT3History,
    getSnapshot,
    listSnapshots,
    findLatestSnapshotForThread,
    recoverReplica,
    getTransferProgress,
    isHomeRejected: localRejectedAsHome,
  };
});

export class MeshSessionReplicaStore extends Context.Service<
  MeshSessionReplicaStore,
  Effect.Success<ReturnType<typeof makeMeshSessionReplicaStore>>
>()("t3/mesh/MeshSessionReplicaStore") {}

export const layerMeshSessionReplicaStore = (config: MeshSessionReplicaStoreConfig) =>
  Layer.effect(MeshSessionReplicaStore, makeMeshSessionReplicaStore(config));

export const layerMeshSessionReplicaStoreLive = (options?: MeshSessionReplicaStoreLiveOptions) =>
  Layer.effect(
    MeshSessionReplicaStore,
    Effect.gen(function* () {
      const serverConfig = yield* ServerConfig.ServerConfig;
      const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;
      const path = yield* Path.Path;
      const localEnvironmentId = yield* identity.getEnvironmentId;
      const encryptionKey =
        options?.encryptionKey ?? (yield* resolveReplicaEncryptionKey(options?.secretName));
      const { localRole, isHomeNode } = resolveLocalReplicaNodeRole(options);
      return yield* makeMeshSessionReplicaStore({
        rootDir:
          options?.rootDir ?? path.join(serverConfig.stateDir, MESH_SESSION_REPLICA_DIR_NAME),
        localEnvironmentId,
        localRole,
        isHomeNode,
        ...(options?.homeEnvironmentIds === undefined
          ? {}
          : { homeEnvironmentIds: options.homeEnvironmentIds }),
        encryptionKey,
      });
    }),
  );
