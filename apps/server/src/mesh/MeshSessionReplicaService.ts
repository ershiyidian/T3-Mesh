// @effect-diagnostics nodeBuiltinImport:off -- Random transfer IDs and atomic staging files.
import { EnvironmentId, ThreadId } from "@t3tools/contracts";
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
import {
  boundariesEqual,
  compareBoundaries,
  isHomeEnvironment,
  MeshSessionReplicaError,
  ReplicaBoundary,
  RolloutFileName,
  RolloutTransferMode,
  selectReplicaComputeTargets,
  Sha256Hex,
  type NativeThreadId,
  type ReplicaAck,
  type ReplicaCandidateNode,
  type ReplicaLagStatus,
  type ReplicaT3HistoryRecord,
  type RolloutChunkFrame,
} from "./MeshSessionReplicaProtocol.ts";
import {
  buildRolloutChunkFrames,
  inspectRolloutFile,
  planRolloutTransferFromSnapshot,
  validateRolloutBytes,
  type RolloutNativeSummary,
  type RolloutTransferCursor,
  type RolloutTransferPlan,
} from "./MeshSessionReplicaRollout.ts";

const InFlightTransferState = Schema.Struct({
  transferId: Schema.String,
  targetEnvironmentId: EnvironmentId,
  generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  mode: RolloutTransferMode,
  rolloutFile: RolloutFileName,
  finalSha256: Sha256Hex,
  confirmedOffset: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
});
type InFlightTransferState = typeof InFlightTransferState.Type;

const PersistedSenderThreadRecord = Schema.Struct({
  threadId: ThreadId,
  targetEnvironmentId: Schema.NullOr(EnvironmentId),
  rolloutFile: Schema.NullOr(RolloutFileName),
  generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  confirmedBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  confirmedSha256: Schema.NullOr(Sha256Hex),
  confirmedBoundary: Schema.NullOr(ReplicaBoundary),
  inFlightTransfer: Schema.NullOr(InFlightTransferState),
  localCompletedRunOrdinal: Schema.Int.check(Schema.isGreaterThanOrEqualTo(-1)),
  localEventSequence: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  localRolloutBytes: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  lastSyncedAt: Schema.NullOr(Schema.Int),
  lastError: Schema.NullOr(Schema.String),
});
type PersistedSenderThreadRecord = typeof PersistedSenderThreadRecord.Type;

const PersistedSenderStateFile = Schema.Struct({
  version: Schema.Literal(1),
  threads: Schema.Record(Schema.String, PersistedSenderThreadRecord),
});
type PersistedSenderStateFile = typeof PersistedSenderStateFile.Type;

const decodeSenderState = Schema.decodeUnknownEffect(
  Schema.fromJsonString(PersistedSenderStateFile),
);
const encodeSenderState = Schema.encodeEffect(Schema.fromJsonString(PersistedSenderStateFile));

export interface MeshSessionReplicaTransport {
  readonly sendChunk: (
    targetEnvironmentId: EnvironmentId,
    frame: RolloutChunkFrame,
  ) => Effect.Effect<ReplicaAck, MeshSessionReplicaError>;
  readonly sendT3History: (
    targetEnvironmentId: EnvironmentId,
    record: ReplicaT3HistoryRecord,
  ) => Effect.Effect<ReplicaAck, MeshSessionReplicaError>;
}

export interface MeshSessionReplicaServiceConfig {
  readonly rootDir: string;
  readonly localEnvironmentId: EnvironmentId;
  readonly homeEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly transport: MeshSessionReplicaTransport;
  readonly chunkSizeBytes?: number;
  readonly maxResumeRounds?: number;
}

export interface FrozenRolloutSnapshot {
  readonly rolloutFile: RolloutFileName;
  readonly bytes: Uint8Array;
  readonly summary?: RolloutNativeSummary;
}

export interface ReplicateCompletedTurnInput {
  readonly threadId: ThreadId;
  readonly nativeThreadId: NativeThreadId;
  readonly rolloutFilePath: string;
  readonly rolloutSnapshot?: FrozenRolloutSnapshot;
  readonly runStatus: "completed" | "running" | "failed" | "interrupted";
  readonly t3History: ReplicaT3HistoryRecord;
  readonly candidates: ReadonlyArray<ReplicaCandidateNode>;
  readonly preferredNodes?: ReadonlyArray<EnvironmentId>;
  readonly homeEnvironmentIds?: ReadonlyArray<EnvironmentId>;
}

export type ReplicateCompletedTurnResult =
  | {
      readonly status: "local_only";
      readonly lag: ReplicaLagStatus;
    }
  | {
      readonly status: "replicated";
      readonly targetEnvironmentId: EnvironmentId;
      readonly mode: RolloutTransferMode;
      readonly generation: number;
      readonly resetReason: RolloutTransferPlan["resetReason"] | "receiver_requested";
      readonly chunksSent: number;
      readonly bytesTransferred: number;
      readonly ack: ReplicaAck;
      readonly lag: ReplicaLagStatus;
    };

function computeLagStatus(record: PersistedSenderThreadRecord): ReplicaLagStatus {
  const replicatedRunOrdinal = record.confirmedBoundary?.runOrdinal ?? -1;
  const replicatedEventSequence = record.confirmedBoundary?.eventSequence ?? 0;
  const lagTurns = Math.max(0, record.localCompletedRunOrdinal - replicatedRunOrdinal);
  const lagEvents = Math.max(0, record.localEventSequence - replicatedEventSequence);
  const lagBytes = Math.max(0, record.localRolloutBytes - record.confirmedBytes);
  const state: ReplicaLagStatus["state"] =
    record.targetEnvironmentId === null
      ? "local_only"
      : record.lastError !== null
        ? "degraded"
        : lagTurns === 0 && lagEvents === 0 && lagBytes === 0 && record.confirmedBoundary !== null
          ? "caught_up"
          : "lagging";
  return {
    threadId: record.threadId,
    targetEnvironmentId: record.targetEnvironmentId,
    state,
    localCompletedRunOrdinal: record.localCompletedRunOrdinal,
    replicatedRunOrdinal,
    lagTurns,
    localEventSequence: record.localEventSequence,
    replicatedEventSequence,
    lagEvents,
    localRolloutBytes: record.localRolloutBytes,
    replicatedRolloutBytes: record.confirmedBytes,
    lagBytes,
    generation: record.generation,
    lastSyncedAt: record.lastSyncedAt,
    lastError: record.lastError,
  };
}

export const makeMeshSessionReplicaService = Effect.fn("MeshSessionReplicaService.make")(function* (
  config: MeshSessionReplicaServiceConfig,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const mutex = yield* Semaphore.make(1);
  const stateFilePath = path.join(config.rootDir, "sender-state.json");
  const maxResumeRounds = Math.max(1, config.maxResumeRounds ?? 4);

  const loadAllState = Effect.fnUntraced(function* () {
    const exists = yield* fs.exists(stateFilePath).pipe(Effect.orElseSucceed(() => false));
    if (!exists) {
      return { version: 1 as const, threads: {} } satisfies PersistedSenderStateFile;
    }
    const raw = yield* fs.readFileString(stateFilePath).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "store",
            reason: "Could not read sender replica state file.",
            cause,
          }),
      ),
    );
    return yield* decodeSenderState(raw).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "store",
            reason: "Sender replica state file is invalid.",
            cause,
          }),
      ),
    );
  });

  const saveAllState = Effect.fnUntraced(function* (state: PersistedSenderStateFile) {
    const dir = path.dirname(stateFilePath);
    yield* fs.makeDirectory(dir, { recursive: true }).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "store",
            reason: "Could not create sender replica state directory.",
            cause,
          }),
      ),
    );
    const encoded = yield* encodeSenderState(state).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "store",
            reason: "Could not encode sender replica state.",
            cause,
          }),
      ),
    );
    const tempPath = path.join(dir, `.tmp-${NodeCrypto.randomUUID()}-sender-state.json`);
    yield* fs.writeFileString(tempPath, encoded).pipe(
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "store",
            reason: "Could not write temporary sender replica state.",
            cause,
          }),
      ),
    );
    yield* fs.rename(tempPath, stateFilePath).pipe(
      Effect.tapError(() => fs.remove(tempPath).pipe(Effect.ignore)),
      Effect.mapError(
        (cause) =>
          new MeshSessionReplicaError({
            stage: "store",
            reason: "Could not atomically replace sender replica state.",
            cause,
          }),
      ),
    );
  });

  const updateThreadRecord = Effect.fnUntraced(function* (
    threadId: ThreadId,
    updater: (current: PersistedSenderThreadRecord | undefined) => PersistedSenderThreadRecord,
  ) {
    return yield* mutex.withPermit(
      Effect.gen(function* () {
        const freshState = yield* loadAllState();
        const nextRecord = updater(freshState.threads[threadId]);
        yield* saveAllState({
          ...freshState,
          threads: { ...freshState.threads, [threadId]: nextRecord },
        });
        return nextRecord;
      }),
    );
  });

  const mergeLocalWatermarks = (
    current: PersistedSenderThreadRecord | undefined,
    fallback: PersistedSenderThreadRecord,
  ): PersistedSenderThreadRecord => {
    if (current === undefined) return fallback;
    return {
      ...fallback,
      localCompletedRunOrdinal: Math.max(
        current.localCompletedRunOrdinal,
        fallback.localCompletedRunOrdinal,
      ),
      localEventSequence: Math.max(current.localEventSequence, fallback.localEventSequence),
      localRolloutBytes: Math.max(current.localRolloutBytes, fallback.localRolloutBytes),
    };
  };

  const replicateCompletedTurn = Effect.fn("MeshSessionReplicaService.replicateCompletedTurn")(
    function* (
      input: ReplicateCompletedTurnInput,
    ): Effect.fn.Return<ReplicateCompletedTurnResult, MeshSessionReplicaError> {
      if (input.runStatus !== "completed") {
        return yield* new MeshSessionReplicaError({
          stage: "plan",
          reason: "Session replication only runs at completed turn boundaries.",
          threadId: input.threadId,
        });
      }
      if (input.t3History.threadId !== input.threadId) {
        return yield* new MeshSessionReplicaError({
          stage: "plan",
          reason: "T3 history record threadId does not match replication request.",
          threadId: input.threadId,
        });
      }

      const inspected =
        input.rolloutSnapshot !== undefined
          ? {
              rolloutFile: input.rolloutSnapshot.rolloutFile,
              bytes: input.rolloutSnapshot.bytes,
              summary:
                input.rolloutSnapshot.summary ??
                (yield* validateRolloutBytes(input.rolloutSnapshot.bytes, input.nativeThreadId)),
            }
          : yield* inspectRolloutFile({
              filePath: input.rolloutFilePath,
              expectedNativeThreadId: input.nativeThreadId,
            }).pipe(
              Effect.provideService(FileSystem.FileSystem, fs),
              Effect.provideService(Path.Path, path),
            );

      const prepared = yield* mutex.withPermit(
        Effect.gen(function* () {
          const allState = yield* loadAllState();
          const existingRecord: PersistedSenderThreadRecord = allState.threads[input.threadId] ?? {
            threadId: input.threadId,
            targetEnvironmentId: null,
            rolloutFile: null,
            generation: 0,
            confirmedBytes: 0,
            confirmedSha256: null,
            confirmedBoundary: null,
            inFlightTransfer: null,
            localCompletedRunOrdinal: -1,
            localEventSequence: 0,
            localRolloutBytes: 0,
            lastSyncedAt: null,
            lastError: null,
          };

          const combinedHomes = new Set<EnvironmentId>([
            ...(config.homeEnvironmentIds ?? []),
            ...(input.homeEnvironmentIds ?? []),
          ]);

          const currentTargetStillEligible =
            existingRecord.targetEnvironmentId !== null &&
            input.candidates.some(
              (candidate) =>
                candidate.environmentId === existingRecord.targetEnvironmentId &&
                candidate.online &&
                candidate.fullAccess &&
                candidate.hasNativeProvider &&
                !isHomeEnvironment({
                  environmentId: candidate.environmentId,
                  role: candidate.role,
                  ...(candidate.isHome === undefined ? {} : { isHome: candidate.isHome }),
                  homeEnvironmentIds: combinedHomes,
                }),
            );

          const selectedTarget: EnvironmentId | null = currentTargetStillEligible
            ? existingRecord.targetEnvironmentId
            : (selectReplicaComputeTargets({
                selfEnvironmentId: config.localEnvironmentId,
                candidates: input.candidates,
                homeEnvironmentIds: combinedHomes,
                ...(input.preferredNodes === undefined
                  ? {}
                  : { preferredNodes: input.preferredNodes }),
                replicaCount: 1,
              })[0] ?? null);

          const baseLocalRecord: PersistedSenderThreadRecord = {
            ...existingRecord,
            targetEnvironmentId: selectedTarget,
            localCompletedRunOrdinal: Math.max(
              existingRecord.localCompletedRunOrdinal,
              input.t3History.boundary.runOrdinal,
            ),
            localEventSequence: Math.max(
              existingRecord.localEventSequence,
              input.t3History.boundary.eventSequence,
            ),
            localRolloutBytes: inspected.bytes.byteLength,
          };

          if (selectedTarget === null) {
            const localOnlyRecord: PersistedSenderThreadRecord = {
              ...baseLocalRecord,
              lastError: null,
            };
            yield* saveAllState({
              ...allState,
              threads: { ...allState.threads, [input.threadId]: localOnlyRecord },
            });
            return {
              kind: "local_only" as const,
              result: {
                status: "local_only",
                lag: computeLagStatus(localOnlyRecord),
              } satisfies ReplicateCompletedTurnResult,
            };
          }

          if (
            isHomeEnvironment({ environmentId: selectedTarget, homeEnvironmentIds: combinedHomes })
          ) {
            return yield* new MeshSessionReplicaError({
              stage: "select",
              reason: "Refused to replicate raw rollout to a Home node.",
              threadId: input.threadId,
              targetEnvironmentId: selectedTarget,
            });
          }

          const targetChanged = existingRecord.targetEnvironmentId !== selectedTarget;
          const activeCursor: RolloutTransferCursor | null =
            !targetChanged &&
            existingRecord.rolloutFile !== null &&
            existingRecord.confirmedSha256 !== null &&
            existingRecord.generation > 0
              ? {
                  rolloutFile: existingRecord.rolloutFile,
                  generation: existingRecord.generation,
                  confirmedBytes: existingRecord.confirmedBytes,
                  confirmedSha256: existingRecord.confirmedSha256,
                }
              : null;

          const planned = planRolloutTransferFromSnapshot({
            rolloutFile: inspected.rolloutFile,
            bytes: inspected.bytes,
            summary: inspected.summary,
            cursor: activeCursor,
          });

          const workingRecord: PersistedSenderThreadRecord = targetChanged
            ? {
                ...baseLocalRecord,
                rolloutFile: null,
                generation: 0,
                confirmedBytes: 0,
                confirmedSha256: null,
                confirmedBoundary: null,
                inFlightTransfer: null,
                lastError: null,
              }
            : { ...baseLocalRecord, lastError: null };

          return {
            kind: "ready" as const,
            selectedTarget,
            planned,
            workingRecord,
          };
        }),
      );

      if (prepared.kind === "local_only") {
        return prepared.result;
      }

      const { selectedTarget, workingRecord } = prepared;
      let planned = prepared.planned;
      let resetReason: RolloutTransferPlan["resetReason"] | "receiver_requested" =
        planned.plan.resetReason;
      let activeInFlight: InFlightTransferState | null = workingRecord.inFlightTransfer;

      let chunksSent = 0;
      let bytesTransferred = 0;
      let lastChunkAck: ReplicaAck | null = null;
      let forcedBaseline = false;

      for (let round = 0; round < maxResumeRounds; round += 1) {
        const currentPlan = planned.plan;
        const reusableTransfer =
          activeInFlight !== null &&
          activeInFlight.targetEnvironmentId === selectedTarget &&
          activeInFlight.generation === currentPlan.generation &&
          activeInFlight.mode === currentPlan.mode &&
          activeInFlight.rolloutFile === currentPlan.rolloutFile &&
          activeInFlight.finalSha256 === currentPlan.finalSha256
            ? activeInFlight
            : null;

        const transferId =
          reusableTransfer?.transferId ??
          `${input.threadId}:g${currentPlan.generation}:${currentPlan.mode}:${NodeCrypto.randomUUID()}`;
        let resumeOffset = reusableTransfer?.confirmedOffset ?? 0;

        const frames = buildRolloutChunkFrames({
          transferId,
          sourceEnvironmentId: config.localEnvironmentId,
          threadId: input.threadId,
          nativeThreadId: input.nativeThreadId,
          boundary: input.t3History.boundary,
          plan: currentPlan,
          bytes: planned.bytes,
          ...(config.chunkSizeBytes === undefined ? {} : { chunkSizeBytes: config.chunkSizeBytes }),
          resumeFromOffset: resumeOffset,
        });

        let restartRound = false;
        for (const frame of frames) {
          const sendResult = yield* Effect.result(
            config.transport.sendChunk(selectedTarget, frame),
          );
          if (Result.isFailure(sendResult)) {
            yield* updateThreadRecord(input.threadId, (current) => ({
              ...mergeLocalWatermarks(current, workingRecord),
              inFlightTransfer: {
                transferId,
                targetEnvironmentId: selectedTarget,
                generation: currentPlan.generation,
                mode: currentPlan.mode,
                rolloutFile: currentPlan.rolloutFile,
                finalSha256: currentPlan.finalSha256,
                confirmedOffset: resumeOffset,
              },
              lastError: sendResult.failure.reason,
            }));
            return yield* sendResult.failure;
          }

          const ack = sendResult.success;
          lastChunkAck = ack;
          chunksSent += 1;
          bytesTransferred += frame.chunkLengthBytes;

          if (ack.status === "rejected_home") {
            yield* updateThreadRecord(input.threadId, (current) => ({
              ...mergeLocalWatermarks(current, workingRecord),
              targetEnvironmentId: null,
              inFlightTransfer: null,
              lastError: ack.reason ?? "Target rejected raw rollout as a Home node.",
            }));
            return yield* new MeshSessionReplicaError({
              stage: "send",
              reason: ack.reason ?? "Target rejected raw rollout as a Home node.",
              threadId: input.threadId,
              targetEnvironmentId: selectedTarget,
            });
          }

          if (ack.status === "need_baseline") {
            if (forcedBaseline) {
              return yield* new MeshSessionReplicaError({
                stage: "send",
                reason: ack.reason ?? "Replica target repeatedly requested baseline reset.",
                threadId: input.threadId,
                targetEnvironmentId: selectedTarget,
              });
            }
            forcedBaseline = true;
            resetReason = "receiver_requested";
            planned = {
              plan: {
                ...currentPlan,
                mode: "baseline",
                generation: Math.max(currentPlan.generation, ack.generation) + 1,
                baseOffsetBytes: 0,
                basePrefixSha256:
                  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" as Sha256Hex,
                payloadStartOffset: 0,
                payloadLength: planned.bytes.byteLength,
                resetReason: "prefix_mismatch",
              },
              bytes: planned.bytes,
            };
            activeInFlight = null;
            restartRound = true;
            break;
          }

          if (ack.status === "need_chunk") {
            resumeOffset = ack.receivedBytes;
            activeInFlight = {
              transferId,
              targetEnvironmentId: selectedTarget,
              generation: currentPlan.generation,
              mode: currentPlan.mode,
              rolloutFile: currentPlan.rolloutFile,
              finalSha256: currentPlan.finalSha256,
              confirmedOffset: resumeOffset,
            };
            yield* updateThreadRecord(input.threadId, (current) => ({
              ...mergeLocalWatermarks(current, workingRecord),
              inFlightTransfer: activeInFlight,
            }));
            if (!ack.accepted) {
              restartRound = true;
              break;
            }
            continue;
          }

          if (ack.status === "rejected_invalid") {
            yield* updateThreadRecord(input.threadId, (current) => ({
              ...mergeLocalWatermarks(current, workingRecord),
              inFlightTransfer: null,
              lastError: ack.reason ?? "Replica target rejected rollout chunk.",
            }));
            return yield* new MeshSessionReplicaError({
              stage: "send",
              reason: ack.reason ?? "Replica target rejected rollout chunk.",
              threadId: input.threadId,
              targetEnvironmentId: selectedTarget,
            });
          }
        }

        if (!restartRound) {
          break;
        }
      }

      if (lastChunkAck === null) {
        return yield* new MeshSessionReplicaError({
          stage: "send",
          reason: "No rollout chunk frames were acknowledged by target.",
          threadId: input.threadId,
          targetEnvironmentId: selectedTarget,
        });
      }

      const historyAckResult = yield* Effect.result(
        config.transport.sendT3History(selectedTarget, input.t3History),
      );
      if (Result.isFailure(historyAckResult)) {
        yield* updateThreadRecord(input.threadId, (current) => ({
          ...mergeLocalWatermarks(current, workingRecord),
          inFlightTransfer: null,
          lastError: historyAckResult.failure.reason,
        }));
        return yield* historyAckResult.failure;
      }

      const finalAck = historyAckResult.success;
      if (!finalAck.accepted) {
        yield* updateThreadRecord(input.threadId, (current) => ({
          ...mergeLocalWatermarks(current, workingRecord),
          inFlightTransfer: null,
          lastError: finalAck.reason ?? "Target rejected T3 history record.",
        }));
        return yield* new MeshSessionReplicaError({
          stage: "send",
          reason: finalAck.reason ?? "Target rejected T3 history record.",
          threadId: input.threadId,
          targetEnvironmentId: selectedTarget,
        });
      }

      const now = yield* Clock.currentTimeMillis;
      const boundaryCommitted =
        finalAck.committedBoundary !== null &&
        boundariesEqual(finalAck.committedBoundary, input.t3History.boundary);

      const nextRecord = yield* updateThreadRecord(input.threadId, (current) => {
        const mergedBase = mergeLocalWatermarks(current, workingRecord);
        if (boundaryCommitted && finalAck.committedBoundary !== null) {
          if (
            current?.confirmedBoundary != null &&
            compareBoundaries(finalAck.committedBoundary, current.confirmedBoundary) < 0
          ) {
            return {
              ...current,
              localCompletedRunOrdinal: mergedBase.localCompletedRunOrdinal,
              localEventSequence: mergedBase.localEventSequence,
              localRolloutBytes: mergedBase.localRolloutBytes,
            };
          }
          return {
            ...mergedBase,
            targetEnvironmentId: selectedTarget,
            rolloutFile: planned.plan.rolloutFile,
            generation: finalAck.generation > 0 ? finalAck.generation : planned.plan.generation,
            confirmedBytes: finalAck.committedRolloutBytes,
            confirmedSha256: finalAck.committedRolloutSha256,
            confirmedBoundary: finalAck.committedBoundary,
            inFlightTransfer: null,
            lastSyncedAt: now,
            lastError: null,
          };
        }
        return {
          ...mergedBase,
          targetEnvironmentId: selectedTarget,
          inFlightTransfer: null,
          lastError:
            finalAck.status === "staged_history" || finalAck.status === "staged_rollout"
              ? null
              : (finalAck.reason ?? null),
        };
      });

      return {
        status: "replicated",
        targetEnvironmentId: selectedTarget,
        mode: planned.plan.mode,
        generation: planned.plan.generation,
        resetReason,
        chunksSent,
        bytesTransferred,
        ack: finalAck,
        lag: computeLagStatus(nextRecord),
      };
    },
  );

  const getLagStatus = Effect.fn("MeshSessionReplicaService.getLagStatus")(function* (
    threadId: ThreadId,
  ) {
    const allState = yield* loadAllState();
    const record = allState.threads[threadId];
    if (record === undefined) return null;
    return computeLagStatus(record);
  }, mutex.withPermit);

  const listLagStatuses = Effect.fn("MeshSessionReplicaService.listLagStatuses")(function* () {
    const allState = yield* loadAllState();
    return Object.values(allState.threads).map(computeLagStatus);
  }, mutex.withPermit);

  return {
    replicateCompletedTurn,
    getLagStatus,
    listLagStatuses,
  };
});

export class MeshSessionReplicaService extends Context.Service<
  MeshSessionReplicaService,
  Effect.Success<ReturnType<typeof makeMeshSessionReplicaService>>
>()("t3/mesh/MeshSessionReplicaService") {}

export const layerMeshSessionReplicaService = (config: MeshSessionReplicaServiceConfig) =>
  Layer.effect(MeshSessionReplicaService, makeMeshSessionReplicaService(config));
