import {
  readThreadAliasInTransaction,
  upsertThreadAliasInTransaction,
  applyWriterHandoffToThreadAlias,
} from "./MeshThreadAliasStore.ts";
import { deriveLegacyLogicalThreadId } from "./MeshHomeQaArchive.ts";
import * as ApplicationEvents from "../persistence/OrchestrationEventStore.ts";
import * as Projections from "../orchestration-v2/ProjectionStore.ts";
import * as Stream from "effect/Stream";
import {
  OrchestrationV2DomainEventJson,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import {
  CommandId,
  EnvironmentId,
  NonNegativeInt,
  ProjectId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
import {
  boundariesEqual,
  MeshSessionReplicaError,
  ReplicaBoundary,
  ReplicaT3HistoryRecord,
  type NativeThreadId,
  type ReplicaCandidateNode,
} from "./MeshSessionReplicaProtocol.ts";
import type {
  ReplicateCompletedTurnInput,
  ReplicateCompletedTurnResult,
} from "./MeshSessionReplicaService.ts";
import type { RecoveredReplicaResult } from "./MeshSessionReplicaStore.ts";
import {
  recordThreadOwnershipInMemory,
  setLocalThreadFenceEnvironment,
} from "./MeshThreadOwnershipFence.ts";
import {
  assertLocalThreadWritableInTransaction,
  getSubscriptionCursorResetInTransaction,
  inspectThreadDrainStateInTransaction,
  listWriterHandoffs,
  lookupCommandReceiptInTransaction,
  MeshWriterNotLocalError,
  readWriterHandoffInTransaction,
  recordImportedCommandReceiptInTransaction,
  upsertWriterHandoffInTransaction,
  WriterYieldRecord,
  type SubscriptionCursorResetDecision,
  type WriterHandoffRecord,
  type WriterWriteKind,
} from "./MeshWriterHandoffStore.ts";

export const HandoffFaultStage = Schema.Literals([
  "after_prepare",
  "after_drain",
  "after_tail_replicate",
  "after_target_stage",
  "after_source_yield",
  "after_target_activate",
  "after_notify",
]);
export type HandoffFaultStage = typeof HandoffFaultStage.Type;

export class MeshWriterHandoffError extends Schema.TaggedError<MeshWriterHandoffError>()(
  "MeshWriterHandoffError",
  {
    stage: Schema.Literals([
      "prepare",
      "drain",
      "tail_replicate",
      "stage_target",
      "yield",
      "activate",
      "abort",
      "resume",
      "reconcile",
    ]),
    code: Schema.Literals([
      "invalid_state",
      "unconfirmed_in_flight_work",
      "unknown_side_effect",
      "source_mutated_during_handoff",
      "replica_failed",
      "native_resume_failed",
      "workspace_binding_failed",
      "cannot_abort_after_yield",
      "missing_or_invalid_yield_proof",
      "stale_generation",
      "transport_failed",
      "fault_injected",
    ]),
    reason: Schema.String,
    threadId: Schema.optional(ThreadId),
    handoffId: Schema.optional(Schema.String),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `Writer handoff ${this.stage} failed (${this.code}): ${this.reason}`;
  }
}

export const StageHandoffTargetRequest = Schema.Struct({
  lineage: Schema.optionalKey(
    Schema.Struct({
      originEnvironmentId: EnvironmentId,
      legacyEnvironmentIds: Schema.Array(EnvironmentId),
    }),
  ),
  handoffId: TrimmedNonEmptyString,
  threadId: ThreadId,
  projectId: ProjectId,
  sourceEnvironmentId: EnvironmentId,
  targetEnvironmentId: EnvironmentId,
  writerGeneration: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  sourceFinalSequence: NonNegativeInt,
  boundary: ReplicaBoundary,
  t3History: ReplicaT3HistoryRecord,
  commandReceipts: Schema.Array(
    Schema.Struct({
      commandId: CommandId,
      commandType: Schema.String,
      status: Schema.Literals(["accepted", "rejected"]),
      error: Schema.NullOr(Schema.String),
      sourceResultSequence: NonNegativeInt,
      recordedAt: Schema.String,
    }),
  ),
});
export type StageHandoffTargetRequest = typeof StageHandoffTargetRequest.Type;

export const StageHandoffTargetResponse = Schema.Struct({
  staged: Schema.Literal(true),
  handoffId: TrimmedNonEmptyString,
  threadId: ThreadId,
  writerGeneration: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  targetSnapshotSequence: NonNegativeInt,
  nativeRolloutPath: Schema.String,
  recoverableRunOrdinal: Schema.Int.check(Schema.isGreaterThanOrEqualTo(-1)),
});
export type StageHandoffTargetResponse = typeof StageHandoffTargetResponse.Type;

export const ActivateHandoffTargetResponse = Schema.Struct({
  activated: Schema.Literal(true),
  alreadyActivated: Schema.Boolean,
  handoffId: TrimmedNonEmptyString,
  threadId: ThreadId,
  sourceEnvironmentId: EnvironmentId,
  targetEnvironmentId: EnvironmentId,
  writerGeneration: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  targetSnapshotSequence: NonNegativeInt,
});
export type ActivateHandoffTargetResponse = typeof ActivateHandoffTargetResponse.Type;

export interface ReplicaSenderPort {
  readonly replicateCompletedTurn: (
    input: ReplicateCompletedTurnInput,
  ) => Effect.Effect<ReplicateCompletedTurnResult, MeshSessionReplicaError>;
}

export interface ReplicaReceiverPort {
  readonly recoverReplica: (input: {
    readonly sourceEnvironmentId: EnvironmentId;
    readonly threadId: ThreadId;
    readonly targetCodexHome: string;
    readonly expectedNativeId?: string;
    readonly expectedBoundary?: ReplicaBoundary;
  }) => Effect.Effect<RecoveredReplicaResult, MeshSessionReplicaError>;
}

export interface MeshWriterHandoffTransport {
  readonly stageTarget: (
    targetEnvironmentId: EnvironmentId,
    request: StageHandoffTargetRequest,
  ) => Effect.Effect<StageHandoffTargetResponse, MeshWriterHandoffError>;
  readonly activateTarget: (
    targetEnvironmentId: EnvironmentId,
    yieldRecord: WriterYieldRecord,
  ) => Effect.Effect<ActivateHandoffTargetResponse, MeshWriterHandoffError>;
  readonly abortTarget: (
    targetEnvironmentId: EnvironmentId,
    input: {
      readonly handoffId: string;
      readonly threadId: ThreadId;
      readonly sourceEnvironmentId: EnvironmentId;
      readonly writerGeneration: number;
    },
  ) => Effect.Effect<void, MeshWriterHandoffError>;
  readonly notifyHandoffComplete?: (
    ack: ActivateHandoffTargetResponse,
  ) => Effect.Effect<void, MeshWriterHandoffError>;
}

export interface MeshWriterHandoffServiceConfig {
  readonly localEnvironmentId: EnvironmentId;
  readonly targetCodexHome?: string;
  readonly resolveTargetCodexHome?: Effect.Effect<string | undefined>;
  readonly replicaSender?: ReplicaSenderPort;
  readonly replicaReceiver?: ReplicaReceiverPort;
  readonly transport?: MeshWriterHandoffTransport;
  readonly verifyNativeResume?: (
    recovered: RecoveredReplicaResult,
  ) => Effect.Effect<boolean, MeshWriterHandoffError>;
  readonly verifyWorkspaceBindings?: (
    bindings: ReplicaT3HistoryRecord["workspaceBindings"],
    targetProjectId: ProjectId,
  ) => Effect.Effect<boolean, MeshWriterHandoffError>;
  readonly onStageReached?: (
    stage: HandoffFaultStage,
    context: { readonly handoffId: string; readonly threadId: ThreadId },
  ) => Effect.Effect<void, MeshWriterHandoffError>;
}

export interface PlannedHandoffExecutionInput {
  readonly handoffId?: string;
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly targetEnvironmentId: EnvironmentId;
  readonly nativeThreadId: NativeThreadId;
  readonly rolloutFilePath: string;
  readonly rolloutSnapshot?: ReplicateCompletedTurnInput["rolloutSnapshot"];
  readonly buildT3History: (
    latestEventSequence: number,
  ) => Effect.Effect<ReplicaT3HistoryRecord, MeshWriterHandoffError>;
  readonly candidates: ReadonlyArray<ReplicaCandidateNode>;
  readonly homeEnvironmentIds?: ReadonlyArray<EnvironmentId>;
  readonly checkUnconfirmedWork?: Effect.Effect<boolean, MeshWriterHandoffError>;
}

export interface PlannedHandoffResult {
  readonly handoffId: string;
  readonly threadId: ThreadId;
  readonly sourceEnvironmentId: EnvironmentId;
  readonly targetEnvironmentId: EnvironmentId;
  readonly writerGeneration: number;
  readonly sourceFinalSequence: number;
  readonly targetSnapshotSequence: number;
  readonly alreadyActivated: boolean;
}

export interface ReconcileLostCompletionInput {
  readonly threadId: ThreadId;
  readonly commandId: CommandId;
  readonly commandType: string;
  readonly probeRuntimeOutcome: Effect.Effect<
    | { readonly status: "completed"; readonly outputDigest: string }
    | { readonly status: "rejected"; readonly error: string }
    | { readonly status: "unknown"; readonly reason: string },
    MeshWriterHandoffError
  >;
}

export type ReconcileLostCompletionResult =
  | {
      readonly action: "already_recorded";
      readonly reexecuted: false;
      readonly status: "accepted" | "rejected";
      readonly resultSequence: number;
    }
  | {
      readonly action: "recovered_result";
      readonly reexecuted: false;
      readonly status: "accepted" | "rejected";
      readonly resultSequence: number;
    }
  | {
      readonly action: "blocked_unconfirmed";
      readonly reexecuted: false;
      readonly reason: string;
    };

function mapReplicaError(
  stage: MeshWriterHandoffError["stage"],
  threadId: ThreadId,
  handoffId: string,
) {
  return (cause: MeshSessionReplicaError) =>
    new MeshWriterHandoffError({
      stage,
      code: "replica_failed",
      reason: cause.message,
      threadId,
      handoffId,
      cause,
    });
}

const eventJson = Schema.fromJsonString(OrchestrationV2DomainEventJson);
const encodeEvent = Schema.encodeEffect(eventJson);
const decodeEvent = Schema.decodeEffect(eventJson);
const sameHistory = Schema.toEquivalence(ReplicaT3HistoryRecord);
const sameEvent = Schema.toEquivalence(OrchestrationV2DomainEventJson);
const localEvent = (
  event: OrchestrationV2DomainEvent,
  projectId: ProjectId,
): OrchestrationV2DomainEvent => {
  if (
    event.type.startsWith("thread.") &&
    "projectId" in event.payload &&
    "lineage" in event.payload
  ) {
    return { ...event, payload: { ...event.payload, projectId } } as OrchestrationV2DomainEvent;
  }
  return event;
};
const isMeshWriterHandoffError = Schema.is(MeshWriterHandoffError);
const isMeshWriterNotLocalError = Schema.is(MeshWriterNotLocalError);

function mapSqlError(
  stage: MeshWriterHandoffError["stage"],
  threadId?: ThreadId,
  handoffId?: string,
) {
  return (cause: unknown) =>
    isMeshWriterHandoffError(cause)
      ? cause
      : new MeshWriterHandoffError({
          stage,
          code: "invalid_state",
          reason: cause instanceof Error ? cause.message : String(cause),
          ...(threadId === undefined ? {} : { threadId }),
          ...(handoffId === undefined ? {} : { handoffId }),
          cause,
        });
}
export const makeMeshWriterHandoffService = Effect.fn("MeshWriterHandoffService.make")(function* (
  config: MeshWriterHandoffServiceConfig,
) {
  const sql = yield* SqlClient.SqlClient;
  const mutex = yield* Semaphore.make(1);
  const readHistory = Effect.fn("MeshWriterHandoff.readHistory")(
    function* (threadId: ThreadId) {
      const events = yield* ApplicationEvents.OrchestrationEventStore;
      return yield* events.readAgentEvents({ threadId }).pipe(Stream.runCollect);
    },
    Effect.provide(ApplicationEvents.layer),
    Effect.provideService(SqlClient.SqlClient, sql),
  );
  const planImport = Effect.fn("MeshWriterHandoff.planImport")(function* (
    history: ReplicaT3HistoryRecord,
    projectId: ProjectId,
  ) {
    const events = yield* Effect.forEach(history.applicationEvents ?? [], (line) =>
      decodeEvent(line),
    );
    const existing = yield* readHistory(history.threadId);
    const ids = new Set(events.map((e) => e.id));
    const localized = events.map((e) => localEvent(e, projectId));
    if (
      events[0]?.type !== "thread.created" ||
      events.some((e) => e.threadId !== history.threadId) ||
      ids.size !== events.length ||
      existing.some((e, i) => !localized[i] || !sameEvent(e.event, localized[i])) ||
      (existing.length > 0 &&
        events.length === existing.length &&
        existing[0]?.event.type === "thread.created" &&
        existing[0].event.payload.projectId !== projectId)
    ) {
      return yield* new MeshWriterHandoffError({
        stage: "stage_target",
        code: "invalid_state",
        reason: "Missing or divergent thread history.",
        threadId: history.threadId,
      });
    }
    return { events: localized, prefix: existing.length };
  });

  setLocalThreadFenceEnvironment(config.localEnvironmentId);

  const hydrateFenceFromStore = Effect.fn("MeshWriterHandoffService.hydrateFenceFromStore")(
    function* () {
      const records = yield* listWriterHandoffs(sql);
      for (const record of records) {
        if (
          record.role === "source" &&
          (record.state === "yielded" || record.state === "completed")
        ) {
          recordThreadOwnershipInMemory({
            threadId: record.threadId,
            ownerEnvironmentId: record.targetEnvironmentId,
            ownerEpoch: record.writerGeneration,
          });
        } else if (record.role === "target" && record.state === "staged_inactive") {
          recordThreadOwnershipInMemory({
            threadId: record.threadId,
            ownerEnvironmentId: record.sourceEnvironmentId,
            ownerEpoch: record.writerGeneration - 1,
          });
        } else if (record.role === "target" && record.state === "activated") {
          recordThreadOwnershipInMemory({
            threadId: record.threadId,
            ownerEnvironmentId: record.targetEnvironmentId,
            ownerEpoch: record.writerGeneration,
          });
        }
      }
      return records;
    },
  );

  yield* hydrateFenceFromStore();

  const fireStageHook = (stage: HandoffFaultStage, handoffId: string, threadId: ThreadId) =>
    config.onStageReached === undefined
      ? Effect.void
      : config.onStageReached(stage, { handoffId, threadId });

  const loadLocalReceiptsInTransaction = (threadId: ThreadId) =>
    sql<{
      readonly command_id: string;
      readonly command_type: string;
      readonly status: "accepted" | "rejected";
      readonly error: string | null;
      readonly result_sequence: number;
      readonly accepted_at: string;
    }>`
      SELECT command_id, command_type, status, error, result_sequence, accepted_at
      FROM orchestration_command_receipts
      WHERE aggregate_kind = 'thread'
        AND aggregate_id = ${threadId}
      ORDER BY result_sequence ASC, command_id ASC
    `.pipe(
      Effect.map((rows) =>
        rows.map((row) => ({
          commandId: CommandId.make(row.command_id),
          commandType: row.command_type,
          status: row.status,
          error: row.error,
          sourceResultSequence: row.result_sequence,
          recordedAt: row.accepted_at,
        })),
      ),
    );

  const stageHandoffTarget = Effect.fn("MeshWriterHandoffService.stageHandoffTarget")(function* (
    request: StageHandoffTargetRequest,
  ): Effect.fn.Return<StageHandoffTargetResponse, MeshWriterHandoffError> {
    if (request.targetEnvironmentId !== config.localEnvironmentId) {
      return yield* new MeshWriterHandoffError({
        stage: "stage_target",
        code: "invalid_state",
        reason: "Target handoff request does not match local environment.",
        threadId: request.threadId,
        handoffId: request.handoffId,
      });
    }
    if (request.sourceEnvironmentId === config.localEnvironmentId) {
      return yield* new MeshWriterHandoffError({
        stage: "stage_target",
        code: "invalid_state",
        reason: "Source and target environments must be distinct.",
        threadId: request.threadId,
        handoffId: request.handoffId,
      });
    }
    if (request.t3History.commandReceipts.some((receipt) => receipt.status === "unknown")) {
      return yield* new MeshWriterHandoffError({
        stage: "stage_target",
        code: "unknown_side_effect",
        reason: "Refused to stage handoff containing unknown command receipt outcome.",
        threadId: request.threadId,
        handoffId: request.handoffId,
      });
    }

    const lineage = request.lineage;
    const logicalId = deriveLegacyLogicalThreadId(
      lineage?.originEnvironmentId ?? request.sourceEnvironmentId,
      request.threadId,
    );
    const localAlias = yield* readThreadAliasInTransaction(sql, request.threadId).pipe(
      Effect.mapError(mapSqlError("stage_target", request.threadId)),
    );
    if (
      (localAlias && (localAlias.conflicted || localAlias.logicalThreadId !== logicalId)) ||
      (lineage &&
        (!lineage.legacyEnvironmentIds.includes(request.sourceEnvironmentId) ||
          !lineage.legacyEnvironmentIds.includes(lineage.originEnvironmentId)))
    ) {
      return yield* new MeshWriterHandoffError({
        stage: "stage_target",
        code: "invalid_state",
        reason: "Thread lineage conflicts with target history.",
        threadId: request.threadId,
      });
    }
    const existing = yield* readWriterHandoffInTransaction(sql, request.threadId).pipe(
      Effect.mapError(mapSqlError("stage_target", request.threadId, request.handoffId)),
    );
    if (existing !== null) {
      if (
        existing.handoffId === request.handoffId &&
        existing.role === "target" &&
        existing.state === "staged_inactive" &&
        existing.targetSnapshotSequence !== null &&
        existing.nativeRolloutPath !== null &&
        existing.boundary !== null
      ) {
        const [staged] = yield* sql<{
          staged_project_id: string;
        }>`SELECT staged_project_id FROM mesh_writer_handoffs WHERE thread_id=${request.threadId}`.pipe(
          Effect.mapError(mapSqlError("stage_target", request.threadId)),
        );
        if (
          existing.sourceEnvironmentId !== request.sourceEnvironmentId ||
          existing.writerGeneration !== request.writerGeneration ||
          existing.sourceFinalSequence !== request.sourceFinalSequence ||
          !boundariesEqual(existing.boundary, request.boundary) ||
          !existing.t3History ||
          !sameHistory(existing.t3History, request.t3History) ||
          staged?.staged_project_id !== request.projectId
        ) {
          return yield* new MeshWriterHandoffError({
            stage: "stage_target",
            code: "invalid_state",
            reason: "Retry does not match staged handoff.",
            threadId: request.threadId,
            handoffId: request.handoffId,
          });
        }
        return {
          staged: true as const,
          handoffId: existing.handoffId,
          threadId: existing.threadId,
          writerGeneration: existing.writerGeneration,
          targetSnapshotSequence: existing.targetSnapshotSequence,
          nativeRolloutPath: existing.nativeRolloutPath,
          recoverableRunOrdinal: existing.boundary.runOrdinal,
        };
      }
      if (existing.writerGeneration >= request.writerGeneration) {
        return yield* new MeshWriterHandoffError({
          stage: "stage_target",
          code: "stale_generation",
          reason: `Existing generation ${existing.writerGeneration} is not older than ${request.writerGeneration}.`,
          threadId: request.threadId,
          handoffId: request.handoffId,
        });
      }
    }

    const resolvedTargetCodexHome =
      config.resolveTargetCodexHome !== undefined
        ? yield* config.resolveTargetCodexHome
        : undefined;
    const targetCodexHome =
      resolvedTargetCodexHome !== undefined && resolvedTargetCodexHome.trim().length > 0
        ? resolvedTargetCodexHome
        : config.targetCodexHome;
    if (
      config.replicaReceiver === undefined ||
      targetCodexHome === undefined ||
      targetCodexHome.trim().length === 0
    ) {
      return yield* new MeshWriterHandoffError({
        stage: "stage_target",
        code: "replica_failed",
        reason: "Target replica receiver or Codex home is not configured.",
        threadId: request.threadId,
        handoffId: request.handoffId,
      });
    }

    const plan = yield* planImport(request.t3History, request.projectId).pipe(
      Effect.mapError(mapSqlError("stage_target", request.threadId)),
    );
    const latestThread = plan.events.findLast(
      (e) => e.type.startsWith("thread.") && "activeProviderThreadId" in e.payload,
    );
    const activeId =
      latestThread && "activeProviderThreadId" in latestThread.payload
        ? latestThread.payload.activeProviderThreadId
        : null;
    const provider = plan.events.findLast(
      (e) => e.type === "provider-thread.updated" && e.payload.id === activeId,
    );
    if (
      request.t3History.threadId !== request.threadId ||
      request.t3History.sourceEnvironmentId !== request.sourceEnvironmentId ||
      !boundariesEqual(request.t3History.boundary, request.boundary) ||
      provider?.type !== "provider-thread.updated" ||
      !provider.payload.nativeThreadRef?.nativeId ||
      provider.payload.appThreadId !== request.threadId
    ) {
      return yield* new MeshWriterHandoffError({
        stage: "stage_target",
        code: "invalid_state",
        reason: "Thread history does not match the recovered native session.",
        threadId: request.threadId,
      });
    }
    if (config.verifyWorkspaceBindings !== undefined) {
      const bindingsOk = yield* config.verifyWorkspaceBindings(
        request.t3History.workspaceBindings,
        request.projectId,
      );
      if (!bindingsOk) {
        return yield* new MeshWriterHandoffError({
          stage: "stage_target",
          code: "workspace_binding_failed",
          reason: "Workspace binding verification failed on target.",
          threadId: request.threadId,
          handoffId: request.handoffId,
        });
      }
    }

    const recovered = yield* config.replicaReceiver
      .recoverReplica({
        sourceEnvironmentId: request.sourceEnvironmentId,
        threadId: request.threadId,
        targetCodexHome,
        expectedNativeId: provider.payload.nativeThreadRef.nativeId,
        expectedBoundary: request.boundary,
      })
      .pipe(Effect.mapError(mapReplicaError("stage_target", request.threadId, request.handoffId)));

    if (
      provider.payload.nativeThreadRef.nativeId !== recovered.nativeThreadId ||
      !boundariesEqual(recovered.boundary, request.boundary)
    ) {
      return yield* new MeshWriterHandoffError({
        stage: "stage_target",
        code: "replica_failed",
        reason: "Recovered dual-history boundary does not match handoff boundary.",
        threadId: request.threadId,
        handoffId: request.handoffId,
      });
    }

    if (config.verifyNativeResume !== undefined) {
      const resumeOk = yield* config.verifyNativeResume(recovered);
      if (!resumeOk) {
        return yield* new MeshWriterHandoffError({
          stage: "stage_target",
          code: "native_resume_failed",
          reason: "Native provider resume verification failed on target.",
          threadId: request.threadId,
          handoffId: request.handoffId,
        });
      }
    }

    const now = yield* Clock.currentTimeMillis;
    const targetSnapshotSequence = yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const [snapshot] = yield* sql<{ readonly sequence: number }>`
            SELECT COALESCE(MAX(sequence),0) AS sequence FROM orchestration_events
          `;
          const snapshotSeq = snapshot!.sequence;

          for (const receipt of request.commandReceipts) {
            yield* recordImportedCommandReceiptInTransaction(sql, {
              commandId: receipt.commandId,
              threadId: request.threadId,
              commandType: receipt.commandType,
              status: receipt.status,
              error: receipt.error,
              sourceEnvironmentId: request.sourceEnvironmentId,
              sourceResultSequence: receipt.sourceResultSequence,
              targetResultSequence: snapshotSeq,
              writerGeneration: request.writerGeneration,
              recordedAt: receipt.recordedAt,
            });
          }

          const stagedRecord: WriterHandoffRecord = {
            threadId: request.threadId,
            handoffId: request.handoffId,
            role: "target",
            state: "staged_inactive",
            sourceEnvironmentId: request.sourceEnvironmentId,
            targetEnvironmentId: request.targetEnvironmentId,
            writerGeneration: request.writerGeneration,
            sourceFinalSequence: request.sourceFinalSequence,
            targetSnapshotSequence: snapshotSeq,
            boundary: request.boundary,
            yieldProof: null,
            nativeRolloutPath: recovered.rolloutPath,
            t3History: request.t3History,
            lastError: null,
            createdAt: now,
            updatedAt: now,
            yieldedAt: null,
            activatedAt: null,
          };
          if (lineage) {
            const prior = yield* readThreadAliasInTransaction(sql, request.threadId);
            if (
              prior &&
              (prior.logicalThreadId !== logicalId ||
                prior.conflicted ||
                prior.writerGeneration >= request.writerGeneration)
            ) {
              return yield* new MeshWriterHandoffError({
                stage: "stage_target",
                code: "invalid_state",
                reason: "Thread lineage changed during staging.",
                threadId: request.threadId,
              });
            }
            const stagedAlias = applyWriterHandoffToThreadAlias(prior, stagedRecord);
            yield* upsertThreadAliasInTransaction(sql, {
              ...stagedAlias,
              logicalThreadId: logicalId,
              originEnvironmentId: lineage.originEnvironmentId,
              legacyRefs: [
                ...stagedAlias.legacyRefs,
                ...lineage.legacyEnvironmentIds.map((environmentId) => ({
                  environmentId,
                  threadId: request.threadId,
                })),
              ],
            });
          }
          yield* upsertWriterHandoffInTransaction(sql, stagedRecord);
          yield* sql`UPDATE mesh_writer_handoffs SET staged_project_id = ${request.projectId} WHERE thread_id = ${request.threadId}`;
          return snapshotSeq;
        }),
      )
      .pipe(Effect.mapError(mapSqlError("stage_target", request.threadId, request.handoffId)));

    recordThreadOwnershipInMemory({
      threadId: request.threadId,
      ownerEnvironmentId: request.sourceEnvironmentId,
      ownerEpoch: request.writerGeneration - 1,
    });

    return {
      staged: true as const,
      handoffId: request.handoffId,
      threadId: request.threadId,
      writerGeneration: request.writerGeneration,
      targetSnapshotSequence,
      nativeRolloutPath: recovered.rolloutPath,
      recoverableRunOrdinal: recovered.recoverableRunOrdinal,
    };
  }, mutex.withPermit);
  const activateHandoffTarget = Effect.fn("MeshWriterHandoffService.activateHandoffTarget")(
    function* (
      yieldRecord: WriterYieldRecord,
    ): Effect.fn.Return<ActivateHandoffTargetResponse, MeshWriterHandoffError> {
      if (
        yieldRecord.targetEnvironmentId !== config.localEnvironmentId ||
        yieldRecord.yieldedAt < 0
      ) {
        return yield* new MeshWriterHandoffError({
          stage: "activate",
          code: "missing_or_invalid_yield_proof",
          reason: "Yield proof target or timestamp is invalid.",
          threadId: yieldRecord.threadId,
          handoffId: yieldRecord.handoffId,
        });
      }

      const now = yield* Clock.currentTimeMillis;

      const result = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const current = yield* readWriterHandoffInTransaction(sql, yieldRecord.threadId);
            if (current === null || current.role !== "target") {
              return yield* new MeshWriterHandoffError({
                stage: "activate",
                code: "missing_or_invalid_yield_proof",
                reason: "Target thread has no staged handoff record.",
                threadId: yieldRecord.threadId,
                handoffId: yieldRecord.handoffId,
              });
            }
            if (
              current.handoffId !== yieldRecord.handoffId ||
              current.sourceEnvironmentId !== yieldRecord.sourceEnvironmentId ||
              current.targetEnvironmentId !== yieldRecord.targetEnvironmentId ||
              current.writerGeneration !== yieldRecord.writerGeneration ||
              current.sourceFinalSequence !== yieldRecord.sourceFinalSequence ||
              current.boundary === null ||
              !boundariesEqual(current.boundary, yieldRecord.boundary) ||
              current.targetSnapshotSequence === null
            ) {
              return yield* new MeshWriterHandoffError({
                stage: "activate",
                code: "missing_or_invalid_yield_proof",
                reason: "Yield proof does not match staged handoff metadata.",
                threadId: yieldRecord.threadId,
                handoffId: yieldRecord.handoffId,
              });
            }
            if (current.state === "activated") {
              return {
                activated: true as const,
                alreadyActivated: true,
                handoffId: current.handoffId,
                threadId: current.threadId,
                sourceEnvironmentId: current.sourceEnvironmentId,
                targetEnvironmentId: current.targetEnvironmentId,
                writerGeneration: current.writerGeneration,
                targetSnapshotSequence: current.targetSnapshotSequence,
              };
            }
            if (current.state !== "staged_inactive") {
              return yield* new MeshWriterHandoffError({
                stage: "activate",
                code: "invalid_state",
                reason: `Cannot activate target from state ${current.state}.`,
                threadId: yieldRecord.threadId,
                handoffId: yieldRecord.handoffId,
              });
            }

            const history = current.t3History;
            const [stage] = yield* sql<{
              readonly staged_project_id: string | null;
            }>`SELECT staged_project_id FROM mesh_writer_handoffs WHERE thread_id = ${current.threadId}`;
            const projectId = stage?.staged_project_id;
            if (!history || !projectId)
              return yield* new MeshWriterHandoffError({
                stage: "activate",
                code: "invalid_state",
                reason: "Missing staged history or primary project.",
                threadId: current.threadId,
                handoffId: current.handoffId,
              });
            const plan = yield* planImport(history, ProjectId.make(projectId));
            const activatedRecord: WriterHandoffRecord = {
              ...current,
              state: "activated",
              yieldProof: yieldRecord,
              updatedAt: now,
              yieldedAt: yieldRecord.yieldedAt,
              activatedAt: now,
            };
            yield* upsertWriterHandoffInTransaction(sql, activatedRecord);
            const targetSnapshotSequence = yield* Effect.gen(function* () {
              const store = yield* ApplicationEvents.OrchestrationEventStore;
              const projections = yield* Projections.ProjectionStoreV2;
              const missing = plan.events.slice(plan.prefix);
              if (missing.length) yield* store.appendAgentEvents({ events: missing });
              const [prior] =
                yield* sql`SELECT 1 FROM orchestration_v2_projection_threads WHERE thread_id=${current.threadId}`;
              for (const event of prior ? missing : plan.events) yield* projections.apply(event);
              yield* projections.getThreadProjection(current.threadId);
              return yield* store.latestApplicationSequence;
            }).pipe(
              Effect.provide(Layer.merge(ApplicationEvents.layer, Projections.layer)),
              Effect.provideService(SqlClient.SqlClient, sql),
            );
            yield* sql`UPDATE mesh_writer_handoffs SET target_snapshot_sequence=${targetSnapshotSequence} WHERE thread_id=${current.threadId}`;
            yield* sql`UPDATE orchestration_command_receipts SET result_sequence=${targetSnapshotSequence} WHERE command_id IN (SELECT command_id FROM mesh_writer_handoff_receipts WHERE thread_id=${current.threadId} AND writer_generation=${current.writerGeneration})`;
            yield* sql`UPDATE mesh_writer_handoff_receipts SET target_result_sequence=${targetSnapshotSequence} WHERE thread_id=${current.threadId} AND writer_generation=${current.writerGeneration}`;
            yield* sql`
              INSERT INTO mesh_thread_ownership_leases (
                thread_id,
                owner_environment_id,
                owner_epoch,
                updated_at
              )
              VALUES (
                ${yieldRecord.threadId},
                ${yieldRecord.targetEnvironmentId},
                ${yieldRecord.writerGeneration},
                ${now}
              )
              ON CONFLICT(thread_id) DO UPDATE SET
                owner_environment_id = excluded.owner_environment_id,
                owner_epoch = excluded.owner_epoch,
                updated_at = excluded.updated_at
              WHERE excluded.owner_epoch >= mesh_thread_ownership_leases.owner_epoch
            `;
            return {
              activated: true as const,
              alreadyActivated: false,
              handoffId: current.handoffId,
              threadId: current.threadId,
              sourceEnvironmentId: current.sourceEnvironmentId,
              targetEnvironmentId: current.targetEnvironmentId,
              writerGeneration: current.writerGeneration,
              targetSnapshotSequence,
            };
          }),
        )
        .pipe(
          Effect.mapError(mapSqlError("activate", yieldRecord.threadId, yieldRecord.handoffId)),
        );

      recordThreadOwnershipInMemory({
        threadId: yieldRecord.threadId,
        ownerEnvironmentId: yieldRecord.targetEnvironmentId,
        ownerEpoch: yieldRecord.writerGeneration,
      });

      yield* fireStageHook("after_target_activate", yieldRecord.handoffId, yieldRecord.threadId);
      return result;
    },
    mutex.withPermit,
  );

  const abortHandoffTarget = Effect.fn("MeshWriterHandoffService.abortHandoffTarget")(
    function* (input: {
      readonly handoffId: string;
      readonly threadId: ThreadId;
      readonly sourceEnvironmentId: EnvironmentId;
      readonly writerGeneration: number;
    }): Effect.fn.Return<void, MeshWriterHandoffError> {
      const now = yield* Clock.currentTimeMillis;
      yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const current = yield* readWriterHandoffInTransaction(sql, input.threadId);
            if (current === null || current.handoffId !== input.handoffId) return;
            if (current.state === "activated") {
              return yield* new MeshWriterHandoffError({
                stage: "abort",
                code: "cannot_abort_after_yield",
                reason: "Cannot abort an already activated target.",
                threadId: input.threadId,
                handoffId: input.handoffId,
              });
            }
            if (current.state === "staged_inactive") {
              yield* upsertWriterHandoffInTransaction(sql, {
                ...current,
                state: "aborted",
                updatedAt: now,
              });
            }
          }),
        )
        .pipe(Effect.mapError(mapSqlError("abort", input.threadId, input.handoffId)));
    },
    mutex.withPermit,
  );

  const abortPlannedHandoff = Effect.fn("MeshWriterHandoffService.abortPlannedHandoff")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly handoffId?: string;
    }): Effect.fn.Return<
      { readonly aborted: true; readonly handoffId: string },
      MeshWriterHandoffError
    > {
      const now = yield* Clock.currentTimeMillis;
      const aborted = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const current = yield* readWriterHandoffInTransaction(sql, input.threadId);
            if (current === null || current.role !== "source") {
              return yield* new MeshWriterHandoffError({
                stage: "abort",
                code: "invalid_state",
                reason: "No active source handoff exists to abort.",
                threadId: input.threadId,
                ...(input.handoffId === undefined ? {} : { handoffId: input.handoffId }),
              });
            }
            if (input.handoffId !== undefined && current.handoffId !== input.handoffId) {
              return yield* new MeshWriterHandoffError({
                stage: "abort",
                code: "invalid_state",
                reason: "Handoff ID mismatch during abort.",
                threadId: input.threadId,
                handoffId: input.handoffId,
              });
            }
            if (current.state === "yielded" || current.state === "completed") {
              return yield* new MeshWriterHandoffError({
                stage: "abort",
                code: "cannot_abort_after_yield",
                reason:
                  "Source has already durably yielded write ownership and cannot resume writing.",
                threadId: input.threadId,
                handoffId: current.handoffId,
              });
            }
            const nextRecord: WriterHandoffRecord = {
              ...current,
              state: "aborted",
              updatedAt: now,
            };
            yield* upsertWriterHandoffInTransaction(sql, nextRecord);
            return nextRecord;
          }),
        )
        .pipe(Effect.mapError(mapSqlError("abort", input.threadId, input.handoffId)));

      if (config.transport !== undefined) {
        yield* config.transport
          .abortTarget(aborted.targetEnvironmentId, {
            handoffId: aborted.handoffId,
            threadId: aborted.threadId,
            sourceEnvironmentId: aborted.sourceEnvironmentId,
            writerGeneration: aborted.writerGeneration,
          })
          .pipe(Effect.ignore);
      }

      return { aborted: true as const, handoffId: aborted.handoffId };
    },
    mutex.withPermit,
  );

  const deliverYieldAndComplete = Effect.fn("MeshWriterHandoffService.deliverYieldAndComplete")(
    function* (
      yieldRecord: WriterYieldRecord,
    ): Effect.fn.Return<PlannedHandoffResult, MeshWriterHandoffError> {
      if (config.transport === undefined) {
        return yield* new MeshWriterHandoffError({
          stage: "activate",
          code: "transport_failed",
          reason: "Handoff transport is not configured.",
          threadId: yieldRecord.threadId,
          handoffId: yieldRecord.handoffId,
        });
      }
      const ack = yield* config.transport.activateTarget(
        yieldRecord.targetEnvironmentId,
        yieldRecord,
      );
      if (
        ack.activated !== true ||
        ack.handoffId !== yieldRecord.handoffId ||
        ack.threadId !== yieldRecord.threadId ||
        ack.sourceEnvironmentId !== yieldRecord.sourceEnvironmentId ||
        ack.targetEnvironmentId !== yieldRecord.targetEnvironmentId ||
        ack.writerGeneration !== yieldRecord.writerGeneration ||
        !Number.isInteger(ack.targetSnapshotSequence) ||
        ack.targetSnapshotSequence < 0
      ) {
        return yield* new MeshWriterHandoffError({
          stage: "activate",
          code: "invalid_state",
          reason: "Activate acknowledgment does not match yield proof identity or generation.",
          threadId: yieldRecord.threadId,
          handoffId: yieldRecord.handoffId,
        });
      }
      const now = yield* Clock.currentTimeMillis;
      yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const current = yield* readWriterHandoffInTransaction(sql, yieldRecord.threadId);
            if (current === null || current.handoffId !== yieldRecord.handoffId) return;
            yield* upsertWriterHandoffInTransaction(sql, {
              ...current,
              state: "completed",
              targetSnapshotSequence: ack.targetSnapshotSequence,
              updatedAt: now,
              activatedAt: now,
            });
          }),
        )
        .pipe(
          Effect.mapError(mapSqlError("activate", yieldRecord.threadId, yieldRecord.handoffId)),
        );

      if (config.transport.notifyHandoffComplete !== undefined) {
        yield* config.transport.notifyHandoffComplete(ack);
      }
      yield* fireStageHook("after_notify", yieldRecord.handoffId, yieldRecord.threadId);

      return {
        handoffId: yieldRecord.handoffId,
        threadId: yieldRecord.threadId,
        sourceEnvironmentId: yieldRecord.sourceEnvironmentId,
        targetEnvironmentId: yieldRecord.targetEnvironmentId,
        writerGeneration: yieldRecord.writerGeneration,
        sourceFinalSequence: yieldRecord.sourceFinalSequence,
        targetSnapshotSequence: ack.targetSnapshotSequence,
        alreadyActivated: ack.alreadyActivated,
      };
    },
  );
  const executePlannedHandoff = Effect.fn("MeshWriterHandoffService.executePlannedHandoff")(
    function* (
      input: PlannedHandoffExecutionInput,
    ): Effect.fn.Return<PlannedHandoffResult, MeshWriterHandoffError> {
      if (input.targetEnvironmentId === config.localEnvironmentId) {
        return yield* new MeshWriterHandoffError({
          stage: "prepare",
          code: "invalid_state",
          reason: "Cannot hand off a thread to the same environment.",
          threadId: input.threadId,
        });
      }
      if (config.replicaSender === undefined || config.transport === undefined) {
        return yield* new MeshWriterHandoffError({
          stage: "prepare",
          code: "transport_failed",
          reason: "Replica sender and handoff transport are required for planned handoff.",
          threadId: input.threadId,
        });
      }

      const now0 = yield* Clock.currentTimeMillis;
      const existing = yield* readWriterHandoffInTransaction(sql, input.threadId).pipe(
        Effect.mapError(mapSqlError("prepare", input.threadId, input.handoffId)),
      );

      if (existing !== null && existing.role === "source") {
        if (existing.state === "completed") {
          if (
            (input.handoffId === undefined || existing.handoffId === input.handoffId) &&
            existing.targetEnvironmentId === input.targetEnvironmentId
          ) {
            return {
              handoffId: existing.handoffId,
              threadId: existing.threadId,
              sourceEnvironmentId: existing.sourceEnvironmentId,
              targetEnvironmentId: existing.targetEnvironmentId,
              writerGeneration: existing.writerGeneration,
              sourceFinalSequence: existing.sourceFinalSequence ?? 0,
              targetSnapshotSequence: existing.targetSnapshotSequence ?? 0,
              alreadyActivated: true,
            };
          }
          return yield* new MeshWriterHandoffError({
            stage: "prepare",
            code: "invalid_state",
            reason: "Thread was already handed off from this node.",
            threadId: input.threadId,
            handoffId: existing.handoffId,
          });
        }
        if (existing.state === "yielded") {
          if (
            (input.handoffId !== undefined && existing.handoffId !== input.handoffId) ||
            existing.targetEnvironmentId !== input.targetEnvironmentId
          ) {
            return yield* new MeshWriterHandoffError({
              stage: "activate",
              code: "invalid_state",
              reason: "Yielded handoff does not match retry target or handoff identity.",
              threadId: input.threadId,
              handoffId: existing.handoffId,
            });
          }
          if (existing.yieldProof === null) {
            return yield* new MeshWriterHandoffError({
              stage: "activate",
              code: "invalid_state",
              reason: "Yielded handoff record is missing its yield proof.",
              threadId: input.threadId,
              handoffId: existing.handoffId,
            });
          }
          return yield* deliverYieldAndComplete(existing.yieldProof);
        }
      }

      const resumingInProgress =
        existing !== null &&
        existing.role === "source" &&
        existing.targetEnvironmentId === input.targetEnvironmentId &&
        (existing.state === "preparing" ||
          existing.state === "draining" ||
          existing.state === "tail_replicating" ||
          existing.state === "target_staging") &&
        (input.handoffId === undefined || existing.handoffId === input.handoffId);

      const nextGeneration = resumingInProgress
        ? existing.writerGeneration
        : (existing?.writerGeneration ?? 0) + 1;
      const handoffId = resumingInProgress
        ? existing.handoffId
        : (input.handoffId ?? `handoff:${input.threadId}:gen-${nextGeneration}:${now0}`);

      let record: WriterHandoffRecord = resumingInProgress
        ? existing
        : {
            threadId: input.threadId,
            handoffId,
            role: "source",
            state: "preparing",
            sourceEnvironmentId: config.localEnvironmentId,
            targetEnvironmentId: input.targetEnvironmentId,
            writerGeneration: nextGeneration,
            sourceFinalSequence: null,
            targetSnapshotSequence: null,
            boundary: null,
            yieldProof: null,
            nativeRolloutPath: input.rolloutFilePath,
            t3History: null,
            lastError: null,
            createdAt: now0,
            updatedAt: now0,
            yieldedAt: null,
            activatedAt: null,
          };

      if (!resumingInProgress) {
        yield* sql
          .withTransaction(
            Effect.gen(function* () {
              yield* assertLocalThreadWritableInTransaction(sql, {
                threadId: input.threadId,
                localEnvironmentId: config.localEnvironmentId,
                writeKind: "command",
              });
              yield* upsertWriterHandoffInTransaction(sql, record);
            }),
          )
          .pipe(
            Effect.mapError((cause) =>
              isMeshWriterNotLocalError(cause)
                ? new MeshWriterHandoffError({
                    stage: "prepare",
                    code: "invalid_state",
                    reason: cause.message,
                    threadId: input.threadId,
                    handoffId,
                    cause,
                  })
                : mapSqlError("prepare", input.threadId, handoffId)(cause),
            ),
          );
      }

      if (record.state === "preparing") {
        const preDrain = yield* inspectThreadDrainStateInTransaction(sql, input.threadId).pipe(
          Effect.mapError(mapSqlError("prepare", input.threadId, handoffId)),
        );
        const preHistory = yield* input.buildT3History(preDrain.latestEventSequence);
        const preReplicated = yield* config.replicaSender
          .replicateCompletedTurn({
            threadId: input.threadId,
            nativeThreadId: input.nativeThreadId,
            rolloutFilePath: input.rolloutFilePath,
            ...(input.rolloutSnapshot === undefined
              ? {}
              : { rolloutSnapshot: input.rolloutSnapshot }),
            runStatus: "completed",
            t3History: preHistory,
            candidates: input.candidates,
            preferredNodes: [input.targetEnvironmentId],
            ...(input.homeEnvironmentIds === undefined
              ? {}
              : { homeEnvironmentIds: input.homeEnvironmentIds }),
          })
          .pipe(Effect.mapError(mapReplicaError("prepare", input.threadId, handoffId)));
        if (
          preReplicated.status !== "replicated" ||
          preReplicated.targetEnvironmentId !== input.targetEnvironmentId
        ) {
          return yield* new MeshWriterHandoffError({
            stage: "prepare",
            code: "replica_failed",
            reason: "Target environment did not accept pre-replication.",
            threadId: input.threadId,
            handoffId,
          });
        }
        yield* fireStageHook("after_prepare", handoffId, input.threadId);

        const drainTs = yield* Clock.currentTimeMillis;
        record = {
          ...record,
          state: "draining",
          updatedAt: drainTs,
        };
        yield* sql
          .withTransaction(upsertWriterHandoffInTransaction(sql, record))
          .pipe(Effect.mapError(mapSqlError("drain", input.threadId, handoffId)));
      }

      if (record.state === "draining") {
        if (input.checkUnconfirmedWork !== undefined) {
          const hasUnconfirmed = yield* input.checkUnconfirmedWork;
          if (hasUnconfirmed) {
            return yield* new MeshWriterHandoffError({
              stage: "drain",
              code: "unknown_side_effect",
              reason:
                "Refused to enter yield while an in-flight operation has an unconfirmed outcome.",
              threadId: input.threadId,
              handoffId,
            });
          }
        }
        const draining = record;
        record = yield* sql
          .withTransaction(
            Effect.gen(function* () {
              const drainState = yield* inspectThreadDrainStateInTransaction(sql, input.threadId);
              if (!drainState.drained) {
                const hasUnknown =
                  drainState.processBoundEffectIds.length > 0 ||
                  drainState.unknownEffectIds.length > 0;
                return yield* new MeshWriterHandoffError({
                  stage: "drain",
                  code: hasUnknown ? "unknown_side_effect" : "unconfirmed_in_flight_work",
                  reason: `Thread has unsettled work (activeRuns=${drainState.activeRunIds.length}, processBound=${drainState.processBoundEffectIds.length}, replaySafe=${drainState.replaySafeEffectIds.length}, unknown=${drainState.unknownEffectIds.length}).`,
                  threadId: input.threadId,
                  handoffId,
                });
              }
              const frozen: WriterHandoffRecord = {
                ...draining,
                state: "tail_replicating",
                sourceFinalSequence: drainState.latestEventSequence,
                updatedAt: yield* Clock.currentTimeMillis,
              };
              yield* upsertWriterHandoffInTransaction(sql, frozen);
              return frozen;
            }),
          )
          .pipe(
            Effect.mapError((error) =>
              isMeshWriterHandoffError(error)
                ? error
                : mapSqlError("drain", input.threadId, handoffId)(error),
            ),
          );
        yield* fireStageHook("after_drain", handoffId, input.threadId);
      }

      if (record.state === "tail_replicating") {
        const tailDrain = yield* inspectThreadDrainStateInTransaction(sql, input.threadId).pipe(
          Effect.mapError(mapSqlError("tail_replicate", input.threadId, handoffId)),
        );
        if (!tailDrain.drained) {
          return yield* new MeshWriterHandoffError({
            stage: "tail_replicate",
            code: "unconfirmed_in_flight_work",
            reason: "New unsettled work appeared before tail replication completed.",
            threadId: input.threadId,
            handoffId,
          });
        }
        const tailHistory = yield* input.buildT3History(tailDrain.latestEventSequence);
        if (tailHistory.commandReceipts.some((receipt) => receipt.status === "unknown")) {
          return yield* new MeshWriterHandoffError({
            stage: "tail_replicate",
            code: "unknown_side_effect",
            reason: "Refused to replicate unknown command receipt outcome for handoff.",
            threadId: input.threadId,
            handoffId,
          });
        }
        const tailReplicated = yield* config.replicaSender
          .replicateCompletedTurn({
            threadId: input.threadId,
            nativeThreadId: input.nativeThreadId,
            rolloutFilePath: input.rolloutFilePath,
            ...(input.rolloutSnapshot === undefined
              ? {}
              : { rolloutSnapshot: input.rolloutSnapshot }),
            runStatus: "completed",
            t3History: tailHistory,
            candidates: input.candidates,
            preferredNodes: [input.targetEnvironmentId],
            ...(input.homeEnvironmentIds === undefined
              ? {}
              : { homeEnvironmentIds: input.homeEnvironmentIds }),
          })
          .pipe(Effect.mapError(mapReplicaError("tail_replicate", input.threadId, handoffId)));
        if (
          tailReplicated.status !== "replicated" ||
          tailReplicated.targetEnvironmentId !== input.targetEnvironmentId ||
          tailReplicated.ack.committedBoundary === null ||
          !boundariesEqual(tailReplicated.ack.committedBoundary, tailHistory.boundary)
        ) {
          return yield* new MeshWriterHandoffError({
            stage: "tail_replicate",
            code: "replica_failed",
            reason: "Tail replication did not commit both histories at the same boundary.",
            threadId: input.threadId,
            handoffId,
          });
        }
        yield* fireStageHook("after_tail_replicate", handoffId, input.threadId);

        const stageTs = yield* Clock.currentTimeMillis;
        record = {
          ...record,
          state: "target_staging",
          sourceFinalSequence: tailDrain.latestEventSequence,
          boundary: tailHistory.boundary,
          t3History: tailHistory,
          updatedAt: stageTs,
        };
        yield* sql
          .withTransaction(upsertWriterHandoffInTransaction(sql, record))
          .pipe(Effect.mapError(mapSqlError("stage_target", input.threadId, handoffId)));
      }

      if (record.state === "target_staging") {
        if (
          record.boundary === null ||
          record.t3History === null ||
          record.sourceFinalSequence === null
        ) {
          return yield* new MeshWriterHandoffError({
            stage: "stage_target",
            code: "invalid_state",
            reason: "Missing tail boundary or history during target staging.",
            threadId: input.threadId,
            handoffId,
          });
        }
        const receipts = yield* loadLocalReceiptsInTransaction(input.threadId).pipe(
          Effect.mapError(mapSqlError("stage_target", input.threadId, handoffId)),
        );
        const alias = yield* readThreadAliasInTransaction(sql, input.threadId).pipe(
          Effect.mapError(mapSqlError("stage_target", input.threadId)),
        );
        if (
          !alias ||
          alias.conflicted ||
          alias.writerRef?.environmentId !== config.localEnvironmentId
        ) {
          return yield* new MeshWriterHandoffError({
            stage: "stage_target",
            code: "invalid_state",
            reason: "No unique source writer for handoff.",
            threadId: input.threadId,
          });
        }
        const stageAck = yield* config.transport.stageTarget(input.targetEnvironmentId, {
          lineage: {
            originEnvironmentId: alias.originEnvironmentId,
            legacyEnvironmentIds: alias.legacyRefs.map((ref) => ref.environmentId),
          },
          handoffId,
          threadId: input.threadId,
          projectId: input.projectId,
          sourceEnvironmentId: config.localEnvironmentId,
          targetEnvironmentId: input.targetEnvironmentId,
          writerGeneration: record.writerGeneration,
          sourceFinalSequence: record.sourceFinalSequence,
          boundary: record.boundary,
          t3History: {
            ...record.t3History,
            applicationEvents: yield* readHistory(input.threadId).pipe(
              Effect.flatMap((rows) => Effect.forEach(rows, (row) => encodeEvent(row.event))),
              Effect.mapError(mapSqlError("stage_target", input.threadId)),
            ),
          },
          commandReceipts: receipts,
        });
        if (
          stageAck.staged !== true ||
          stageAck.handoffId !== handoffId ||
          stageAck.threadId !== input.threadId ||
          stageAck.writerGeneration !== record.writerGeneration ||
          !Number.isInteger(stageAck.targetSnapshotSequence) ||
          stageAck.targetSnapshotSequence < 0
        ) {
          return yield* new MeshWriterHandoffError({
            stage: "stage_target",
            code: "invalid_state",
            reason: "Stage acknowledgment does not match handoff identity or generation.",
            threadId: input.threadId,
            handoffId,
          });
        }
        yield* fireStageHook("after_target_stage", handoffId, input.threadId);

        const yieldTs = yield* Clock.currentTimeMillis;
        const boundary = record.boundary;
        const expectedFinalSeq = record.sourceFinalSequence;
        const yieldProof: WriterYieldRecord = {
          handoffId,
          threadId: input.threadId,
          sourceEnvironmentId: config.localEnvironmentId,
          targetEnvironmentId: input.targetEnvironmentId,
          writerGeneration: record.writerGeneration,
          boundary,
          sourceFinalSequence: expectedFinalSeq,
          yieldedAt: yieldTs,
        };

        yield* sql
          .withTransaction(
            Effect.gen(function* () {
              const current = yield* readWriterHandoffInTransaction(sql, input.threadId);
              if (
                current === null ||
                current.handoffId !== handoffId ||
                current.state !== "target_staging"
              ) {
                return yield* new MeshWriterHandoffError({
                  stage: "yield",
                  code: "invalid_state",
                  reason: "Handoff state changed before atomic yield commit.",
                  threadId: input.threadId,
                  handoffId,
                });
              }
              const drainCheck = yield* inspectThreadDrainStateInTransaction(sql, input.threadId);
              if (!drainCheck.drained) {
                return yield* new MeshWriterHandoffError({
                  stage: "yield",
                  code: "unconfirmed_in_flight_work",
                  reason: "Unsettled work detected inside atomic yield transaction.",
                  threadId: input.threadId,
                  handoffId,
                });
              }
              if (drainCheck.latestEventSequence !== expectedFinalSeq) {
                return yield* new MeshWriterHandoffError({
                  stage: "yield",
                  code: "source_mutated_during_handoff",
                  reason: `Source sequence advanced from ${expectedFinalSeq} to ${drainCheck.latestEventSequence} before yield.`,
                  threadId: input.threadId,
                  handoffId,
                });
              }
              const yieldedRecord: WriterHandoffRecord = {
                ...current,
                state: "yielded",
                targetSnapshotSequence: stageAck.targetSnapshotSequence,
                yieldProof,
                updatedAt: yieldTs,
                yieldedAt: yieldTs,
              };
              yield* upsertWriterHandoffInTransaction(sql, yieldedRecord);
              yield* sql`
                INSERT INTO mesh_thread_ownership_leases (
                  thread_id,
                  owner_environment_id,
                  owner_epoch,
                  updated_at
                )
                VALUES (
                  ${input.threadId},
                  ${input.targetEnvironmentId},
                  ${current.writerGeneration},
                  ${yieldTs}
                )
                ON CONFLICT(thread_id) DO UPDATE SET
                  owner_environment_id = excluded.owner_environment_id,
                  owner_epoch = excluded.owner_epoch,
                  updated_at = excluded.updated_at
                WHERE excluded.owner_epoch >= mesh_thread_ownership_leases.owner_epoch
              `;
            }),
          )
          .pipe(Effect.mapError(mapSqlError("yield", input.threadId, handoffId)));

        recordThreadOwnershipInMemory({
          threadId: input.threadId,
          ownerEnvironmentId: input.targetEnvironmentId,
          ownerEpoch: record.writerGeneration,
        });

        yield* fireStageHook("after_source_yield", handoffId, input.threadId);
        return yield* deliverYieldAndComplete(yieldProof);
      }

      return yield* new MeshWriterHandoffError({
        stage: "prepare",
        code: "invalid_state",
        reason: `Unexpected handoff state ${record.state}.`,
        threadId: input.threadId,
        handoffId,
      });
    },
    mutex.withPermit,
  );

  const resumePendingHandoffs = Effect.fn("MeshWriterHandoffService.resumePendingHandoffs")(
    function* (): Effect.fn.Return<
      {
        readonly resumedYields: ReadonlyArray<PlannedHandoffResult>;
        readonly pendingPreYieldThreadIds: ReadonlyArray<ThreadId>;
        readonly stagedInactiveThreadIds: ReadonlyArray<ThreadId>;
      },
      MeshWriterHandoffError
    > {
      const records = yield* hydrateFenceFromStore().pipe(Effect.mapError(mapSqlError("resume")));
      const resumedYields: Array<PlannedHandoffResult> = [];
      const pendingPreYieldThreadIds: Array<ThreadId> = [];
      const stagedInactiveThreadIds: Array<ThreadId> = [];

      for (const record of records) {
        if (record.role === "source" && record.state === "yielded") {
          if (record.yieldProof === null) {
            return yield* new MeshWriterHandoffError({
              stage: "resume",
              code: "invalid_state",
              reason: "Yielded record is missing yield proof on restart.",
              threadId: record.threadId,
              handoffId: record.handoffId,
            });
          }
          const completed = yield* deliverYieldAndComplete(record.yieldProof);
          resumedYields.push(completed);
        } else if (
          record.role === "source" &&
          (record.state === "preparing" ||
            record.state === "draining" ||
            record.state === "tail_replicating" ||
            record.state === "target_staging")
        ) {
          pendingPreYieldThreadIds.push(record.threadId);
        } else if (record.role === "target" && record.state === "staged_inactive") {
          stagedInactiveThreadIds.push(record.threadId);
        }
      }

      return {
        resumedYields,
        pendingPreYieldThreadIds,
        stagedInactiveThreadIds,
      };
    },
    mutex.withPermit,
  );

  const reconcileRuntimeCompletionOnReconnect = Effect.fn(
    "MeshWriterHandoffService.reconcileRuntimeCompletionOnReconnect",
  )(function* (
    input: ReconcileLostCompletionInput,
  ): Effect.fn.Return<ReconcileLostCompletionResult, MeshWriterHandoffError> {
    const existing = yield* lookupCommandReceiptInTransaction(sql, {
      threadId: input.threadId,
      commandId: input.commandId,
    }).pipe(Effect.mapError(mapSqlError("reconcile", input.threadId)));
    if (existing !== null) {
      return {
        action: "already_recorded" as const,
        reexecuted: false as const,
        status: existing.status,
        resultSequence: existing.resultSequence,
      };
    }

    const outcome = yield* input.probeRuntimeOutcome;
    if (outcome.status === "unknown") {
      return {
        action: "blocked_unconfirmed" as const,
        reexecuted: false as const,
        reason: outcome.reason,
      };
    }

    const now = yield* Clock.currentTimeMillis;
    const nowIso = DateTime.formatIso(DateTime.makeUnsafe(now));
    const status = outcome.status === "completed" ? ("accepted" as const) : ("rejected" as const);
    const errorText = outcome.status === "rejected" ? outcome.error : null;

    const resultSequence = yield* sql
      .withTransaction(
        Effect.gen(function* () {
          yield* assertLocalThreadWritableInTransaction(sql, {
            threadId: input.threadId,
            localEnvironmentId: config.localEnvironmentId,
            writeKind: "internal_callback",
          });
          const [latest] = yield* sql<{ readonly sequence: number }>`
            SELECT COALESCE(MAX(sequence),0) AS sequence FROM orchestration_events
            WHERE aggregate_kind='thread' AND application_event_version=2 AND stream_id=${input.threadId}
          `;
          const seq = latest!.sequence;
          yield* sql`
            INSERT INTO orchestration_command_receipts (
              command_id,
              aggregate_kind,
              aggregate_id,
              command_type,
              accepted_at,
              result_sequence,
              status,
              error
            )
            VALUES (
              ${input.commandId},
              'thread',
              ${input.threadId},
              ${input.commandType},
              ${nowIso},
              ${seq},
              ${status},
              ${errorText}
            )
            ON CONFLICT(command_id) DO NOTHING
          `;
          return seq;
        }),
      )
      .pipe(Effect.mapError(mapSqlError("reconcile", input.threadId)));

    return {
      action: "recovered_result" as const,
      reexecuted: false as const,
      status,
      resultSequence,
    };
  }, mutex.withPermit);

  const getHandoffRecord = (threadId: ThreadId) => readWriterHandoffInTransaction(sql, threadId);

  const assertWritableInTransaction = (input: {
    readonly threadId: ThreadId;
    readonly writeKind: WriterWriteKind;
    readonly commandType?: string;
  }) =>
    assertLocalThreadWritableInTransaction(sql, {
      ...input,
      localEnvironmentId: config.localEnvironmentId,
    });

  const getSubscriptionCursorReset = (input: {
    readonly threadId: ThreadId;
    readonly clientWriterGeneration: number;
    readonly clientAfterSequence: number;
  }): Effect.Effect<SubscriptionCursorResetDecision, SqlError.SqlError> =>
    getSubscriptionCursorResetInTransaction(sql, input);

  return {
    executePlannedHandoff,
    stageHandoffTarget,
    activateHandoffTarget,
    abortPlannedHandoff,
    abortHandoffTarget,
    resumePendingHandoffs,
    reconcileRuntimeCompletionOnReconnect,
    getHandoffRecord,
    assertWritableInTransaction,
    getSubscriptionCursorReset,
    lookupCommandReceipt: (threadId: ThreadId, commandId: CommandId) =>
      lookupCommandReceiptInTransaction(sql, { threadId, commandId }),
  };
});

export class MeshWriterHandoffService extends Context.Service<
  MeshWriterHandoffService,
  Effect.Success<ReturnType<typeof makeMeshWriterHandoffService>>
>()("t3/mesh/MeshWriterHandoffService") {}

export const layerMeshWriterHandoffService = (config: MeshWriterHandoffServiceConfig) =>
  Layer.effect(MeshWriterHandoffService, makeMeshWriterHandoffService(config));
