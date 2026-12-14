// @effect-diagnostics nodeBuiltinImport:off globalJsonInEffect:off tryCatchInEffectGen:off
import {
  OrchestrationV2DomainEventJson,
  OrchestrationV2ThreadProjectionJson,
  OrchestrationV2ThreadShellJson,
  type EnvironmentId,
  type OrchestrationProjectShell,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ShellSnapshot,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
  type ThreadId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
import * as Stream from "effect/Stream";
import { AckPolicy, DeliverPolicy, RetentionPolicy, StorageType, StringCodec } from "nats";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { applyToProjection, emptyProjection } from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as EventStore from "../persistence/OrchestrationEventStore.ts";
import * as Projects from "../project/ProjectService.ts";
import {
  HOME_QA_SUBJECT_PREFIX,
  buildHomeQaSubject,
  coalescePendingHomeQaDeltas,
  decodeHomeQaArchiveDelta,
  extractHomeQaFromEvent,
  ingestHomeQaDelta as ingestHomeQaDeltaInSql,
  isThreadProjectionIdle,
  listHomeQaThreads as listHomeQaThreadsInSql,
  readHomeQaOutboxState,
  readHomeQaThread as readHomeQaThreadInSql,
  readHomeQaThreadByLegacyRef as readHomeQaThreadByLegacyRefInSql,
  resolveLocalClusterId,
  serializeHomeQaArchiveDelta,
  updateBusyRunsMap,
  writeHomeQaOutboxState,
  type HomeQaArchiveDelta,
  type HomeQaIngestResult,
  type HomeQaOutboxState,
} from "./MeshHomeQaArchive.ts";
import { getActiveNatsRuntime, onNatsMeshReady } from "./NatsMeshPlane.ts";

export interface MeshRemoteEventEnvelope {
  readonly originEnvironmentId: EnvironmentId;
  readonly sequence: number;
  readonly event: Record<string, unknown>;
  readonly isBaseline?: boolean;
  readonly projectShell?: OrchestrationProjectShell;
  readonly threadShell?: OrchestrationV2ThreadShell;
  readonly threadLocation?: "active" | "archive";
  readonly threadProjection?: OrchestrationV2ThreadProjection;
  readonly threadProjectionGzip?: string;
  readonly snapshotSequence?: number;
}

export interface MeshRemoteShellChange {
  readonly originEnvironmentId: EnvironmentId;
  readonly sequence: number;
  readonly aggregateKind: "project" | "thread";
  readonly aggregateId: string;
  readonly eventType: string;
}

export interface HomeQaPublishTransport {
  readonly publish: (
    subject: string,
    payload: string,
    options: { readonly msgID: string },
  ) => Effect.Effect<void, MeshReplicationError>;
}

export interface PublishPendingHomeQaOptions {
  readonly clusterId?: string;
  readonly linkAllowed?: boolean;
  readonly transport?: HomeQaPublishTransport | null;
  readonly isThreadIdle?: (threadId: ThreadId) => Effect.Effect<boolean>;
  readonly resolveLogicalThreadId?: (threadId: ThreadId) => ThreadId | null | undefined;
}

export interface PublishPendingHomeQaResult {
  readonly published: number;
  readonly deferredBusy: number;
  readonly deferredOffline: number;
  readonly scannedSequence: number;
  readonly ackedSequence: number;
}

const codec = StringCodec();
const streamName = "T3_ORCH_EVENTS";

export class MeshReplicationError extends Schema.TaggedError<MeshReplicationError>()(
  "MeshReplicationError",
  { message: Schema.String },
) {}

const encoded = (value: unknown) => JSON.stringify(value);
const fromJson = <A>(value: string): A => JSON.parse(value) as A;
const decodeJsonUnknown = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

const encodeThreadShellJsonEffect = Schema.encodeEffect(
  Schema.fromJsonString(OrchestrationV2ThreadShellJson),
);
const decodeThreadShellJsonEffect = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2ThreadShellJson),
);
const encodeProjectionJsonEffect = Schema.encodeEffect(
  Schema.fromJsonString(OrchestrationV2ThreadProjectionJson),
);
const decodeProjectionJsonEffect = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2ThreadProjectionJson),
);
const encodeDomainEventEffect = Schema.encodeEffect(OrchestrationV2DomainEventJson);
const decodeDomainEventEffect = Schema.decodeUnknownEffect(OrchestrationV2DomainEventJson);

const serializeThreadShell = (shell: OrchestrationV2ThreadShell) =>
  Effect.option(encodeThreadShellJsonEffect(shell)).pipe(
    Effect.map((opt) => (Option.isSome(opt) ? opt.value : encoded(shell))),
  );

const deserializeThreadShell = (raw: string) =>
  Effect.option(decodeThreadShellJsonEffect(raw)).pipe(
    Effect.map((opt) =>
      Option.isSome(opt) ? opt.value : fromJson<OrchestrationV2ThreadShell>(raw),
    ),
  );

const serializeThreadProjection = (projection: OrchestrationV2ThreadProjection) =>
  Effect.option(encodeProjectionJsonEffect(projection)).pipe(
    Effect.map((opt) => (Option.isSome(opt) ? opt.value : encoded(projection))),
  );

const deserializeThreadProjection = (raw: string) =>
  Effect.option(decodeProjectionJsonEffect(raw)).pipe(
    Effect.map((opt) =>
      Option.isSome(opt) ? opt.value : fromJson<OrchestrationV2ThreadProjection>(raw),
    ),
  );

const extractDomainEvent = (rawEvent: Record<string, unknown>) => {
  const candidate =
    typeof rawEvent.event === "object" && rawEvent.event !== null
      ? (rawEvent.event as Record<string, unknown>)
      : rawEvent;
  return Effect.option(decodeDomainEventEffect(candidate)).pipe(
    Effect.map((opt) => (Option.isSome(opt) ? opt.value : null)),
  );
};

const ensureStream = (runtime: NonNullable<ReturnType<typeof getActiveNatsRuntime>>) =>
  Effect.tryPromise({
    try: async () => {
      try {
        await runtime.jsm.streams.info(streamName);
      } catch {
        const config = {
          name: streamName,
          subjects: ["t3.orch.>"],
          retention: RetentionPolicy.Limits,
          storage: StorageType.File,
          max_age: 7 * 24 * 60 * 60 * 1_000_000_000,
          num_replicas: runtime.replicas,
        };
        try {
          await runtime.jsm.streams.add(config);
        } catch {
          await runtime.jsm.streams.add({ ...config, num_replicas: 1 });
        }
      }
    },
    catch: () =>
      new MeshReplicationError({ message: "Could not ensure the orchestration event stream." }),
  }).pipe(Effect.ignore);

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const events = yield* EventStore.OrchestrationEventStore;
  const threads = yield* ThreadManagement.ThreadManagementService;
  yield* Projects.ProjectService;
  const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;
  const changes = yield* PubSub.unbounded<MeshRemoteShellChange>();

  const saveShell = Effect.fn("MeshEventReplication.saveShell")(function* (
    origin: EnvironmentId,
    shell: OrchestrationV2ShellSnapshot,
  ) {
    const now = yield* Clock.currentTimeMillis;
    const current = yield* sql<{ readonly last_sequence: number }>`
      SELECT last_sequence FROM mesh_remote_cursors WHERE origin_environment_id = ${origin}
    `;
    if ((current[0]?.last_sequence ?? 0) > shell.snapshotSequence) return;
    yield* sql`DELETE FROM mesh_remote_project_shells WHERE origin_environment_id = ${origin}`;
    yield* sql`DELETE FROM mesh_remote_thread_shells WHERE origin_environment_id = ${origin}`;
    for (const project of shell.projects) {
      yield* sql`
        INSERT INTO mesh_remote_project_shells(origin_environment_id, project_id, shell_json, updated_at)
        VALUES (${origin}, ${project.id}, ${encoded(project)}, ${now})
        ON CONFLICT(origin_environment_id, project_id) DO UPDATE SET
          shell_json = excluded.shell_json, updated_at = excluded.updated_at
      `;
    }
    for (const [location, list] of [
      ["active", shell.threads],
      ["archive", shell.archivedThreads],
    ] as const) {
      for (const thread of list) {
        const shellJson = yield* serializeThreadShell(thread);
        yield* sql`
          INSERT INTO mesh_remote_thread_shells(origin_environment_id, thread_id, location, shell_json, updated_at)
          VALUES (${origin}, ${thread.id}, ${location}, ${shellJson}, ${now})
          ON CONFLICT(origin_environment_id, thread_id) DO UPDATE SET
            location = excluded.location, shell_json = excluded.shell_json, updated_at = excluded.updated_at
        `;
      }
    }
  });

  const readCachedShellSnapshot = Effect.fn("MeshEventReplication.readCachedShellSnapshot")(
    function* (origin: EnvironmentId) {
      const [projectRows, threadRows, cursorRows] = yield* Effect.all([
        sql<{
          readonly shell_json: string;
        }>`SELECT shell_json FROM mesh_remote_project_shells WHERE origin_environment_id = ${origin} ORDER BY project_id`,
        sql<{
          readonly location: string;
          readonly shell_json: string;
        }>`SELECT location, shell_json FROM mesh_remote_thread_shells WHERE origin_environment_id = ${origin} ORDER BY thread_id`,
        sql<{
          readonly last_sequence: number;
        }>`SELECT last_sequence FROM mesh_remote_cursors WHERE origin_environment_id = ${origin}`,
      ]);
      return {
        schemaVersion: 1,
        snapshotSequence: cursorRows[0]?.last_sequence ?? 0,
        projects: projectRows.map((row) => fromJson<OrchestrationProjectShell>(row.shell_json)),
        threads: yield* Effect.forEach(
          threadRows.filter((row) => row.location === "active"),
          (row) => deserializeThreadShell(row.shell_json),
        ),
        archivedThreads: yield* Effect.forEach(
          threadRows.filter((row) => row.location === "archive"),
          (row) => deserializeThreadShell(row.shell_json),
        ),
      } satisfies OrchestrationV2ShellSnapshot;
    },
  );

  const readAllCachedShellSnapshots = Effect.fn("MeshEventReplication.readAllCachedShellSnapshots")(
    function* (excludeEnvironmentIds: ReadonlyArray<EnvironmentId> = []) {
      const rows = yield* sql<{ readonly origin_environment_id: EnvironmentId }>`
        SELECT origin_environment_id FROM mesh_remote_cursors ORDER BY origin_environment_id
      `;
      return yield* Effect.forEach(
        rows.filter((row) => !excludeEnvironmentIds.includes(row.origin_environment_id)),
        (row) =>
          readCachedShellSnapshot(row.origin_environment_id).pipe(
            Effect.map((snapshot) => ({ environmentId: row.origin_environment_id, snapshot })),
          ),
        { concurrency: 8 },
      );
    },
  );

  const readCachedThreadProjection = Effect.fn("MeshEventReplication.readCachedThreadProjection")(
    function* (origin: EnvironmentId, threadId: string) {
      const rows = yield* sql<{
        readonly snapshot_sequence: number;
        readonly projection_json: string;
      }>`
        SELECT snapshot_sequence, projection_json FROM mesh_remote_thread_projections
        WHERE origin_environment_id = ${origin} AND thread_id = ${threadId}
      `;
      const baseSequence = rows[0]?.snapshot_sequence ?? 0;
      let projection =
        rows[0] === undefined ? null : yield* deserializeThreadProjection(rows[0].projection_json);
      const deltaRows = yield* sql<{
        readonly sequence: number;
        readonly payload_json: string;
      }>`
        SELECT sequence, payload_json
        FROM mesh_remote_events
        WHERE origin_environment_id = ${origin}
          AND thread_id = ${threadId}
          AND sequence > ${baseSequence}
        ORDER BY sequence ASC
      `;
      for (const row of deltaRows) {
        let parsed: Record<string, unknown>;
        try {
          parsed = JSON.parse(row.payload_json) as Record<string, unknown>;
        } catch {
          continue;
        }
        const domainEvent = yield* extractDomainEvent(parsed);
        if (domainEvent === null) continue;
        if (projection === null) {
          if (domainEvent.type === "thread.created") {
            projection = emptyProjection(domainEvent);
          }
          continue;
        }
        projection = applyToProjection(projection, domainEvent);
      }
      return projection;
    },
  );

  const ingestHomeQaDelta = Effect.fn("MeshEventReplication.ingestHomeQaDelta")(function* (
    rawDelta: unknown,
  ): Effect.fn.Return<HomeQaIngestResult, SqlError.SqlError> {
    const decoded = decodeHomeQaArchiveDelta(rawDelta);
    if (decoded === null) {
      return { accepted: false, reason: "invalid" };
    }
    const self = yield* identity.getEnvironmentId;
    if (decoded.threadRef.originEnvironmentId === self) {
      return { accepted: false, reason: "duplicate" };
    }
    const result = yield* ingestHomeQaDeltaInSql(sql, decoded);
    if (result.accepted) {
      yield* PubSub.publish(changes, {
        originEnvironmentId: decoded.threadRef.originEnvironmentId,
        sequence: decoded.sequence,
        aggregateKind: "thread",
        aggregateId: decoded.threadRef.logicalThreadId,
        eventType: decoded.kind,
      });
    }
    return result;
  });

  const readHomeQaThread = Effect.fn("MeshEventReplication.readHomeQaThread")(function* (input: {
    readonly clusterId?: string;
    readonly logicalThreadId: ThreadId;
    readonly includeDeleted?: boolean;
  }) {
    return yield* readHomeQaThreadInSql(sql, input);
  });

  const readHomeQaThreadByLegacyRef = Effect.fn("MeshEventReplication.readHomeQaThreadByLegacyRef")(
    function* (input: {
      readonly clusterId?: string;
      readonly originEnvironmentId: EnvironmentId;
      readonly originThreadId: ThreadId;
      readonly includeDeleted?: boolean;
    }) {
      return yield* readHomeQaThreadByLegacyRefInSql(sql, input);
    },
  );

  const listHomeQaThreads = Effect.fn("MeshEventReplication.listHomeQaThreads")(function* (input?: {
    readonly clusterId?: string;
    readonly includeDeleted?: boolean;
  }) {
    return yield* listHomeQaThreadsInSql(sql, input);
  });

  const getHomeQaOutboxState = Effect.fn("MeshEventReplication.getHomeQaOutboxState")(
    function* (): Effect.fn.Return<HomeQaOutboxState, SqlError.SqlError> {
      const self = yield* identity.getEnvironmentId;
      return yield* readHomeQaOutboxState(sql, self);
    },
  );

  const ingestEnvelope = Effect.fn("MeshEventReplication.ingestEnvelope")(function* (
    envelope: MeshRemoteEventEnvelope,
  ) {
    if (envelope.originEnvironmentId === (yield* identity.getEnvironmentId)) return;
    if (envelope.isBaseline === true) return;
    const extracted = extractHomeQaFromEvent({
      originEnvironmentId: envelope.originEnvironmentId,
      clusterId: resolveLocalClusterId(),
      sequence: envelope.sequence,
      rawEvent: envelope.event,
    });
    if (extracted.delta === null) return;
    yield* ingestHomeQaDelta(extracted.delta);
  });

  const hydratePeerSnapshot = Effect.fn("MeshEventReplication.hydratePeerSnapshot")(
    function* (input: {
      readonly originEnvironmentId: EnvironmentId;
      readonly snapshot: OrchestrationV2ShellSnapshot;
      readonly threadProjections?: ReadonlyArray<{
        readonly threadId: string;
        readonly snapshotSequence: number;
        readonly projection: OrchestrationV2ThreadProjection;
      }>;
    }) {
      const now = yield* Clock.currentTimeMillis;
      yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* saveShell(input.originEnvironmentId, input.snapshot);
          yield* Effect.forEach(
            input.threadProjections ?? [],
            ({ threadId, snapshotSequence, projection }) =>
              serializeThreadProjection(projection).pipe(
                Effect.flatMap(
                  (projJson) => sql`
                  INSERT INTO mesh_remote_thread_projections(origin_environment_id, thread_id, snapshot_sequence, projection_json, updated_at)
                  VALUES (${input.originEnvironmentId}, ${threadId}, ${snapshotSequence}, ${projJson}, ${now})
                  ON CONFLICT(origin_environment_id, thread_id) DO UPDATE SET
                    snapshot_sequence = excluded.snapshot_sequence, projection_json = excluded.projection_json, updated_at = excluded.updated_at
                  WHERE excluded.snapshot_sequence >= mesh_remote_thread_projections.snapshot_sequence
                `,
                ),
              ),
          );
          yield* sql`
          INSERT INTO mesh_remote_cursors(origin_environment_id, last_sequence, updated_at)
          VALUES (${input.originEnvironmentId}, ${input.snapshot.snapshotSequence}, ${now})
          ON CONFLICT(origin_environment_id) DO UPDATE SET
            last_sequence = MAX(last_sequence, excluded.last_sequence), updated_at = excluded.updated_at
        `;
        }),
      );
      for (const project of input.snapshot.projects) {
        yield* PubSub.publish(changes, {
          originEnvironmentId: input.originEnvironmentId,
          sequence: input.snapshot.snapshotSequence,
          aggregateKind: "project",
          aggregateId: project.id,
          eventType: "snapshot.hydrated",
        });
      }
      for (const thread of [...input.snapshot.threads, ...input.snapshot.archivedThreads]) {
        yield* PubSub.publish(changes, {
          originEnvironmentId: input.originEnvironmentId,
          sequence: input.snapshot.snapshotSequence,
          aggregateKind: "thread",
          aggregateId: thread.id,
          eventType: "snapshot.hydrated",
        });
      }
    },
  );

  const checkThreadIdle = (
    threadId: ThreadId,
    busyRunsByThread: Readonly<Record<string, ReadonlyArray<string>>>,
    override?: (threadId: ThreadId) => Effect.Effect<boolean>,
  ): Effect.Effect<boolean> => {
    if (override !== undefined) {
      return override(threadId);
    }
    if ((busyRunsByThread[threadId]?.length ?? 0) > 0) {
      return Effect.succeed(false);
    }
    if (typeof threads.getThreadProjection !== "function") {
      return Effect.succeed(true);
    }
    return threads.getThreadProjection(threadId).pipe(
      Effect.map((projection) => isThreadProjectionIdle(projection)),
      Effect.orElseSucceed(() => true),
    );
  };

  const publishPendingLocalEvents = Effect.fn("MeshEventReplication.publishPendingLocalEvents")(
    function* (options?: PublishPendingHomeQaOptions) {
      const self = yield* identity.getEnvironmentId;
      const clusterId = resolveLocalClusterId(options?.clusterId);
      const outbox = yield* readHomeQaOutboxState(sql, self);
      let scannedSequence = outbox.scannedSequence;
      let ackedSequence = outbox.ackedSequence;
      let pending = outbox.pending;
      let busyRunsByThread = { ...outbox.busyRunsByThread };

      const applicationHighWater = yield* events.latestApplicationSequence;
      const newlyExtracted: Array<HomeQaArchiveDelta> = [];

      while (scannedSequence < applicationHighWater) {
        const highWater = Math.min(applicationHighWater, scannedSequence + 500);
        const batch = yield* Stream.runCollect(
          events.readApplicationEvents({
            afterSequence: scannedSequence,
            throughSequence: highWater,
          }),
        );
        const batchStart = scannedSequence;
        for (const stored of batch) {
          const rawRecord = stored as unknown as Record<string, unknown>;
          const sequence = Number(rawRecord.sequence);
          const aggregateKind = rawRecord.aggregateKind === "project" ? "project" : "thread";
          const encodedDomainEvent =
            aggregateKind === "thread" &&
            typeof rawRecord.event === "object" &&
            rawRecord.event !== null
              ? yield* Effect.option(
                  encodeDomainEventEffect(rawRecord.event as unknown as OrchestrationV2DomainEvent),
                )
              : Option.none();
          const normalizedRaw: Record<string, unknown> = Option.isSome(encodedDomainEvent)
            ? {
                sequence,
                aggregateKind: "thread",
                aggregateId: encodedDomainEvent.value.threadId,
                eventId: encodedDomainEvent.value.id,
                occurredAt: encodedDomainEvent.value.occurredAt,
                event: encodedDomainEvent.value,
              }
            : rawRecord;
          const rawThreadId =
            typeof normalizedRaw.aggregateId === "string"
              ? (normalizedRaw.aggregateId as ThreadId)
              : undefined;
          const logicalThreadId =
            rawThreadId !== undefined ? options?.resolveLogicalThreadId?.(rawThreadId) : undefined;
          const extracted = extractHomeQaFromEvent({
            originEnvironmentId: self,
            clusterId,
            sequence,
            rawEvent: normalizedRaw,
            ...(logicalThreadId === undefined ? {} : { logicalThreadId }),
          });
          if (extracted.runBusyUpdate !== undefined) {
            busyRunsByThread = updateBusyRunsMap(busyRunsByThread, extracted.runBusyUpdate);
          }
          if (extracted.delta !== null) {
            newlyExtracted.push(extracted.delta);
          }
          if (Number.isFinite(sequence) && sequence > scannedSequence) {
            scannedSequence = sequence;
          }
        }
        if (scannedSequence === batchStart) break;
      }

      if (newlyExtracted.length > 0) {
        pending = coalescePendingHomeQaDeltas(pending, newlyExtracted);
      }

      yield* writeHomeQaOutboxState(sql, self, {
        scannedSequence,
        ackedSequence,
        pending,
        busyRunsByThread,
      });

      const resolvedTransport: HomeQaPublishTransport | null =
        options?.transport !== undefined
          ? options.transport
          : (() => {
              const runtime = getActiveNatsRuntime();
              if (runtime === null) return null;
              return {
                publish: (subject, payload, publishOptions) =>
                  Effect.tryPromise({
                    try: async () => {
                      await runtime.js.publish(subject, codec.encode(payload), {
                        msgID: publishOptions.msgID,
                      });
                    },
                    catch: () =>
                      new MeshReplicationError({
                        message: "Could not publish Home QA archive delta.",
                      }),
                  }),
              };
            })();

      const linkAllowed = options?.linkAllowed !== false;
      if (!linkAllowed || resolvedTransport === null) {
        return {
          published: 0,
          deferredBusy: 0,
          deferredOffline: pending.length,
          scannedSequence,
          ackedSequence,
        };
      }

      if (options?.transport === undefined) {
        const runtime = getActiveNatsRuntime();
        if (runtime !== null) {
          yield* ensureStream(runtime);
        }
      }

      const idleCache = new Map<string, boolean>();
      const remaining: Array<HomeQaArchiveDelta> = [];
      let published = 0;
      let deferredBusy = 0;
      let deferredOffline = 0;
      let transportFailed = false;

      for (const delta of pending) {
        if (transportFailed) {
          remaining.push(delta);
          deferredOffline += 1;
          continue;
        }
        const originThreadId = delta.threadRef.originThreadId;
        let idle = idleCache.get(originThreadId);
        if (idle === undefined) {
          idle = yield* checkThreadIdle(originThreadId, busyRunsByThread, options?.isThreadIdle);
          idleCache.set(originThreadId, idle);
        }
        if (!idle) {
          remaining.push(delta);
          deferredBusy += 1;
          continue;
        }
        const subject = buildHomeQaSubject(delta.threadRef);
        const wirePayload = serializeHomeQaArchiveDelta(delta);
        const sent = yield* resolvedTransport
          .publish(subject, wirePayload, { msgID: delta.deliveryId })
          .pipe(
            Effect.as(true),
            Effect.orElseSucceed(() => false),
          );
        if (!sent) {
          transportFailed = true;
          remaining.push(delta);
          deferredOffline += 1;
          continue;
        }
        published += 1;
      }

      if (remaining.length === 0) {
        ackedSequence = Math.max(ackedSequence, scannedSequence);
      } else {
        const earliestPending = Math.min(...remaining.map((delta) => delta.sequence));
        if (earliestPending > 0) {
          ackedSequence = Math.max(ackedSequence, earliestPending - 1);
        }
      }

      yield* writeHomeQaOutboxState(sql, self, {
        scannedSequence,
        ackedSequence,
        pending: remaining,
        busyRunsByThread,
      });

      return {
        published,
        deferredBusy,
        deferredOffline,
        scannedSequence,
        ackedSequence,
      };
    },
  );

  const runContext = yield* Effect.context<never>();
  const runFork = Effect.runForkWith(runContext);
  const runPromise = Effect.runPromiseWith(runContext);

  const consume = (runtime: NonNullable<ReturnType<typeof getActiveNatsRuntime>>) =>
    Effect.tryPromise({
      try: async (signal) => {
        const durable = `t3-orch-qa-${runtime.nodeId.replace(/[^a-zA-Z0-9_-]/g, "-")}`;
        try {
          await runtime.jsm.consumers.info(streamName, durable);
        } catch {
          await runtime.jsm.consumers.add(streamName, {
            durable_name: durable,
            ack_policy: AckPolicy.Explicit,
            deliver_policy: DeliverPolicy.All,
            filter_subject: `${HOME_QA_SUBJECT_PREFIX}.>`,
          });
        }
        const consumer = await runtime.js.consumers.get(streamName, durable);
        const messages = await consumer.consume();
        signal.addEventListener(
          "abort",
          () => {
            try {
              messages.stop();
            } catch {}
          },
          { once: true },
        );
        for await (const message of messages) {
          if (signal.aborted) break;
          const decoded = decodeJsonUnknown(codec.decode(message.data));
          if (decoded._tag === "None") {
            message.term();
            continue;
          }
          const qaDelta = decodeHomeQaArchiveDelta(decoded.value);
          if (qaDelta === null) {
            message.term();
            continue;
          }
          try {
            await runPromise(ingestHomeQaDelta(qaDelta));
            message.ack();
          } catch {
            message.nak();
          }
        }
      },
      catch: (err) =>
        new MeshReplicationError({
          message: `Could not consume orchestration events: ${err instanceof Error ? err.message : String(err)}`,
        }),
    }).pipe(
      Effect.tapError((error) =>
        Effect.logWarning("MeshEventReplication consumer warning; retrying", {
          message: error.message,
        }),
      ),
      Effect.retry(Schedule.spaced("5 seconds")),
      Effect.ignore,
    );

  const removeReadyListener = onNatsMeshReady((_ready) => {
    const runtime = getActiveNatsRuntime();
    if (runtime === null) return;
    runFork(
      ensureStream(runtime).pipe(
        Effect.andThen(
          Effect.all([publishPendingLocalEvents().pipe(Effect.ignore), consume(runtime)], {
            concurrency: 2,
            discard: true,
          }),
        ),
      ),
    );
  });
  yield* Effect.addFinalizer(() => Effect.sync(removeReadyListener));
  yield* events.streamApplicationEvents().pipe(
    Stream.runForEach(() => publishPendingLocalEvents().pipe(Effect.ignore)),
    Effect.forkScoped,
  );

  return {
    publishPendingLocalEvents,
    ingestEnvelope,
    ingestHomeQaDelta,
    readHomeQaThread,
    readHomeQaThreadByLegacyRef,
    listHomeQaThreads,
    getHomeQaOutboxState,
    hydratePeerSnapshot,
    readCachedShellSnapshot,
    readAllCachedShellSnapshots,
    readCachedThreadProjection,
    changes: Stream.fromPubSub(changes),
  };
});

export class MeshEventReplication extends Context.Service<
  MeshEventReplication,
  Effect.Success<typeof make>
>()("t3/mesh/MeshEventReplication") {}

export const layer = Layer.effect(MeshEventReplication, make);
