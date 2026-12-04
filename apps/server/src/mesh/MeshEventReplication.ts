// @effect-diagnostics nodeBuiltinImport:off globalJsonInEffect:off tryCatchInEffectGen:off
import * as NodeZlib from "node:zlib";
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
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { AckPolicy, DeliverPolicy, RetentionPolicy, StorageType, StringCodec } from "nats";
import { getActiveNatsRuntime, onNatsMeshReady } from "./NatsMeshPlane.ts";
import * as EventStore from "../persistence/OrchestrationEventStore.ts";
import {
  applyToProjection,
  emptyProjection,
  threadShellFromProjection,
} from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as Projects from "../project/ProjectService.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";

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

const codec = StringCodec();
const streamName = "T3_ORCH_EVENTS";
const GZIP_PROJECTION_THRESHOLD_BYTES = 192 * 1024;
const MAX_ENVELOPE_PROJECTION_GZIP_BYTES = 700 * 1024;

function sanitizeSubjectSegment(raw: string): string {
  const cleaned = raw.replace(/[^a-zA-Z0-9:_%-]/g, "_");
  return cleaned.length > 0 ? cleaned.slice(0, 180) : "root";
}

class MeshReplicationError extends Schema.TaggedError<MeshReplicationError>()(
  "MeshReplicationError",
  { message: Schema.String },
) {}
const encoded = (value: unknown) => JSON.stringify(value);
const fromJson = <A>(value: string): A => JSON.parse(value) as A;
const sequenceKey = (environmentId: string) => `published:${environmentId}`;
const decodeRemoteEnvelope = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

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

const serializeEnvelopeWire = Effect.fnUntraced(function* (envelope: MeshRemoteEventEnvelope) {
  const wire: Record<string, unknown> = {
    originEnvironmentId: envelope.originEnvironmentId,
    sequence: envelope.sequence,
    event: envelope.event,
  };
  if (envelope.isBaseline === true) {
    wire.isBaseline = true;
  }
  if (envelope.projectShell !== undefined) {
    wire.projectShell = envelope.projectShell;
  }
  if (envelope.threadShell !== undefined) {
    wire.threadShell = JSON.parse(yield* serializeThreadShell(envelope.threadShell));
  }
  if (envelope.threadLocation !== undefined) {
    wire.threadLocation = envelope.threadLocation;
  }
  if (envelope.threadProjection !== undefined) {
    const projJson = yield* serializeThreadProjection(envelope.threadProjection);
    if (Buffer.byteLength(projJson, "utf8") >= GZIP_PROJECTION_THRESHOLD_BYTES) {
      const compressed = NodeZlib.gzipSync(Buffer.from(projJson, "utf8"));
      if (compressed.byteLength <= MAX_ENVELOPE_PROJECTION_GZIP_BYTES) {
        wire.threadProjectionGzip = compressed.toString("base64");
      }
    } else {
      wire.threadProjection = JSON.parse(projJson);
    }
  }
  if (envelope.snapshotSequence !== undefined) {
    wire.snapshotSequence = envelope.snapshotSequence;
  }
  return JSON.stringify(wire);
});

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
  const projects = yield* Projects.ProjectService;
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

  const ingestEnvelope = Effect.fn("MeshEventReplication.ingestEnvelope")(function* (
    envelope: MeshRemoteEventEnvelope,
  ) {
    if (envelope.originEnvironmentId === (yield* identity.getEnvironmentId)) return;
    const event = envelope.event;
    const eventData =
      typeof event.event === "object" && event.event !== null
        ? (event.event as Record<string, unknown>)
        : event;
    const aggregateKind = event.aggregateKind === "project" ? "project" : "thread";
    const aggregateId = String(
      event.aggregateId ?? eventData.aggregateId ?? eventData.threadId ?? "",
    );
    const eventType = String(eventData.type ?? "unknown");
    const eventId = String(
      event.eventId ??
        eventData.eventId ??
        eventData.id ??
        `${envelope.originEnvironmentId}:${envelope.sequence}`,
    );
    const occurredAt = String(
      event.occurredAt ?? eventData.occurredAt ?? "1970-01-01T00:00:00.000Z",
    );
    const isBaselineEnvelope =
      envelope.isBaseline === true ||
      eventId.startsWith("baseline:") ||
      eventType === "thread.baseline";
    const threadId = aggregateKind === "thread" ? aggregateId : null;
    const accepted = yield* sql.withTransaction(
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        const cursor = yield* sql<{ readonly last_sequence: number }>`
          SELECT last_sequence FROM mesh_remote_cursors WHERE origin_environment_id = ${envelope.originEnvironmentId}
        `;
        const currentLastSeq = cursor[0]?.last_sequence ?? 0;
        if (!isBaselineEnvelope && envelope.sequence <= currentLastSeq) return false;
        if (!isBaselineEnvelope) {
          yield* sql`
            INSERT INTO mesh_remote_events(origin_environment_id, sequence, thread_id, aggregate_kind, event_id, event_type, occurred_at, payload_json)
            VALUES (${envelope.originEnvironmentId}, ${envelope.sequence}, ${threadId}, ${aggregateKind}, ${eventId}, ${eventType}, ${occurredAt}, ${encoded(envelope.event)})
            ON CONFLICT(origin_environment_id, sequence) DO NOTHING
          `;
        }
        yield* sql`
          INSERT INTO mesh_remote_cursors(origin_environment_id, last_sequence, updated_at)
          VALUES (${envelope.originEnvironmentId}, ${envelope.sequence}, ${now})
          ON CONFLICT(origin_environment_id) DO UPDATE SET
            last_sequence = MAX(mesh_remote_cursors.last_sequence, excluded.last_sequence),
            updated_at = excluded.updated_at
        `;
        if (envelope.projectShell !== undefined) {
          yield* sql`
            INSERT INTO mesh_remote_project_shells(origin_environment_id, project_id, shell_json, updated_at)
            VALUES (${envelope.originEnvironmentId}, ${envelope.projectShell.id}, ${encoded(envelope.projectShell)}, ${now})
            ON CONFLICT(origin_environment_id, project_id) DO UPDATE SET shell_json = excluded.shell_json, updated_at = excluded.updated_at
          `;
        }
        if (envelope.threadShell !== undefined) {
          const normalizedShell =
            typeof (envelope.threadShell as unknown) === "string"
              ? yield* deserializeThreadShell(envelope.threadShell as unknown as string)
              : yield* deserializeThreadShell(yield* serializeThreadShell(envelope.threadShell));
          const shellJson = yield* serializeThreadShell(normalizedShell);
          yield* sql`
            INSERT INTO mesh_remote_thread_shells(origin_environment_id, thread_id, location, shell_json, updated_at)
            VALUES (${envelope.originEnvironmentId}, ${normalizedShell.id}, ${envelope.threadLocation ?? "active"}, ${shellJson}, ${now})
            ON CONFLICT(origin_environment_id, thread_id) DO UPDATE SET location = excluded.location, shell_json = excluded.shell_json, updated_at = excluded.updated_at
          `;
        }
        let resolvedProjectionRaw: string | null = null;
        if (typeof envelope.threadProjectionGzip === "string" && envelope.threadProjectionGzip.length > 0) {
          try {
            resolvedProjectionRaw = NodeZlib.gunzipSync(
              Buffer.from(envelope.threadProjectionGzip, "base64"),
            ).toString("utf8");
          } catch {
            resolvedProjectionRaw = null;
          }
        } else if (envelope.threadProjection !== undefined) {
          resolvedProjectionRaw =
            typeof (envelope.threadProjection as unknown) === "string"
              ? (envelope.threadProjection as unknown as string)
              : yield* serializeThreadProjection(envelope.threadProjection);
        }
        if (resolvedProjectionRaw !== null) {
          const normalizedProjection = yield* deserializeThreadProjection(resolvedProjectionRaw);
          const projJson = yield* serializeThreadProjection(normalizedProjection);
          yield* sql`
            INSERT INTO mesh_remote_thread_projections(origin_environment_id, thread_id, snapshot_sequence, projection_json, updated_at)
            VALUES (${envelope.originEnvironmentId}, ${normalizedProjection.thread.id}, ${envelope.snapshotSequence ?? envelope.sequence}, ${projJson}, ${now})
            ON CONFLICT(origin_environment_id, thread_id) DO UPDATE SET
              snapshot_sequence = excluded.snapshot_sequence, projection_json = excluded.projection_json, updated_at = excluded.updated_at
            WHERE excluded.snapshot_sequence >= mesh_remote_thread_projections.snapshot_sequence
          `;
        } else if (envelope.threadShell === undefined && aggregateKind === "thread") {
          // If a pure domain-event delta arrived without an explicit threadShell, derive an updated shell from folded projection when available.
          const domainEvent = yield* extractDomainEvent(event);
          if (domainEvent !== null) {
            const existingRows = yield* sql<{
              readonly snapshot_sequence: number;
              readonly projection_json: string;
            }>`
              SELECT snapshot_sequence, projection_json
              FROM mesh_remote_thread_projections
              WHERE origin_environment_id = ${envelope.originEnvironmentId} AND thread_id = ${aggregateId}
            `;
            let baseProj =
              existingRows[0] === undefined
                ? domainEvent.type === "thread.created"
                  ? emptyProjection(domainEvent)
                  : null
                : yield* deserializeThreadProjection(existingRows[0].projection_json);
            if (baseProj !== null) {
              const deltaRows = yield* sql<{ readonly payload_json: string }>`
                SELECT payload_json FROM mesh_remote_events
                WHERE origin_environment_id = ${envelope.originEnvironmentId}
                  AND thread_id = ${aggregateId}
                  AND sequence > ${existingRows[0]?.snapshot_sequence ?? 0}
                ORDER BY sequence ASC
              `;
              for (const dRow of deltaRows) {
                const ev = yield* extractDomainEvent(
                  fromJson<Record<string, unknown>>(dRow.payload_json),
                );
                if (ev !== null) {
                  baseProj =
                    ev.type === "thread.created" && existingRows[0] === undefined
                      ? emptyProjection(ev)
                      : applyToProjection(baseProj, ev);
                }
              }
              const derivedShell = threadShellFromProjection(baseProj);
              const derivedLocation = derivedShell.archivedAt === null ? "active" : "archive";
              const derivedShellJson = yield* serializeThreadShell(derivedShell);
              yield* sql`
                INSERT INTO mesh_remote_thread_shells(origin_environment_id, thread_id, location, shell_json, updated_at)
                VALUES (${envelope.originEnvironmentId}, ${derivedShell.id}, ${derivedLocation}, ${derivedShellJson}, ${now})
                ON CONFLICT(origin_environment_id, thread_id) DO UPDATE SET location = excluded.location, shell_json = excluded.shell_json, updated_at = excluded.updated_at
              `;
            }
          }
        }
        if (aggregateKind === "thread" && ["thread.deleted", "thread.delete"].includes(eventType)) {
          yield* sql`DELETE FROM mesh_remote_thread_shells WHERE origin_environment_id = ${envelope.originEnvironmentId} AND thread_id = ${aggregateId}`;
          yield* sql`DELETE FROM mesh_remote_thread_projections WHERE origin_environment_id = ${envelope.originEnvironmentId} AND thread_id = ${aggregateId}`;
        }
        if (
          aggregateKind === "project" &&
          ["project.deleted", "project.delete"].includes(eventType)
        ) {
          yield* sql`DELETE FROM mesh_remote_project_shells WHERE origin_environment_id = ${envelope.originEnvironmentId} AND project_id = ${aggregateId}`;
        }
        return true;
      }),
    );
    if (accepted) {
      const change: MeshRemoteShellChange = {
        originEnvironmentId: envelope.originEnvironmentId,
        sequence: envelope.sequence,
        aggregateKind,
        aggregateId,
        eventType,
      };
      yield* PubSub.publish(changes, change);
    }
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

  const publishPendingLocalEvents = Effect.fn("MeshEventReplication.publishPendingLocalEvents")(
    function* () {
      const runtime = getActiveNatsRuntime();
      if (runtime === null) return;
      const self = yield* identity.getEnvironmentId;
      yield* ensureStream(runtime);
      const state = yield* sql<{
        readonly value_text: string;
      }>`SELECT value_text FROM mesh_replication_state WHERE key = ${sequenceKey(self)}`;
      let cursor = Number(state[0]?.value_text ?? 0);
      const applicationHighWater = yield* events.latestApplicationSequence;
      const prunedThrough = yield* events.prunedThroughSequence.pipe(Effect.orElseSucceed(() => 0));

      // When booting for the first time (cursor === 0) or after event-store pruning, publish a clean
      // baseline of all current projects + thread shells + active projections, then stream live deltas.
      if (cursor === 0 || (applicationHighWater > 0 && cursor < prunedThrough)) {
        const [projectList, threadSnapshot] = yield* Effect.all([
          projects.listShells().pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<OrchestrationProjectShell>)),
          threads.getShellSnapshot().pipe(
            Effect.orElseSucceed(() => ({
              snapshotSequence: applicationHighWater,
              threads: [] as ReadonlyArray<OrchestrationV2ThreadShell>,
              archivedThreads: [] as ReadonlyArray<OrchestrationV2ThreadShell>,
            })),
          ),
        ]);
        for (const proj of projectList) {
          const env: MeshRemoteEventEnvelope = {
            originEnvironmentId: self,
            sequence: applicationHighWater,
            isBaseline: true,
            event: {
              aggregateKind: "project",
              aggregateId: proj.id,
              eventId: `baseline:${self}:project:${proj.id}:${applicationHighWater}`,
              type: "project.created",
              occurredAt: proj.updatedAt,
            },
            projectShell: proj,
          };
          const wireProj = yield* serializeEnvelopeWire(env);
          const projSubj = `t3.orch.${sanitizeSubjectSegment(self)}.project.${sanitizeSubjectSegment(proj.id)}`;
          yield* Effect.tryPromise({
            try: () =>
              runtime.js.publish(projSubj, codec.encode(wireProj), {
                msgID: `baseline:${self}:project:${proj.id}:${applicationHighWater}`,
              }),
            catch: () => new MeshReplicationError({ message: "Could not publish baseline project." }),
          }).pipe(Effect.ignore);
        }
        for (const [loc, list] of [
          ["active", threadSnapshot.threads],
          ["archive", threadSnapshot.archivedThreads],
        ] as const) {
          for (const th of list) {
            const projOpt =
              yield* threads.getThreadProjection(th.id).pipe(Effect.option);
            const env: MeshRemoteEventEnvelope = {
              originEnvironmentId: self,
              sequence: applicationHighWater,
              isBaseline: true,
              event: {
                aggregateKind: "thread",
                aggregateId: th.id,
                eventId: `baseline:${self}:thread:${th.id}:${applicationHighWater}`,
                type: "thread.baseline",
              },
              threadShell: th,
              threadLocation: loc,
              ...(Option.isSome(projOpt)
                ? { threadProjection: projOpt.value, snapshotSequence: applicationHighWater }
                : {}),
            };
            const wireThread = yield* serializeEnvelopeWire(env);
            const threadSubj = `t3.orch.${sanitizeSubjectSegment(self)}.thread.${sanitizeSubjectSegment(th.id)}`;
            yield* Effect.tryPromise({
              try: () =>
                runtime.js.publish(threadSubj, codec.encode(wireThread), {
                  msgID: `baseline:${self}:thread:${th.id}:${applicationHighWater}`,
                }),
              catch: () => new MeshReplicationError({ message: "Could not publish baseline thread." }),
            }).pipe(Effect.ignore);
          }
        }
        cursor = applicationHighWater;
        const now = yield* Clock.currentTimeMillis;
        yield* sql`
          INSERT INTO mesh_replication_state(key, value_text, updated_at)
          VALUES (${sequenceKey(self)}, ${String(Math.max(1, cursor))}, ${now})
          ON CONFLICT(key) DO UPDATE SET value_text = excluded.value_text, updated_at = excluded.updated_at
        `;
      }

      while (cursor < applicationHighWater) {
        const highWater = Math.min(applicationHighWater, cursor + 500);
        const batch = yield* Stream.runCollect(
          events.readApplicationEvents({ afterSequence: cursor, throughSequence: highWater }),
        );
        const batchStart = cursor;
        for (const stored of batch) {
          const event = stored as unknown as Record<string, unknown>;
          const aggregateKind = event.aggregateKind === "project" ? "project" : "thread";
          const eventData =
            aggregateKind === "thread" && typeof event.event === "object" && event.event !== null
              ? (event.event as Record<string, unknown>)
              : event;
          const encodedDomainEvent =
            aggregateKind === "thread" && typeof event.event === "object" && event.event !== null
              ? yield* Effect.option(
                  encodeDomainEventEffect(event.event as unknown as OrchestrationV2DomainEvent),
                )
              : Option.none();
          const wireEventRecord: Record<string, unknown> =
            Option.isSome(encodedDomainEvent)
              ? {
                  sequence: Number(event.sequence),
                  commandId: event.commandId ?? null,
                  aggregateKind: "thread",
                  aggregateId: encodedDomainEvent.value.threadId,
                  eventId: encodedDomainEvent.value.id,
                  occurredAt: encodedDomainEvent.value.occurredAt,
                  event: encodedDomainEvent.value,
                }
              : (event as Record<string, unknown>);
          const aggregateId = String(
            event.aggregateId ?? eventData.aggregateId ?? eventData.threadId ?? "",
          );
          let projectShell: OrchestrationProjectShell | undefined;
          let threadShell: OrchestrationV2ThreadShell | undefined;
          let threadProjection: OrchestrationV2ThreadProjection | undefined;
          let threadLocation: "active" | "archive" | undefined;
          if (aggregateKind === "project") {
            const result = yield* projects.getShell(aggregateId as never);
            if (result._tag === "Some") projectShell = result.value;
          } else {
            const foundThreadShell = yield* threads.getThreadShell(aggregateId as never);
            if (foundThreadShell !== null) {
              threadShell = foundThreadShell;
              threadLocation = threadShell.archivedAt === null ? "active" : "archive";
              if (
                [
                  "thread.created",
                  "thread.archived",
                  "thread.unarchived",
                  "thread.settled",
                  "thread.deleted",
                  "run.completed",
                  "run.failed",
                  "run.interrupted",
                  "run.cancelled",
                  "checkpoint.captured",
                ].includes(String(eventData.type))
              ) {
                const projOpt = yield* threads
                  .getThreadProjection(aggregateId as never)
                  .pipe(Effect.option);
                if (Option.isSome(projOpt)) threadProjection = projOpt.value;
              }
            }
          }
          const envelope: MeshRemoteEventEnvelope = {
            originEnvironmentId: self,
            sequence: Number(event.sequence),
            event: wireEventRecord,
            ...(projectShell === undefined ? {} : { projectShell }),
            ...(threadShell === undefined ? {} : { threadShell }),
            ...(threadLocation === undefined ? {} : { threadLocation }),
            ...(threadProjection === undefined
              ? {}
              : { threadProjection, snapshotSequence: Number(event.sequence) }),
          };
          const subject = `t3.orch.${sanitizeSubjectSegment(self)}.${aggregateKind}.${sanitizeSubjectSegment(aggregateId)}`;
          const wirePayload = yield* serializeEnvelopeWire(envelope);
          yield* Effect.tryPromise({
            try: () =>
              runtime.js.publish(subject, codec.encode(wirePayload), {
                msgID: `${self}:${event.sequence}`,
              }),
            catch: () =>
              new MeshReplicationError({ message: "Could not publish an orchestration event." }),
          });
          cursor = Number(event.sequence);
          const now = yield* Clock.currentTimeMillis;
          yield* sql`
          INSERT INTO mesh_replication_state(key, value_text, updated_at)
          VALUES (${sequenceKey(self)}, ${String(cursor)}, ${now})
          ON CONFLICT(key) DO UPDATE SET value_text = excluded.value_text, updated_at = excluded.updated_at
        `;
        }
        if (cursor === batchStart) break;
      }
    },
  );

  const runContext = yield* Effect.context<never>();
  const runFork = Effect.runForkWith(runContext);
  const runPromise = Effect.runPromiseWith(runContext);
  const consume = (runtime: NonNullable<ReturnType<typeof getActiveNatsRuntime>>) =>
    Effect.tryPromise({
      try: async (signal) => {
        const durable = `t3-orch-${runtime.nodeId.replace(/[^a-zA-Z0-9_-]/g, "-")}`;
        try {
          await runtime.jsm.consumers.info(streamName, durable);
        } catch {
          await runtime.jsm.consumers.add(streamName, {
            durable_name: durable,
            ack_policy: AckPolicy.Explicit,
            deliver_policy: DeliverPolicy.All,
            filter_subject: "t3.orch.>",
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
          const decoded = decodeRemoteEnvelope(codec.decode(message.data));
          if (
            decoded._tag === "None" ||
            typeof decoded.value !== "object" ||
            decoded.value === null
          ) {
            message.term();
            continue;
          }
          try {
            await runPromise(ingestEnvelope(decoded.value as MeshRemoteEventEnvelope));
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
