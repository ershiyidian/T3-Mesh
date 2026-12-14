// @effect-diagnostics nodeBuiltinImport:off
import * as NodeZlib from "node:zlib";
import {
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as EventStore from "../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as Projects from "../project/ProjectService.ts";
import * as MeshEventReplication from "./MeshEventReplication.ts";
import { HOME_QA_SUBJECT_PREFIX, deriveLegacyLogicalThreadId } from "./MeshHomeQaArchive.ts";

const environmentId = EnvironmentId.make("mesh-replication-test-local");
const baseLayer = EventStore.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory));
const layer = MeshEventReplication.layer.pipe(
  Layer.provideMerge(
    Layer.mergeAll(
      baseLayer,
      Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
        getEnvironmentId: Effect.succeed(environmentId),
      }),
      Layer.succeed(ThreadManagement.ThreadManagementService, {} as never),
      Layer.succeed(Projects.ProjectService, {} as never),
    ),
  ),
);

it.layer(layer)("MeshEventReplication", (it) => {
  it.effect(
    "preserves required offline shell/projection readers and never auto-clears historical rows",
    () =>
      Effect.gen(function* () {
        const replication = yield* MeshEventReplication.MeshEventReplication;
        const sql = yield* SqlClient.SqlClient;
        const originEnvironmentId = EnvironmentId.make("mesh-replication-test-peer");
        const threadId = ThreadId.make("thread:historical-1");
        const projectId = ProjectId.make("project:historical-1");
        const providerInstanceId = ProviderInstanceId.make("codex-default");

        const shell = {
          schemaVersion: 1,
          snapshotSequence: 4,
          projects: [],
          threads: [{ id: threadId }],
          archivedThreads: [],
        } as never;

        const historicalProjection = {
          thread: {
            id: threadId,
            projectId,
            title: "Historical Replicated Thread",
            providerInstanceId,
            modelSelection: { instanceId: providerInstanceId, model: "gpt-5.4" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: "main",
            worktreePath: null,
            activeProviderThreadId: null,
            pullRequests: [],
            lineage: {
              parentThreadId: null,
              relationshipToParent: null,
              rootThreadId: threadId,
            },
            forkedFrom: null,
            createdBy: "user",
            creationSource: "web",
            createdAt: DateTime.makeUnsafe("2026-12-02T01:00:00.000Z"),
            updatedAt: DateTime.makeUnsafe("2026-12-02T01:00:00.000Z"),
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            snoozedUntil: null,
            snoozedAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
          messages: [],
          providerThreads: [],
          runs: [],
          attempts: [],
          nodes: [],
          subagents: [],
          providerSessions: [],
          providerTurns: [],
          turnItems: [],
          visibleTurnItems: [],
          requests: [],
          plans: [],
          checkpoints: [],
          checkpointScopes: [],
          rollbackRequests: [],
          handoffs: [],
          transfers: [],
          backgroundTasks: [],
        } as never;

        yield* replication.hydratePeerSnapshot({
          originEnvironmentId,
          snapshot: shell,
          threadProjections: [
            {
              threadId,
              snapshotSequence: 4,
              projection: historicalProjection,
            },
          ],
        });

        const rawLegacyProj = JSON.stringify({
          thread: { id: threadId, title: "Should Not Overwrite From Legacy Envelope" },
          turnItems: [{ type: "command_execution", output: "LEGACY_RAW_TOOL_MARKER" }],
        });
        const gzipped = NodeZlib.gzipSync(Buffer.from(rawLegacyProj, "utf8")).toString("base64");

        yield* replication.ingestEnvelope({
          originEnvironmentId,
          sequence: 99,
          isBaseline: true,
          event: {
            aggregateKind: "thread",
            aggregateId: threadId,
            eventId: "baseline:legacy:99",
            type: "thread.baseline",
          },
          threadProjectionGzip: gzipped,
          snapshotSequence: 99,
        });

        const [cachedShell, allCached, cachedProj, rawEventCount] = yield* Effect.all([
          replication.readCachedShellSnapshot(originEnvironmentId),
          replication.readAllCachedShellSnapshots([environmentId]),
          replication.readCachedThreadProjection(originEnvironmentId, threadId),
          sql<{
            readonly count: number;
          }>`SELECT COUNT(*) AS count FROM mesh_remote_events WHERE origin_environment_id = ${originEnvironmentId}`,
        ]);

        assert.strictEqual(cachedShell.threads[0]?.id, threadId);
        assert.isTrue(allCached.some((entry) => entry.environmentId === originEnvironmentId));
        assert.isNotNull(cachedProj);
        assert.strictEqual(cachedProj!.thread.title, "Historical Replicated Thread");
        assert.deepStrictEqual(rawEventCount, [{ count: 0 }]);
      }),
  );

  it.effect(
    "publishes only whitelisted Q&A deltas when idle, coalesces while busy, backfills after offline, and blocks tools/images/raw",
    () =>
      Effect.gen(function* () {
        const replication = yield* MeshEventReplication.MeshEventReplication;
        const eventStore = yield* EventStore.OrchestrationEventStore;
        const clusterId = "cluster-b4-e2e";
        const projectId = ProjectId.make("project:b4-e2e");
        const threadId = ThreadId.make("thread:b4-e2e");
        const runId = RunId.make("run:b4-e2e-1");
        const providerInstanceId = ProviderInstanceId.make("codex-default");
        const userMessageId = MessageId.make("msg:b4-user-1");
        const assistantMessageId = MessageId.make("msg:b4-assistant-1");

        const userOriginalMarker = "QA_USER_ORIGINAL_5501";
        const userEditedMarker = "QA_USER_EDITED_5502";
        const finalReplyMarker = "QA_FINAL_REPLY_5503";
        const oversizedToolMarker = `TOOL_OUTPUT_5504_${"X".repeat(8192)}`;
        const binaryImageMarker = "PNG_BINARY_ATTACHMENT_5505";
        const streamingPartialMarker = "STREAMING_PARTIAL_5506";

        const t0 = DateTime.makeUnsafe("2026-12-14T11:00:00.000Z");
        const t1 = DateTime.makeUnsafe("2026-12-14T11:00:01.000Z");
        const t2 = DateTime.makeUnsafe("2026-12-14T11:00:02.000Z");
        const t3 = DateTime.makeUnsafe("2026-12-14T11:00:03.000Z");
        const t4 = DateTime.makeUnsafe("2026-12-14T11:00:04.000Z");
        const t5 = DateTime.makeUnsafe("2026-12-14T11:00:05.000Z");

        yield* eventStore.appendAgentEvents({
          events: [
            {
              id: EventId.make("evt:b4:1"),
              threadId,
              type: "thread.created",
              providerInstanceId,
              occurredAt: t0,
              payload: {
                id: threadId,
                projectId,
                title: "B4 QA Archive Thread",
                providerInstanceId,
                modelSelection: { instanceId: providerInstanceId, model: "gpt-5.4" },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: "main",
                worktreePath: null,
                activeProviderThreadId: null,
                pullRequests: [],
                lineage: {
                  parentThreadId: null,
                  relationshipToParent: null,
                  rootThreadId: threadId,
                },
                forkedFrom: null,
                createdBy: "user",
                creationSource: "web",
                createdAt: t0,
                updatedAt: t0,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                snoozedUntil: null,
                snoozedAt: null,
                lastVisitedAt: null,
                deletedAt: null,
              },
            } as never,
            {
              id: EventId.make("evt:b4:2"),
              threadId,
              runId,
              type: "run.created",
              providerInstanceId,
              occurredAt: t1,
              payload: {
                id: runId,
                threadId,
                ordinal: 1,
                providerInstanceId,
                modelSelection: { instanceId: providerInstanceId, model: "gpt-5.4" },
                providerThreadId: null,
                userMessageId,
                rootNodeId: null,
                activeAttemptId: null,
                status: "running",
                queueHeld: false,
                requestedAt: t1,
                startedAt: t1,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              },
            } as never,
            {
              id: EventId.make("evt:b4:3"),
              threadId,
              runId,
              type: "message.updated",
              providerInstanceId,
              occurredAt: t1,
              payload: {
                id: userMessageId,
                threadId,
                runId,
                nodeId: null,
                role: "user",
                text: userOriginalMarker,
                attachments: [
                  {
                    type: "image",
                    id: "att-1",
                    name: "screen.png",
                    mimeType: "image/png",
                    sizeBytes: 4096,
                    dataUrl: `data:image/png;base64,${binaryImageMarker}`,
                  },
                ],
                streaming: false,
                createdBy: "user",
                creationSource: "web",
                createdAt: t1,
                updatedAt: t1,
              },
            } as never,
            {
              id: EventId.make("evt:b4:4"),
              threadId,
              runId,
              type: "turn-item.updated",
              providerInstanceId,
              occurredAt: t2,
              payload: {
                id: TurnItemId.make("item:cmd-1"),
                threadId,
                runId,
                nodeId: null,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                status: "completed",
                title: "bash",
                startedAt: t2,
                completedAt: t2,
                updatedAt: t2,
                type: "command_execution",
                input: "cat dump.log",
                output: oversizedToolMarker,
                exitCode: 0,
              },
            } as never,
            {
              id: EventId.make("evt:b4:5"),
              threadId,
              runId,
              type: "turn-item.updated",
              providerInstanceId,
              occurredAt: t2,
              payload: {
                id: TurnItemId.make("item:asst-1"),
                threadId,
                runId,
                nodeId: null,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 2,
                status: "running",
                title: null,
                startedAt: t2,
                completedAt: null,
                updatedAt: t2,
                type: "assistant_message",
                messageId: assistantMessageId,
                text: streamingPartialMarker,
                streaming: true,
              },
            } as never,
            {
              id: EventId.make("evt:b4:6"),
              threadId,
              runId,
              type: "message.updated",
              providerInstanceId,
              occurredAt: t3,
              payload: {
                id: userMessageId,
                threadId,
                runId,
                nodeId: null,
                role: "user",
                text: userEditedMarker,
                attachments: [],
                streaming: false,
                createdBy: "user",
                creationSource: "web",
                createdAt: t1,
                updatedAt: t3,
              },
            } as never,
          ],
        });

        const publishedFrames: Array<{
          readonly subject: string;
          readonly payload: string;
          readonly msgID: string;
        }> = [];

        const transport: MeshEventReplication.HomeQaPublishTransport = {
          publish: (subject, payload, opts) =>
            Effect.sync(() => {
              publishedFrames.push({ subject, payload, msgID: opts.msgID });
            }),
        };

        const whileBusy = yield* replication.publishPendingLocalEvents({
          clusterId,
          transport,
          linkAllowed: true,
        });
        assert.strictEqual(whileBusy.published, 0);
        assert.isAbove(whileBusy.deferredBusy, 0);
        assert.strictEqual(publishedFrames.length, 0);

        const busyOutbox = yield* replication.getHomeQaOutboxState();
        const userPending = busyOutbox.pending.filter(
          (d) => d.kind === "message.upsert" && d.message?.messageId === userMessageId,
        );
        assert.strictEqual(userPending.length, 1);
        assert.strictEqual(userPending[0]?.message?.text, userEditedMarker);

        yield* eventStore.appendAgentEvents({
          events: [
            {
              id: EventId.make("evt:b4:7"),
              threadId,
              runId,
              type: "turn-item.updated",
              providerInstanceId,
              occurredAt: t4,
              payload: {
                id: TurnItemId.make("item:asst-1"),
                threadId,
                runId,
                nodeId: null,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 2,
                status: "completed",
                title: null,
                startedAt: t2,
                completedAt: t4,
                updatedAt: t4,
                type: "assistant_message",
                messageId: assistantMessageId,
                text: finalReplyMarker,
                streaming: false,
              },
            } as never,
            {
              id: EventId.make("evt:b4:8"),
              threadId,
              runId,
              type: "run.updated",
              providerInstanceId,
              occurredAt: t5,
              payload: {
                id: runId,
                threadId,
                ordinal: 1,
                providerInstanceId,
                modelSelection: { instanceId: providerInstanceId, model: "gpt-5.4" },
                providerThreadId: null,
                userMessageId,
                status: "completed",
                queueHeld: false,
                rootNodeId: null,
                activeAttemptId: null,
                requestedAt: t1,
                startedAt: t1,
                completedAt: t5,
                checkpointId: null,
                contextHandoffId: null,
              },
            } as never,
          ],
        });

        const whileOffline = yield* replication.publishPendingLocalEvents({
          clusterId,
          transport,
          linkAllowed: false,
        });
        assert.strictEqual(whileOffline.published, 0);
        assert.isAbove(whileOffline.deferredOffline, 0);
        assert.strictEqual(publishedFrames.length, 0);

        let failCount = 0;
        const flakyTransport: MeshEventReplication.HomeQaPublishTransport = {
          publish: (subject, payload, opts) =>
            Effect.suspend(() => {
              failCount += 1;
              if (failCount === 2) {
                return Effect.fail(
                  new MeshEventReplication.MeshReplicationError({
                    message: "link dropped mid-flush",
                  }),
                );
              }
              publishedFrames.push({ subject, payload, msgID: opts.msgID });
              return Effect.void;
            }),
        };

        const partialFlush = yield* replication.publishPendingLocalEvents({
          clusterId,
          transport: flakyTransport,
          linkAllowed: true,
        });
        assert.strictEqual(partialFlush.published, 1);
        assert.isAbove(partialFlush.deferredOffline, 0);
        assert.isBelow(partialFlush.ackedSequence, partialFlush.scannedSequence);

        const resumedFlush = yield* replication.publishPendingLocalEvents({
          clusterId,
          transport,
          linkAllowed: true,
        });
        assert.isAbove(resumedFlush.published, 0);
        assert.strictEqual(resumedFlush.deferredOffline, 0);
        assert.strictEqual(resumedFlush.deferredBusy, 0);
        assert.strictEqual(resumedFlush.ackedSequence, resumedFlush.scannedSequence);

        const expectedLogicalId = deriveLegacyLogicalThreadId(environmentId, threadId);
        assert.isAbove(publishedFrames.length, 0);
        for (const frame of publishedFrames) {
          assert.isTrue(frame.subject.startsWith(`${HOME_QA_SUBJECT_PREFIX}.`));
          assert.include(frame.payload, expectedLogicalId);
          assert.notInclude(frame.payload, oversizedToolMarker);
          assert.notInclude(frame.payload, binaryImageMarker);
          assert.notInclude(frame.payload, streamingPartialMarker);
          assert.notInclude(frame.payload, "threadProjection");
          assert.notInclude(frame.payload, "attachments");
        }
        const joinedWire = publishedFrames.map((f) => f.payload).join("\n");
        assert.include(joinedWire, userEditedMarker);
        assert.include(joinedWire, finalReplyMarker);
        assert.notInclude(joinedWire, userOriginalMarker);
      }),
  );

  it.effect(
    "ingests narrowed remote QA deltas idempotently while blocking raw tool and image envelopes on consumer side",
    () =>
      Effect.gen(function* () {
        const replication = yield* MeshEventReplication.MeshEventReplication;
        const sql = yield* SqlClient.SqlClient;
        const remoteEnv = EnvironmentId.make("mesh-remote-laptop");
        const threadId = ThreadId.make("thread:consumer-narrow");
        const msgUserId = MessageId.make("msg:consumer-user-1");
        const msgAsstId = MessageId.make("msg:consumer-asst-1");

        yield* replication.ingestEnvelope({
          originEnvironmentId: remoteEnv,
          sequence: 20,
          event: {
            aggregateKind: "thread",
            aggregateId: threadId,
            event: {
              type: "thread.created",
              threadId,
              occurredAt: "2026-12-14T12:00:00.000Z",
              payload: { id: threadId, title: "Narrowed Consumer Thread" },
            },
          },
        });
        yield* replication.ingestEnvelope({
          originEnvironmentId: remoteEnv,
          sequence: 21,
          event: {
            aggregateKind: "thread",
            aggregateId: threadId,
            event: {
              type: "message.updated",
              threadId,
              occurredAt: "2026-12-14T12:00:01.000Z",
              payload: {
                id: msgUserId,
                threadId,
                role: "user",
                text: "CONSUMER_QA_USER_7701",
                attachments: [{ type: "image", dataUrl: "CONSUMER_IMG_7702" }],
                streaming: false,
                createdAt: "2026-12-14T12:00:01.000Z",
                updatedAt: "2026-12-14T12:00:01.000Z",
              },
            },
          },
        });
        yield* replication.ingestEnvelope({
          originEnvironmentId: remoteEnv,
          sequence: 22,
          event: {
            aggregateKind: "thread",
            aggregateId: threadId,
            event: {
              type: "turn-item.updated",
              threadId,
              occurredAt: "2026-12-14T12:00:02.000Z",
              payload: {
                id: "item:cmd-7703",
                type: "command_execution",
                status: "completed",
                output: "CONSUMER_TOOL_7703",
              },
            },
          },
        });
        yield* replication.ingestEnvelope({
          originEnvironmentId: remoteEnv,
          sequence: 23,
          event: {
            aggregateKind: "thread",
            aggregateId: threadId,
            event: {
              type: "turn-item.updated",
              threadId,
              occurredAt: "2026-12-14T12:00:03.000Z",
              payload: {
                id: "item:asst-7704",
                type: "assistant_message",
                messageId: msgAsstId,
                status: "completed",
                streaming: false,
                text: "CONSUMER_QA_REPLY_7704",
              },
            },
          },
        });

        const archived = yield* replication.readHomeQaThreadByLegacyRef({
          originEnvironmentId: remoteEnv,
          originThreadId: threadId,
        });
        assert.isNotNull(archived);
        assert.strictEqual(archived!.title, "Narrowed Consumer Thread");
        assert.strictEqual(archived!.messages.length, 2);
        assert.strictEqual(archived!.messages[0]?.text, "CONSUMER_QA_USER_7701");
        assert.strictEqual(archived!.messages[1]?.text, "CONSUMER_QA_REPLY_7704");

        const rawRows = yield* sql<{
          readonly count: number;
        }>`SELECT COUNT(*) AS count FROM mesh_remote_events WHERE origin_environment_id = ${remoteEnv}`;
        assert.deepStrictEqual(rawRows, [{ count: 0 }]);

        const persistedState = yield* sql<{ readonly value_text: string }>`
          SELECT value_text FROM mesh_replication_state WHERE key LIKE 'qa-archive:thread:%'
        `;
        const serialized = persistedState.map((r) => r.value_text).join("\n");
        assert.include(serialized, "CONSUMER_QA_USER_7701");
        assert.include(serialized, "CONSUMER_QA_REPLY_7704");
        assert.notInclude(serialized, "CONSUMER_IMG_7702");
        assert.notInclude(serialized, "CONSUMER_TOOL_7703");
      }),
  );
});
