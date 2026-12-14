import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import {
  buildDeliveryId,
  coalescePendingHomeQaDeltas,
  decodeHomeQaArchiveDelta,
  deriveLegacyLogicalThreadId,
  extractHomeQaFromEvent,
  ingestHomeQaDelta,
  listHomeQaThreads,
  readHomeQaThread,
  readHomeQaThreadByLegacyRef,
  resolveClusterThreadRef,
  serializeHomeQaArchiveDelta,
  type HomeQaArchiveDelta,
} from "./MeshHomeQaArchive.ts";

it.layer(SqlitePersistence.layerMemory)("MeshHomeQaArchive", (it) => {
  it.effect(
    "isolates same raw threadId from different origin nodes under deterministic cluster logical identities",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const clusterId = "cluster-alpha";
        const envA = EnvironmentId.make("env-node-a");
        const envB = EnvironmentId.make("env-node-b");
        const sharedRawThreadId = ThreadId.make("thread:shared");

        const refA = resolveClusterThreadRef({
          clusterId,
          originEnvironmentId: envA,
          originThreadId: sharedRawThreadId,
        });
        const refB = resolveClusterThreadRef({
          clusterId,
          originEnvironmentId: envB,
          originThreadId: sharedRawThreadId,
        });

        assert.strictEqual(
          refA.logicalThreadId,
          deriveLegacyLogicalThreadId(envA, sharedRawThreadId),
        );
        assert.strictEqual(
          refB.logicalThreadId,
          deriveLegacyLogicalThreadId(envB, sharedRawThreadId),
        );
        assert.notStrictEqual(refA.logicalThreadId, refB.logicalThreadId);

        yield* ingestHomeQaDelta(sql, {
          schemaVersion: 1,
          deliveryId: buildDeliveryId(refA, "thread.upsert", 1),
          kind: "thread.upsert",
          threadRef: refA,
          sequence: 1,
          revision: 1,
          occurredAt: "2026-12-14T10:00:00.000Z",
          title: "Node A Thread",
        });
        yield* ingestHomeQaDelta(sql, {
          schemaVersion: 1,
          deliveryId: buildDeliveryId(refB, "thread.upsert", 1),
          kind: "thread.upsert",
          threadRef: refB,
          sequence: 1,
          revision: 1,
          occurredAt: "2026-12-14T10:00:01.000Z",
          title: "Node B Thread",
        });

        const readA = yield* readHomeQaThreadByLegacyRef(sql, {
          clusterId,
          originEnvironmentId: envA,
          originThreadId: sharedRawThreadId,
        });
        const readB = yield* readHomeQaThreadByLegacyRef(sql, {
          clusterId,
          originEnvironmentId: envB,
          originThreadId: sharedRawThreadId,
        });

        assert.isNotNull(readA);
        assert.isNotNull(readB);
        assert.strictEqual(readA!.title, "Node A Thread");
        assert.strictEqual(readB!.title, "Node B Thread");
        assert.strictEqual(readA!.threadRef.logicalThreadId, refA.logicalThreadId);
        assert.strictEqual(readB!.threadRef.logicalThreadId, refB.logicalThreadId);
      }),
  );

  it.effect(
    "whitelists only committed user input and final assistant replies and strips attachments, tools, and raw fields",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const clusterId = "cluster-whitelist";
        const originEnvironmentId = EnvironmentId.make("env-laptop");
        const threadId = ThreadId.make("thread:whitelist-1");

        const userMarker = "QA_USER_MARKER_9101";
        const replyMarker = "QA_FINAL_REPLY_MARKER_9102";
        const imageBinaryMarker = "IMG_BINARY_BASE64_MARKER_9103";
        const toolOutputMarker = "CMD_TOOL_OUTPUT_MARKER_9104";
        const streamingDraftMarker = "STREAMING_DRAFT_MARKER_9105";
        const rawPayloadMarker = "RAW_INJECTED_PAYLOAD_MARKER_9106";

        const userExtracted = extractHomeQaFromEvent({
          originEnvironmentId,
          clusterId,
          sequence: 10,
          rawEvent: {
            aggregateKind: "thread",
            aggregateId: threadId,
            event: {
              type: "message.updated",
              threadId,
              occurredAt: "2026-12-14T10:01:00.000Z",
              payload: {
                id: "msg-user-1",
                threadId,
                role: "user",
                text: userMarker,
                attachments: [
                  {
                    type: "image",
                    name: "shot.png",
                    dataUrl: `data:image/png;base64,${imageBinaryMarker}`,
                  },
                ],
                context: { raw: rawPayloadMarker },
                streaming: false,
                createdAt: "2026-12-14T10:01:00.000Z",
                updatedAt: "2026-12-14T10:01:00.000Z",
              },
            },
          },
        });
        assert.isNotNull(userExtracted.delta);
        const userWire = serializeHomeQaArchiveDelta(userExtracted.delta!);
        assert.include(userWire, userMarker);
        assert.notInclude(userWire, imageBinaryMarker);
        assert.notInclude(userWire, rawPayloadMarker);

        const toolExtracted = extractHomeQaFromEvent({
          originEnvironmentId,
          clusterId,
          sequence: 11,
          rawEvent: {
            aggregateKind: "thread",
            aggregateId: threadId,
            event: {
              type: "turn-item.updated",
              threadId,
              occurredAt: "2026-12-14T10:01:01.000Z",
              payload: {
                id: "item-cmd-1",
                type: "command_execution",
                status: "completed",
                command: "cat secret.bin",
                output: toolOutputMarker,
              },
            },
          },
        });
        assert.isNull(toolExtracted.delta);

        const streamingExtracted = extractHomeQaFromEvent({
          originEnvironmentId,
          clusterId,
          sequence: 12,
          rawEvent: {
            aggregateKind: "thread",
            aggregateId: threadId,
            event: {
              type: "turn-item.updated",
              threadId,
              occurredAt: "2026-12-14T10:01:02.000Z",
              payload: {
                id: "item-asst-1",
                type: "assistant_message",
                messageId: "msg-asst-1",
                status: "running",
                streaming: true,
                text: streamingDraftMarker,
              },
            },
          },
        });
        assert.isNull(streamingExtracted.delta);

        const finalExtracted = extractHomeQaFromEvent({
          originEnvironmentId,
          clusterId,
          sequence: 13,
          rawEvent: {
            aggregateKind: "thread",
            aggregateId: threadId,
            event: {
              type: "turn-item.updated",
              threadId,
              occurredAt: "2026-12-14T10:01:03.000Z",
              payload: {
                id: "item-asst-1",
                type: "assistant_message",
                messageId: "msg-asst-1",
                status: "completed",
                streaming: false,
                text: replyMarker,
                attachments: [{ type: "image", dataUrl: imageBinaryMarker }],
                raw: rawPayloadMarker,
              },
            },
          },
        });
        assert.isNotNull(finalExtracted.delta);

        const pollutedIncoming = {
          ...finalExtracted.delta!,
          attachments: [{ dataUrl: imageBinaryMarker }],
          toolOutput: toolOutputMarker,
          raw: rawPayloadMarker,
          message: {
            ...finalExtracted.delta!.message!,
            attachments: [{ dataUrl: imageBinaryMarker }],
            raw: rawPayloadMarker,
          },
        };
        const decoded = decodeHomeQaArchiveDelta(pollutedIncoming);
        assert.isNotNull(decoded);
        assert.notInclude(JSON.stringify(decoded), imageBinaryMarker);
        assert.notInclude(JSON.stringify(decoded), toolOutputMarker);
        assert.notInclude(JSON.stringify(decoded), rawPayloadMarker);

        yield* ingestHomeQaDelta(sql, userExtracted.delta!);
        yield* ingestHomeQaDelta(sql, pollutedIncoming);

        const persistedRows = yield* sql<{ readonly value_text: string }>`
          SELECT value_text FROM mesh_replication_state WHERE key LIKE 'qa-archive:thread:%'
        `;
        const allPersisted = persistedRows.map((row) => row.value_text).join("\n");
        assert.include(allPersisted, userMarker);
        assert.include(allPersisted, replyMarker);
        assert.notInclude(allPersisted, imageBinaryMarker);
        assert.notInclude(allPersisted, toolOutputMarker);
        assert.notInclude(allPersisted, streamingDraftMarker);
        assert.notInclude(allPersisted, rawPayloadMarker);
      }),
  );

  it.effect(
    "handles edits, message deletes, thread deletes, duplicate deliveries, and stale out-of-order redeliveries",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const clusterId = "cluster-mutations";
        const ref = resolveClusterThreadRef({
          clusterId,
          logicalThreadId: ThreadId.make("logical:thread-mutations"),
          originEnvironmentId: EnvironmentId.make("env-s1"),
          originThreadId: ThreadId.make("thread:orig-1"),
        });

        const msg1Id = MessageId.make("msg-1");
        const msg2Id = MessageId.make("msg-2");

        const initialUpsert: HomeQaArchiveDelta = {
          schemaVersion: 1,
          deliveryId: buildDeliveryId(ref, "message.upsert", 5, msg1Id),
          kind: "message.upsert",
          threadRef: ref,
          sequence: 5,
          revision: 5,
          occurredAt: "2026-12-14T10:05:00.000Z",
          title: "Initial Title",
          message: {
            messageId: msg1Id,
            role: "user",
            text: "Original question",
            createdAt: "2026-12-14T10:05:00.000Z",
            updatedAt: "2026-12-14T10:05:00.000Z",
            terminalStatus: null,
            editedAt: null,
            deletedAt: null,
            revision: 5,
          },
        };

        const first = yield* ingestHomeQaDelta(sql, initialUpsert);
        const dup = yield* ingestHomeQaDelta(sql, initialUpsert);
        assert.deepStrictEqual(first, { accepted: true, reason: "applied" });
        assert.deepStrictEqual(dup, { accepted: false, reason: "duplicate" });

        const editedUpsert: HomeQaArchiveDelta = {
          schemaVersion: 1,
          deliveryId: buildDeliveryId(ref, "message.upsert", 8, msg1Id),
          kind: "message.upsert",
          threadRef: ref,
          sequence: 8,
          revision: 8,
          occurredAt: "2026-12-14T10:06:00.000Z",
          message: {
            messageId: msg1Id,
            role: "user",
            text: "Edited question",
            createdAt: "2026-12-14T10:06:00.000Z",
            updatedAt: "2026-12-14T10:06:00.000Z",
            terminalStatus: null,
            editedAt: "2026-12-14T10:06:00.000Z",
            deletedAt: null,
            revision: 8,
          },
        };
        const editRes = yield* ingestHomeQaDelta(sql, editedUpsert);
        assert.deepStrictEqual(editRes, { accepted: true, reason: "applied" });

        const staleRes = yield* ingestHomeQaDelta(sql, initialUpsert);
        assert.deepStrictEqual(staleRes, { accepted: false, reason: "stale" });

        const afterEdit = yield* readHomeQaThread(sql, {
          clusterId,
          logicalThreadId: ref.logicalThreadId,
        });
        assert.isNotNull(afterEdit);
        assert.strictEqual(afterEdit!.messages.length, 1);
        assert.strictEqual(afterEdit!.messages[0]?.text, "Edited question");
        assert.strictEqual(afterEdit!.messages[0]?.createdAt, "2026-12-14T10:05:00.000Z");
        assert.strictEqual(afterEdit!.messages[0]?.editedAt, "2026-12-14T10:06:00.000Z");

        const outOfOrderDelete: HomeQaArchiveDelta = {
          schemaVersion: 1,
          deliveryId: buildDeliveryId(ref, "message.delete", 12, msg2Id),
          kind: "message.delete",
          threadRef: ref,
          sequence: 12,
          revision: 12,
          occurredAt: "2026-12-14T10:07:00.000Z",
          deletedMessageId: msg2Id,
          deletedAt: "2026-12-14T10:07:00.000Z",
        };
        const del2 = yield* ingestHomeQaDelta(sql, outOfOrderDelete);
        const dupDel2 = yield* ingestHomeQaDelta(sql, outOfOrderDelete);
        assert.deepStrictEqual(del2, { accepted: true, reason: "applied" });
        assert.deepStrictEqual(dupDel2, { accepted: false, reason: "duplicate" });

        const lateUpsertMsg2: HomeQaArchiveDelta = {
          schemaVersion: 1,
          deliveryId: buildDeliveryId(ref, "message.upsert", 10, msg2Id),
          kind: "message.upsert",
          threadRef: ref,
          sequence: 10,
          revision: 10,
          occurredAt: "2026-12-14T10:06:30.000Z",
          message: {
            messageId: msg2Id,
            role: "assistant",
            text: "Should never resurrect",
            createdAt: "2026-12-14T10:06:30.000Z",
            updatedAt: "2026-12-14T10:06:30.000Z",
            terminalStatus: "completed",
            editedAt: null,
            deletedAt: null,
            revision: 10,
          },
        };
        const lateRes = yield* ingestHomeQaDelta(sql, lateUpsertMsg2);
        assert.deepStrictEqual(lateRes, { accepted: false, reason: "stale" });

        const afterMsgDelete = yield* readHomeQaThread(sql, {
          clusterId,
          logicalThreadId: ref.logicalThreadId,
        });
        assert.strictEqual(afterMsgDelete!.messages.length, 1);
        assert.strictEqual(afterMsgDelete!.messages[0]?.messageId, msg1Id);

        const threadDelete: HomeQaArchiveDelta = {
          schemaVersion: 1,
          deliveryId: buildDeliveryId(ref, "thread.delete", 20),
          kind: "thread.delete",
          threadRef: ref,
          sequence: 20,
          revision: 20,
          occurredAt: "2026-12-14T10:08:00.000Z",
          deletedAt: "2026-12-14T10:08:00.000Z",
        };
        const tDel = yield* ingestHomeQaDelta(sql, threadDelete);
        assert.deepStrictEqual(tDel, { accepted: true, reason: "applied" });

        const resurrectAttempt = yield* ingestHomeQaDelta(sql, editedUpsert);
        assert.deepStrictEqual(resurrectAttempt, { accepted: false, reason: "stale" });

        const visibleAfterDelete = yield* readHomeQaThread(sql, {
          clusterId,
          logicalThreadId: ref.logicalThreadId,
        });
        assert.isNull(visibleAfterDelete);

        const listed = yield* listHomeQaThreads(sql, { clusterId });
        assert.strictEqual(listed.length, 0);

        const coalesced = coalescePendingHomeQaDeltas(
          [initialUpsert, editedUpsert],
          [threadDelete],
        );
        assert.strictEqual(coalesced.length, 1);
        assert.strictEqual(coalesced[0]?.kind, "thread.delete");
      }),
  );
});
