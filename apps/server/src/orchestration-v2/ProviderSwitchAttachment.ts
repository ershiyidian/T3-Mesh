import {
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
  type ChatFileAttachment,
  type OrchestrationV2ContextHandoff,
  type OrchestrationV2ThreadProjection,
  type RunId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import {
  createAttachmentId,
  createDeterministicAttachmentId,
  resolveAttachmentPath,
} from "../attachmentStore.ts";
import { visibleConversationItems } from "./ContextHandoffService.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";

export class ProviderSwitchAttachmentError extends Schema.TaggedError<ProviderSwitchAttachmentError>()(
  "ProviderSwitchAttachmentError",
  { message: Schema.String },
) {}

const readConversationText = Effect.fn("readConversationText")(function* (
  projectionStore: Pick<ProjectionStoreV2Shape, "getTurnStartHistory">,
  projection: Pick<OrchestrationV2ThreadProjection, "thread" | "runs" | "attempts">,
  runIds: ReadonlyArray<RunId>,
) {
  return visibleConversationItems(
    projection,
    yield* projectionStore.getTurnStartHistory(projection.thread.id, runIds),
  ).flatMap((item) => {
    if (item.type === "user_message" || item.type === "assistant_message") {
      return [
        {
          id: item.id,
          heading: item.type === "user_message" ? "User" : "Assistant",
          text: item.text,
          images:
            item.type === "user_message"
              ? item.attachments.filter((attachment) => attachment.type === "image")
              : [],
        },
      ];
    }
    if (item.type === "proposed_plan")
      return [{ id: item.id, heading: "Assistant plan", text: item.markdown, images: [] }];
    return [];
  });
});

export const readProviderSwitchAttachment = Effect.fn("readProviderSwitchAttachment")(function* (
  projectionStore: Pick<ProjectionStoreV2Shape, "getTurnStartHistory">,
  projection: Pick<OrchestrationV2ThreadProjection, "thread" | "runs" | "attempts">,
  handoffs: ReadonlyArray<OrchestrationV2ContextHandoff>,
  deliveredItemIds: ReadonlySet<string>,
) {
  if (handoffs.length === 0) return undefined;
  const runs = projection.runs.filter((run) =>
    handoffs.some(
      ({ coveredRunOrdinals: { from, to } }) => run.ordinal >= from && run.ordinal <= to,
    ),
  );
  if (runs.length === 0) return undefined;
  const items = (yield* readConversationText(
    projectionStore,
    projection,
    runs.map(({ id }) => id),
  )).filter(({ id }) => !deliveredItemIds.has(id));
  if (items.length === 0) return undefined;
  const text = [
    "# Conversation while this model source was away",
    ...items.map((item) => `## ${item.heading}\n\n${item.text}`),
  ].join("\n\n");
  if (Buffer.byteLength(text) > PROVIDER_SEND_TURN_MAX_FILE_BYTES) {
    return yield* new ProviderSwitchAttachmentError({
      message: "The conversation attachment exceeds the file size limit.",
    });
  }
  return {
    name: `conversation-${runs[0]!.ordinal}-${runs.at(-1)!.ordinal}.txt`,
    text,
    itemIds: items.map(({ id }) => id),
    images: items.flatMap(({ images }) => images),
  };
});

export const saveProviderContextAttachment = Effect.fn("saveProviderContextAttachment")(function* (
  fs: FileSystem.FileSystem,
  attachmentsDir: string,
  threadId: string,
  attachment: { readonly name: string; readonly text: string },
  stableKey?: string,
) {
  const id =
    stableKey === undefined
      ? createAttachmentId(threadId, ".txt")
      : createDeterministicAttachmentId(threadId, stableKey);
  if (id === null)
    return yield* new ProviderSwitchAttachmentError({ message: "Invalid attachment thread." });
  const file: ChatFileAttachment = {
    type: "file",
    id: stableKey === undefined ? id : `${id}-txt`,
    name: attachment.name,
    mimeType: "text/plain",
    sizeBytes: Buffer.byteLength(attachment.text),
  };
  const filePath = resolveAttachmentPath({ attachmentsDir, attachment: file });
  if (filePath === null)
    return yield* new ProviderSwitchAttachmentError({
      message: "Invalid conversation attachment path.",
    });
  yield* fs.makeDirectory(attachmentsDir, { recursive: true });
  yield* fs.writeFileString(filePath, attachment.text);
  return file;
});
