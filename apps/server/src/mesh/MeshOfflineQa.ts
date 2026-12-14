import type { MeshEventReplication } from "./MeshEventReplication.ts";
import {
  EnvironmentId,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  TurnItemId,
  type OrchestrationProjectShell,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2ProjectedTurnItem,
  type OrchestrationV2ShellSnapshot,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
  type OrchestrationV2TurnItem,
  type OrchestrationV2TurnItemStatus,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import {
  resolveLocalClusterId,
  type HomeQaMessageRecord,
  type HomeQaTerminalStatus,
  type HomeQaThreadRecord,
} from "./MeshHomeQaArchive.ts";

export const OFFLINE_QA_ARCHIVE_SOURCE = "home-qa-archive";
export const OFFLINE_QA_PROJECT_ID_PREFIX = "offline-qa-archive:";
export const OFFLINE_QA_PROVIDER_INSTANCE_ID = ProviderInstanceId.make("offline-qa-archive");
export const OFFLINE_QA_READ_ONLY_HEADERS = {
  "x-t3-mesh-offline-source": OFFLINE_QA_ARCHIVE_SOURCE,
  "x-t3-mesh-read-only": "1",
} as const;

export type HomeQaArchiveReader = Partial<
  Pick<
    MeshEventReplication["Service"],
    "readHomeQaThread" | "readHomeQaThreadByLegacyRef" | "listHomeQaThreads"
  >
>;

function parseUtc(iso: string): DateTime.Utc {
  const parsed = DateTime.make(iso);
  return Option.isSome(parsed) ? parsed.value : DateTime.makeUnsafe(0);
}

function normalizedTitle(raw: string): string {
  const trimmed = raw.trim();
  return trimmed.length > 0 ? trimmed : "Untitled thread";
}

function turnItemStatusFromTerminal(status: HomeQaTerminalStatus): OrchestrationV2TurnItemStatus {
  if (status === "failed" || status === "cancelled" || status === "interrupted") {
    return status;
  }
  return "completed";
}

export function offlineQaProjectId(originEnvironmentId: EnvironmentId): ProjectId {
  return ProjectId.make(`${OFFLINE_QA_PROJECT_ID_PREFIX}${originEnvironmentId}`);
}

export function offlineQaProjectShell(
  originEnvironmentId: EnvironmentId,
  threads: ReadonlyArray<HomeQaThreadRecord>,
  originLabel?: string,
): OrchestrationProjectShell {
  const label = originLabel?.trim();
  const title =
    label && label.length > 0
      ? `${label} (Offline QA Archive)`
      : `${originEnvironmentId} (Offline QA Archive)`;
  let createdAt = "1970-01-01T00:00:00.000Z";
  let updatedAt = "1970-01-01T00:00:00.000Z";
  for (const thread of threads) {
    if (createdAt === "1970-01-01T00:00:00.000Z" || thread.createdAt < createdAt) {
      createdAt = thread.createdAt;
    }
    if (thread.updatedAt > updatedAt) {
      updatedAt = thread.updatedAt;
    }
  }
  return {
    id: offlineQaProjectId(originEnvironmentId),
    title,
    workspaceRoot: `offline-qa://${originEnvironmentId}`,
    defaultModelSelection: null,
    scripts: [],
    createdAt,
    updatedAt,
  };
}

export function isHomeQaRecordOwnedByOrigin(
  record: HomeQaThreadRecord,
  originEnvironmentId: EnvironmentId,
  clusterId: string,
): boolean {
  return (
    record.deletedAt === null &&
    record.threadRef.clusterId === clusterId &&
    record.threadRef.originEnvironmentId === originEnvironmentId
  );
}

export const listOriginHomeQaThreads = Effect.fn("MeshOfflineQa.listOriginHomeQaThreads")(
  function* (
    reader: HomeQaArchiveReader,
    input: {
      readonly originEnvironmentId: EnvironmentId;
      readonly clusterId?: string;
    },
  ): Effect.fn.Return<ReadonlyArray<HomeQaThreadRecord>> {
    if (typeof reader.listHomeQaThreads !== "function") {
      return [];
    }
    const clusterId = resolveLocalClusterId(input.clusterId);
    const records = yield* reader
      .listHomeQaThreads({ clusterId, includeDeleted: false })
      .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<HomeQaThreadRecord>));
    return records.filter((record) =>
      isHomeQaRecordOwnedByOrigin(record, input.originEnvironmentId, clusterId),
    );
  },
);

export const listHomeQaOriginEnvironments = Effect.fn("MeshOfflineQa.listHomeQaOriginEnvironments")(
  function* (
    reader: HomeQaArchiveReader,
    input?: {
      readonly clusterId?: string;
      readonly excludeEnvironmentIds?: ReadonlyArray<EnvironmentId>;
    },
  ): Effect.fn.Return<ReadonlyArray<EnvironmentId>> {
    if (typeof reader.listHomeQaThreads !== "function") {
      return [];
    }
    const clusterId = resolveLocalClusterId(input?.clusterId);
    const excluded = new Set<string>(input?.excludeEnvironmentIds ?? []);
    const records = yield* reader
      .listHomeQaThreads({ clusterId, includeDeleted: false })
      .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<HomeQaThreadRecord>));
    const origins = new Set<EnvironmentId>();
    for (const record of records) {
      if (record.deletedAt !== null || record.threadRef.clusterId !== clusterId) {
        continue;
      }
      if (!excluded.has(record.threadRef.originEnvironmentId)) {
        origins.add(record.threadRef.originEnvironmentId);
      }
    }
    return [...origins].sort((a, b) => a.localeCompare(b));
  },
);

export const readOriginHomeQaThread = Effect.fn("MeshOfflineQa.readOriginHomeQaThread")(function* (
  reader: HomeQaArchiveReader,
  input: {
    readonly originEnvironmentId: EnvironmentId;
    readonly threadId: string;
    readonly clusterId?: string;
  },
): Effect.fn.Return<HomeQaThreadRecord | null> {
  const clusterId = resolveLocalClusterId(input.clusterId);
  const targetThreadId = ThreadId.make(input.threadId);
  if (typeof reader.readHomeQaThreadByLegacyRef === "function") {
    const byLegacy = yield* reader
      .readHomeQaThreadByLegacyRef({
        clusterId,
        originEnvironmentId: input.originEnvironmentId,
        originThreadId: targetThreadId,
        includeDeleted: false,
      })
      .pipe(Effect.orElseSucceed(() => null));
    if (
      byLegacy !== null &&
      isHomeQaRecordOwnedByOrigin(byLegacy, input.originEnvironmentId, clusterId)
    ) {
      return byLegacy;
    }
  }
  if (typeof reader.readHomeQaThread === "function") {
    const byLogical = yield* reader
      .readHomeQaThread({
        clusterId,
        logicalThreadId: targetThreadId,
        includeDeleted: false,
      })
      .pipe(Effect.orElseSucceed(() => null));
    if (
      byLogical !== null &&
      isHomeQaRecordOwnedByOrigin(byLogical, input.originEnvironmentId, clusterId)
    ) {
      return byLogical;
    }
  }
  return null;
});

function toConversationMessage(
  threadId: ThreadId,
  message: HomeQaMessageRecord,
): OrchestrationV2ConversationMessage {
  return {
    createdBy: message.role === "user" ? "user" : "agent",
    creationSource: "server",
    id: message.messageId,
    threadId,
    runId: null,
    nodeId: null,
    role: message.role,
    text: message.text,
    attachments: [],
    streaming: false,
    createdAt: parseUtc(message.createdAt),
    updatedAt: parseUtc(message.updatedAt),
  };
}

function toTurnItem(
  threadId: ThreadId,
  message: HomeQaMessageRecord,
  ordinal: number,
): OrchestrationV2TurnItem {
  const createdAt = parseUtc(message.createdAt);
  const updatedAt = parseUtc(message.updatedAt);
  const id = TurnItemId.make(`qa-archive:${message.messageId}`);
  if (message.role === "user") {
    return {
      id,
      threadId,
      runId: null,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal,
      status: "completed",
      title: null,
      startedAt: createdAt,
      completedAt: updatedAt,
      updatedAt,
      createdBy: "user",
      creationSource: "server",
      type: "user_message",
      messageId: message.messageId,
      inputIntent: "turn_start",
      text: message.text,
      attachments: [],
    };
  }
  return {
    id,
    threadId,
    runId: null,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal,
    status: turnItemStatusFromTerminal(message.terminalStatus),
    title: null,
    startedAt: createdAt,
    completedAt: updatedAt,
    updatedAt,
    type: "assistant_message",
    messageId: message.messageId,
    text: message.text,
    streaming: false,
  };
}

export function homeQaRecordToThreadProjection(
  record: HomeQaThreadRecord,
  options?: { readonly projectId?: ProjectId },
): OrchestrationV2ThreadProjection {
  const threadId = record.threadRef.originThreadId;
  const projectId = options?.projectId ?? offlineQaProjectId(record.threadRef.originEnvironmentId);
  const createdAt = parseUtc(record.createdAt);
  const updatedAt = parseUtc(record.updatedAt);
  const archivedAt = record.archivedAt === null ? null : parseUtc(record.archivedAt);
  const activeMessages = record.messages.filter((message) => message.deletedAt === null);
  const messages = activeMessages.map((message) => toConversationMessage(threadId, message));
  const turnItems = activeMessages.map((message, index) => toTurnItem(threadId, message, index));
  const visibleTurnItems: Array<OrchestrationV2ProjectedTurnItem> = turnItems.map(
    (item, position) => ({
      position,
      visibility: "local",
      sourceThreadId: threadId,
      sourceItemId: item.id,
      item,
    }),
  );
  return {
    thread: {
      createdBy: "system",
      creationSource: "server",
      id: threadId,
      projectId,
      title: normalizedTitle(record.title),
      providerInstanceId: OFFLINE_QA_PROVIDER_INSTANCE_ID,
      modelSelection: {
        instanceId: OFFLINE_QA_PROVIDER_INSTANCE_ID,
        model: OFFLINE_QA_ARCHIVE_SOURCE,
      },
      runtimeMode: "approval-required",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: {
        parentThreadId: null,
        relationshipToParent: null,
        rootThreadId: threadId,
      },
      forkedFrom: null,
      createdAt,
      updatedAt,
      archivedAt,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    },
    runs: [],
    attempts: [],
    nodes: [],
    subagents: [],
    providerSessions: [],
    providerThreads: [],
    providerTurns: [],
    runtimeRequests: [],
    messages,
    plans: [],
    turnItems,
    checkpointScopes: [],
    checkpoints: [],
    contextHandoffs: [],
    contextTransfers: [],
    visibleTurnItems,
    updatedAt,
  };
}

export function homeQaRecordToThreadShell(
  record: HomeQaThreadRecord,
  projectId?: ProjectId,
): OrchestrationV2ThreadShell {
  const threadId = record.threadRef.originThreadId;
  const resolvedProjectId = projectId ?? offlineQaProjectId(record.threadRef.originEnvironmentId);
  const createdAt = parseUtc(record.createdAt);
  const updatedAt = parseUtc(record.updatedAt);
  const archivedAt = record.archivedAt === null ? null : parseUtc(record.archivedAt);
  const activeMessages = record.messages.filter((message) => message.deletedAt === null);
  const latestUserMessage = [...activeMessages].reverse().find((m) => m.role === "user") ?? null;
  return {
    createdBy: "system",
    creationSource: "server",
    id: threadId,
    projectId: resolvedProjectId,
    title: normalizedTitle(record.title),
    providerInstanceId: OFFLINE_QA_PROVIDER_INSTANCE_ID,
    modelSelection: {
      instanceId: OFFLINE_QA_PROVIDER_INSTANCE_ID,
      model: OFFLINE_QA_ARCHIVE_SOURCE,
    },
    runtimeMode: "approval-required",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: threadId,
    },
    forkedFrom: null,
    activeProviderThreadId: null,
    latestRunId: null,
    latestRunRequestedAt: null,
    latestRunStartedAt: null,
    latestRunCompletedAt: null,
    activeRunId: null,
    activityRunStatus: null,
    activityRunStartedAt: null,
    status: record.terminalStatus ?? "idle",
    pendingRuntimeRequest: null,
    latestVisibleMessage: null,
    latestUserMessageAt: latestUserMessage === null ? null : parseUtc(latestUserMessage.updatedAt),
    hasActionableProposedPlan: false,
    pendingBackgroundTasks: [],
    providerInstanceHistory: [],
    goal: null,
    itemCount: activeMessages.length,
    visibleItemCount: activeMessages.length,
    createdAt,
    updatedAt,
    archivedAt,
    settledOverride: null,
    settledAt: null,
    deletedAt: null,
  };
}

export function isCachedShellNonEmpty(
  shell: OrchestrationV2ShellSnapshot | null | undefined,
): shell is OrchestrationV2ShellSnapshot {
  return (
    shell !== null &&
    shell !== undefined &&
    (shell.snapshotSequence > 0 ||
      shell.projects.length > 0 ||
      shell.threads.length > 0 ||
      shell.archivedThreads.length > 0)
  );
}

export function mergeOfflineShellWithHomeQa(input: {
  readonly originEnvironmentId: EnvironmentId;
  readonly cachedShell: OrchestrationV2ShellSnapshot | null;
  readonly qaThreads: ReadonlyArray<HomeQaThreadRecord>;
  readonly originLabel?: string;
}): { readonly snapshot: OrchestrationV2ShellSnapshot; readonly usedHomeQa: boolean } | null {
  const hasCached = isCachedShellNonEmpty(input.cachedShell);
  if (!hasCached && input.qaThreads.length === 0) {
    return null;
  }
  const baseProjects = hasCached ? [...input.cachedShell.projects] : [];
  const baseThreads = hasCached ? [...input.cachedShell.threads] : [];
  const baseArchivedThreads = hasCached ? [...input.cachedShell.archivedThreads] : [];
  const knownThreadIds = new Set<string>([
    ...baseThreads.map((thread) => thread.id),
    ...baseArchivedThreads.map((thread) => thread.id),
  ]);
  const fallbackProjectId = offlineQaProjectId(input.originEnvironmentId);
  let usedHomeQa = false;
  let needsFallbackProject = false;
  let maxRevision = hasCached ? input.cachedShell.snapshotSequence : 0;

  for (const record of input.qaThreads) {
    if (record.revision > maxRevision) {
      maxRevision = record.revision;
    }
    if (knownThreadIds.has(record.threadRef.originThreadId)) {
      continue;
    }
    knownThreadIds.add(record.threadRef.originThreadId);
    usedHomeQa = true;
    needsFallbackProject = true;
    const shell = homeQaRecordToThreadShell(record, fallbackProjectId);
    if (record.archivedAt !== null) {
      baseArchivedThreads.push(shell);
    } else {
      baseThreads.push(shell);
    }
  }

  if (needsFallbackProject && !baseProjects.some((project) => project.id === fallbackProjectId)) {
    baseProjects.push(
      offlineQaProjectShell(input.originEnvironmentId, input.qaThreads, input.originLabel),
    );
  }

  return {
    usedHomeQa,
    snapshot: {
      schemaVersion: 1,
      snapshotSequence: maxRevision,
      projects: baseProjects,
      threads: baseThreads,
      archivedThreads: baseArchivedThreads,
    },
  };
}
