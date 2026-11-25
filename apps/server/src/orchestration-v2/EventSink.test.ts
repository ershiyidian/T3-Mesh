import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
  type OrchestrationV2AppThread,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as Sqlite from "../persistence/Sqlite.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";

const layer = EventSink.layer.pipe(
  Layer.provideMerge(Layer.mergeAll(EventStore.layer, ProjectionStore.layer, ProjectStore.layer)),
  Layer.provide(Sqlite.layerMemory),
);

it.effect(
  "inherits the committed project selection and rolls both projections back on failure",
  () =>
    Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const eventStore = yield* EventStore.EventStoreV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const projects = yield* ProjectStore.ProjectStoreV2;
      const now = yield* DateTime.now;
      const at = DateTime.formatIso(now);
      const projectId = ProjectId.make("project-workspaces");
      const threadId = ThreadId.make("thread-workspaces");
      const providerInstanceId = ProviderInstanceId.make("codex");
      const remote = {
        environmentId: EnvironmentId.make("g20"),
        projectId: ProjectId.make("repo"),
      };
      const projectEvent = {
        aggregateKind: "project" as const,
        aggregateId: projectId,
        occurredAt: at,
        commandId: null,
        causationEventId: null,
        correlationId: null,
        metadata: {},
      };
      yield* projects.apply({
        ...projectEvent,
        sequence: 1,
        eventId: EventId.make("workspace-project-created"),
        type: "project.created",
        payload: {
          projectId,
          title: "Project",
          workspaceRoot: "/auto/project",
          defaultModelSelection: null,
          scripts: [],
          createdAt: at,
          updatedAt: at,
        },
      });
      const thread: OrchestrationV2AppThread = {
        id: threadId,
        projectId,
        title: "Thread",
        createdBy: "user",
        creationSource: "web",
        providerInstanceId,
        modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        activeProviderThreadId: null,
        lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
        archivedAt: null,
        deletedAt: null,
        settledOverride: null,
        settledAt: null,
        snoozedUntil: null,
        snoozedAt: null,
        lastVisitedAt: null,
      };
      const planned = {
        commandId: CommandId.make("workspace-create"),
        commandType: "thread.create",
        threadId,
        acceptedAt: now,
        effects: [],
        events: [
          {
            id: EventId.make("workspace-thread-created"),
            type: "thread.created" as const,
            threadId,
            occurredAt: now,
            payload: thread,
          },
        ],
        projectWorkspaceInheritance: { projectId, expectedWorkspaceRoot: "/auto/project" },
      };
      yield* projects.apply({
        ...projectEvent,
        sequence: 2,
        eventId: EventId.make("workspace-project-selection"),
        type: "project.meta-updated",
        payload: {
          projectId,
          workspaceSelection: { workspaces: [remote], primary: remote },
          updatedAt: at,
        },
      });
      yield* sink.commitCommand(planned);
      const inherited = yield* projections.getThread(threadId);
      assert.deepEqual(inherited.additionalWorkspaces, [remote]);
      assert.deepEqual(inherited.primaryWorkspace, remote);

      const other = {
        environmentId: EnvironmentId.make("other"),
        projectId: ProjectId.make("repo"),
      };
      const change = {
        commandId: CommandId.make("workspace-update"),
        commandType: "thread.metadata.update",
        threadId,
        acceptedAt: now,
        effects: [],
        events: [
          {
            id: EventId.make("workspace-thread-updated"),
            type: "thread.metadata-updated" as const,
            threadId,
            occurredAt: now,
            payload: {
              ...inherited,
              additionalWorkspaces: [remote, other],
              primaryWorkspace: other,
            },
          },
        ],
        projectWorkspaceUpdate: {
          expectedWorkspaceRoot: "/auto/project",
          event: {
            ...projectEvent,
            eventId: EventId.make("workspace-project-updated"),
            type: "project.meta-updated" as const,
            payload: {
              projectId,
              workspaceSelection: { workspaces: [remote, other], primary: other },
              updatedAt: at,
            },
          },
        },
      };
      yield* sink.commitCommand(change);
      const sequence = yield* eventStore.latestApplicationSequence;
      assert.isFalse((yield* sink.commitCommand(change)).committed);
      assert.strictEqual(yield* eventStore.latestApplicationSequence, sequence);
      assert.deepEqual(Option.getOrNull(yield* projects.get(projectId))?.workspaceSelection, {
        workspaces: [remote, other],
        primary: other,
      });

      const failedId = ThreadId.make("thread-workspaces-failed");
      const duplicateId = EventId.make("duplicate-workspace-event");
      const failed = yield* Effect.exit(
        sink.commitCommand({
          commandId: CommandId.make("workspace-failed"),
          commandType: "thread.create",
          threadId: failedId,
          acceptedAt: now,
          effects: [],
          events: [
            {
              id: duplicateId,
              type: "thread.created",
              threadId: failedId,
              occurredAt: now,
              payload: { ...thread, id: failedId },
            },
          ],
          projectWorkspaceUpdate: {
            expectedWorkspaceRoot: "/auto/project",
            event: {
              ...projectEvent,
              eventId: duplicateId,
              type: "project.meta-updated",
              payload: {
                projectId,
                workspaceSelection: { workspaces: [], primary: null },
                updatedAt: at,
              },
            },
          },
        }),
      );
      assert.isTrue(Exit.isFailure(failed));
      assert.instanceOf(
        yield* projections.getThread(failedId).pipe(Effect.flip),
        ProjectionStore.ProjectionStoreThreadNotFoundError,
      );
      assert.deepEqual(Option.getOrNull(yield* projects.get(projectId))?.workspaceSelection, {
        workspaces: [remote, other],
        primary: other,
      });
    }).pipe(Effect.provide(layer)),
);

it.effect("rejects a planned fork whose source was deleted before it committed", () =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const sourceId = ThreadId.make("fork-source");
    const targetId = ThreadId.make("fork-target");
    const providerInstanceId = ProviderInstanceId.make("codex");
    const source: OrchestrationV2AppThread = {
      id: sourceId,
      projectId: ProjectId.make("project"),
      title: "Source",
      createdBy: "user",
      creationSource: "web",
      providerInstanceId,
      modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: { rootThreadId: sourceId, parentThreadId: null, relationshipToParent: null },
      forkedFrom: null,
      createdAt: now,
      updatedAt: now,
      archivedAt: null,
      deletedAt: null,
      settledOverride: null,
      settledAt: null,
      snoozedUntil: null,
      snoozedAt: null,
      lastVisitedAt: null,
    };
    yield* sink.write({
      events: [
        {
          id: EventId.make("source-created"),
          type: "thread.created",
          threadId: sourceId,
          occurredAt: now,
          payload: source,
        },
      ],
    });
    const plannedFork = {
      commandId: CommandId.make("fork"),
      commandType: "thread.fork",
      threadId: targetId,
      acceptedAt: now,
      effects: [],
      events: [
        {
          id: EventId.make("fork-created"),
          type: "thread.created" as const,
          threadId: targetId,
          occurredAt: now,
          payload: {
            ...source,
            id: targetId,
            forkedFrom: { type: "run" as const, threadId: sourceId, runId: RunId.make("run") },
          },
        },
      ],
    };
    yield* sink.write({
      events: [
        {
          id: EventId.make("source-deleted"),
          type: "thread.deleted",
          threadId: sourceId,
          occurredAt: now,
          payload: { ...source, deletedAt: now },
        },
      ],
    });
    const rejected = yield* sink.commitCommand(plannedFork);
    assert.equal(rejected.receipt.status, "rejected");
    assert.isFalse(rejected.committed);
    const replayed = yield* sink.commitCommand(plannedFork);
    assert.deepEqual(replayed.receipt, rejected.receipt);
    assert.isFalse(replayed.committed);
    const missing = yield* projections.getThread(targetId).pipe(Effect.flip);
    assert.instanceOf(missing, ProjectionStore.ProjectionStoreThreadNotFoundError);
  }).pipe(Effect.provide(layer)),
);
