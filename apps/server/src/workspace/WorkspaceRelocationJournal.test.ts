import { assert, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  EventId,
  CommandId,
  ProjectId,
  ProviderInstanceId,
  ProviderSessionId,
  ThreadId,
  type TerminalSummary,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as WorkspaceRelocationFiles from "./WorkspaceRelocationFiles.ts";
import * as WorkspaceRelocationJournal from "./WorkspaceRelocationJournal.ts";

it.effect("waits for terminals and recovers a move completed before interruption", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-relocation-journal-" });
    let terminals: ReadonlyArray<TerminalSummary> = [];
    const dependencies = Layer.mergeAll(
      ProjectStore.layer,
      ProjectionStore.layer,
      EffectOutbox.layer,
      ThreadCommandExecutor.layer,
      WorkspaceRelocationFiles.layer,
      Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({
        isLive: () => Effect.succeed(false),
      }),
      Layer.mock(TerminalManager.TerminalManager)({
        subscribeMetadata: (listener) =>
          listener({ type: "snapshot", terminals }).pipe(Effect.as(() => {})),
      }),
    ).pipe(
      Layer.provideMerge(
        Layer.mergeAll(Sqlite.layerMemory, ServerConfig.layerTest(baseDir, baseDir)).pipe(
          Layer.provideMerge(NodeServices.layer),
        ),
      ),
    );
    const layer = WorkspaceRelocationJournal.layer.pipe(Layer.provideMerge(dependencies));
    yield* Effect.gen(function* () {
      const files = yield* WorkspaceRelocationFiles.WorkspaceRelocationFiles;
      const journal = yield* WorkspaceRelocationJournal.WorkspaceRelocationJournal;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const projects = yield* ProjectStore.ProjectStoreV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      const at = DateTime.formatIso(now);
      const projectId = ProjectId.make("relocation-project");
      const threadId = ThreadId.make("relocation-thread");
      const source = path.join(baseDir, "scratch", "original");
      yield* fs.makeDirectory(source, { recursive: true });
      yield* fs.writeFileString(path.join(source, "keep.txt"), "data");
      const reserved = yield* files.reserve({ baseDir, source });
      yield* projects.apply({
        sequence: 1,
        eventId: EventId.make("relocation-project"),
        aggregateKind: "project",
        aggregateId: projectId,
        occurredAt: at,
        commandId: null,
        causationEventId: null,
        correlationId: null,
        metadata: {},
        type: "project.created",
        payload: {
          projectId,
          title: "Project",
          workspaceRoot: reserved.destination,
          defaultModelSelection: null,
          scripts: [],
          createdAt: at,
          updatedAt: at,
        },
      });
      const providerInstanceId = ProviderInstanceId.make("codex");
      yield* projections.apply({
        id: EventId.make("relocation-thread"),
        type: "thread.created",
        threadId,
        occurredAt: now,
        payload: {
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
          worktreePath: reserved.destination,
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
        },
      });
      yield* sql`INSERT INTO workspace_relocations (thread_id, project_id, command_id, source, destination, source_device, source_inode, created_at)
        VALUES (${threadId}, ${projectId}, ${"relocation-command"}, ${source}, ${reserved.destination}, ${reserved.sourceDevice}, ${reserved.sourceInode}, ${at})`;
      terminals = [
        {
          threadId,
          terminalId: "terminal",
          cwd: source,
          worktreePath: source,
          status: "running",
          pid: 1,
          exitCode: null,
          exitSignal: null,
          hasRunningSubprocess: false,
          label: "Terminal",
          updatedAt: at,
        },
      ];
      yield* Effect.flip(journal.finish(threadId));
      assert.isTrue(yield* fs.exists(source));
      assert.deepEqual(yield* journal.pending, [threadId]);
      terminals = [];
      yield* files.move({ baseDir, source, ...reserved });
      yield* outbox.enqueue([
        {
          id: "relocation-detach",
          commandId: CommandId.make("relocation-command"),
          threadId,
          request: {
            type: "provider-session.detach",
            providerSessionId: ProviderSessionId.make("old-session"),
          },
        },
      ]);
      const session = JSON.stringify({
        id: "other-session",
        driver: "codex",
        providerInstanceId: "codex",
        status: "ready",
        cwd: baseDir,
        model: null,
        capabilities: CodexProviderCapabilitiesV2,
        createdAt: at,
        updatedAt: at,
        lastError: null,
      });
      yield* sql`INSERT INTO orchestration_v2_projection_provider_sessions (provider_session_id, provider, status, updated_at, payload_json)
        VALUES (${"other-session"}, ${"codex"}, ${"ready"}, ${at}, ${session})`;
      assert.isTrue(yield* journal.finish(threadId, { afterRestart: true }));
      assert.equal(yield* fs.readFileString(path.join(reserved.destination, "keep.txt")), "data");
      assert.deepEqual(yield* journal.pending, []);
      assert.isFalse(yield* journal.finish(threadId));

      const secondSource = path.join(baseDir, "scratch", "second");
      yield* fs.makeDirectory(secondSource);
      yield* fs.writeFileString(path.join(secondSource, "keep.txt"), "second");
      const second = yield* files.reserve({ baseDir, source: secondSource });
      yield* projects.apply({
        sequence: 2,
        eventId: EventId.make("relocation-project-moved"),
        aggregateKind: "project",
        aggregateId: projectId,
        occurredAt: at,
        commandId: null,
        causationEventId: null,
        correlationId: null,
        metadata: {},
        type: "project.meta-updated",
        payload: { projectId, workspaceRoot: second.destination, updatedAt: at },
      });
      const thread = yield* projections.getThread(threadId);
      yield* projections.apply({
        id: EventId.make("relocation-thread-moved"),
        type: "thread.metadata-updated",
        threadId,
        occurredAt: now,
        payload: { ...thread, worktreePath: second.destination },
      });
      yield* sql`INSERT INTO workspace_relocations (thread_id, project_id, command_id, source, destination, source_device, source_inode, created_at)
        VALUES (${threadId}, ${projectId}, ${"relocation-command-2"}, ${secondSource}, ${second.destination}, ${second.sourceDevice}, ${second.sourceInode}, ${at})`;
      assert.isTrue(yield* journal.finish(threadId));
      assert.isFalse(yield* fs.exists(secondSource));
      assert.equal(yield* fs.readFileString(path.join(second.destination, "keep.txt")), "second");
      assert.deepEqual(yield* journal.pending, []);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
