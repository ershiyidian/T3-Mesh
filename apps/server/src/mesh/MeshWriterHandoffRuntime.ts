import * as SqlClient from "effect/sql/SqlClient";
import { MeshPlannedHandoff } from "./MeshPlannedHandoff.ts";
import { MeshSessionReplicaCoordinator } from "./MeshSessionReplicaRuntime.ts";
import { inspectThreadDrainStateInTransaction } from "./MeshWriterHandoffStore.ts";
import { MeshWriterHandoffError } from "./MeshWriterHandoffService.ts";
import { MESH_CODEX, MeshContinuationError } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import { ServerConfig } from "../config.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import { ProjectService } from "../project/ProjectService.ts";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import { MeshSessionReplicaService } from "./MeshSessionReplicaService.ts";
import { MeshSessionReplicaStore } from "./MeshSessionReplicaStore.ts";
import {
  makeLayerMeshWriterHandoffHttp,
  makePeerLinksWriterHandoffTransport,
} from "./MeshWriterHandoffHttp.ts";
import {
  MeshWriterHandoffService,
  makeMeshWriterHandoffService,
} from "./MeshWriterHandoffService.ts";

export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const { stateDir } = yield* ServerConfig;
    const identity = yield* ServerEnvironmentIdentity;
    const localEnvironmentId = yield* identity.getEnvironmentId;
    const store = yield* MeshSessionReplicaStore;
    const sender = yield* MeshSessionReplicaService;
    const projects = yield* ProjectService;
    const instances = yield* ProviderInstanceRegistry;
    const path = yield* Path.Path;
    const transport = yield* makePeerLinksWriterHandoffTransport({
      localEnvironmentId,
      stateDir,
      isHomeNode: store.isHomeRejected,
    });
    const coordinator = yield* MeshSessionReplicaCoordinator;
    const sql = yield* SqlClient.SqlClient;
    const resolveTools = Effect.gen(function* () {
      const provider = yield* instances
        .getInstance(MESH_CODEX.instanceId)
        .pipe(Effect.orElseSucceed(() => null));
      return provider?.enabled && !store.isHomeRejected ? provider.workspaceTools : undefined;
    });
    const handoffs = yield* makeMeshWriterHandoffService({
      localEnvironmentId,
      transport,
      replicaReceiver: store,
      replicaSender: sender,
      resolveTargetCodexHome: resolveTools.pipe(Effect.map((tools) => tools?.codexHome)),
      verifyWorkspaceBindings: Effect.fn("MeshWriterHandoff.verifyBindings")(
        function* (bindings, projectId) {
          if (
            store.isHomeRejected ||
            !(yield* resolveTools) ||
            bindings.filter((b) => b.isPrimary).length !== 1
          )
            return false;
          const target = yield* projects
            .getById(projectId)
            .pipe(Effect.orElseSucceed(() => Option.none()));
          if (Option.isNone(target)) return false;
          for (const binding of bindings) {
            if (binding.environmentId !== localEnvironmentId) continue;
            const project = yield* projects
              .getById(binding.projectId)
              .pipe(Effect.orElseSucceed(() => Option.none()));
            if (
              Option.isNone(project) ||
              path.relative(project.value.workspaceRoot, binding.cwd) !== ""
            )
              return false;
          }
          return true;
        },
      ),
      verifyNativeResume: Effect.fn("MeshWriterHandoff.verifyNative")(function* (recovered) {
        const tools = yield* resolveTools;
        if (!tools) return false;
        const resolved = yield* tools
          .nativeThreadPath(recovered.nativeThreadId)
          .pipe(Effect.orElseSucceed(() => null));
        return !!resolved && path.relative(recovered.rolloutPath, resolved) === "";
      }),
    });
    const fail = (message: string) => new MeshContinuationError({ message });
    const planned = MeshPlannedHandoff.of({
      abort: Effect.fn("MeshPlannedHandoff.abort")(function* (input) {
        yield* handoffs.abortPlannedHandoff(input).pipe(Effect.mapError((e) => fail(e.reason)));
      }),
      execute: Effect.fn("MeshPlannedHandoff.execute")(function* (input) {
        if (store.isHomeRejected || input.targetEnvironmentId === localEnvironmentId)
          return yield* fail("Expected a different compute node.");
        const status = yield* transport
          .queryStatus(input.targetEnvironmentId, { threadId: input.threadId })
          .pipe(Effect.mapError((e) => fail(e.reason)));
        if (
          status.localEnvironmentId !== input.targetEnvironmentId ||
          status.isHomeRejected ||
          !status.hasNativeProvider
        )
          return yield* fail("Unexpected handoff destination.");
        const before = yield* inspectThreadDrainStateInTransaction(sql, input.threadId).pipe(
          Effect.mapError(() => fail("Cannot verify the thread boundary.")),
        );
        if (!before.drained || !before.latestEventSequence)
          return yield* fail("Handoff requires an idle thread with persisted history.");
        const captured = yield* coordinator
          .collectCompletedTurnSnapshot({ threadId: input.threadId })
          .pipe(Effect.mapError((e) => fail(e.reason)));
        if (!captured.ok) return yield* fail(captured.reason);
        const snapshot = captured.snapshot;
        if (snapshot.t3History.pendingWork.length > 0)
          return yield* fail("Resolve pending work before handoff.");
        return yield* handoffs
          .executePlannedHandoff({
            threadId: input.threadId,
            handoffId: input.handoffId,
            targetEnvironmentId: input.targetEnvironmentId,
            projectId: input.targetProjectId,
            nativeThreadId: snapshot.nativeThreadId,
            rolloutFilePath: snapshot.rolloutFilePath,
            rolloutSnapshot: {
              rolloutFile: snapshot.rolloutFile,
              bytes: snapshot.rolloutBytes,
              summary: snapshot.rolloutSummary,
            },
            buildT3History: (seq) =>
              seq === before.latestEventSequence
                ? Effect.succeed(snapshot.t3History)
                : Effect.fail(
                    new MeshWriterHandoffError({
                      stage: "prepare",
                      code: "source_mutated_during_handoff",
                      reason: "Thread changed during handoff. Capture a new snapshot.",
                      threadId: input.threadId,
                      handoffId: input.handoffId,
                    }),
                  ),
            candidates: [
              {
                environmentId: input.targetEnvironmentId,
                role: "compute",
                online: true,
                fullAccess: true,
                hasNativeProvider: status.hasNativeProvider,
                priority: 0,
              },
            ],
          })
          .pipe(Effect.mapError((e) => fail(e.reason)));
      }),
    });
    return Layer.mergeAll(
      Layer.succeed(MeshPlannedHandoff, planned),
      makeLayerMeshWriterHandoffHttp({
        hasNativeProvider: resolveTools.pipe(Effect.map(Boolean)),
        stateDir,
        isHomeRejected: store.isHomeRejected,
      }).pipe(Layer.provide(Layer.succeed(MeshWriterHandoffService, handoffs))),
      Layer.effectDiscard(
        store.isHomeRejected
          ? Effect.void
          : handoffs.resumePendingHandoffs().pipe(
              Effect.catchCause(() =>
                Effect.logWarning("Could not resume pending writer handoffs"),
              ),
              Effect.forkScoped,
            ),
      ),
    );
  }),
);
