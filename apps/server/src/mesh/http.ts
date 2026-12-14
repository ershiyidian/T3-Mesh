import {
  AuthAccessWriteScope,
  AuthFilesystemWriteScope,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  EnvironmentHttpApi,
  MeshContinuationError,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Multipart from "effect/http/Multipart";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import {
  annotateEnvironmentRequest,
  failEnvironmentInternal,
  failEnvironmentNotFound,
  requireEnvironmentScope,
} from "../auth/http.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { layerPeerTransferAuthMiddleware } from "../mcp/McpHttpServer.ts";
import { projectThreadProjectionForWire } from "../orchestration-v2/WireProjection.ts";
import * as ServerConfig from "../config.ts";
import * as ServerRuntimeStartup from "../serverRuntimeStartup.ts";
import * as MeshEventReplication from "./MeshEventReplication.ts";
import * as Backups from "./MeshCheckpointBackups.ts";
import * as Continuation from "./MeshContinuationService.ts";
import { isKnownNodeRevoked } from "./MeshKnownNodeStore.ts";
import { homeQaRecordToThreadProjection, readOriginHomeQaThread } from "./MeshOfflineQa.ts";

import { MeshPlannedHandoff } from "./MeshPlannedHandoff.ts";

const authorize = Effect.all(
  [
    requireEnvironmentScope(AuthAccessWriteScope),
    requireEnvironmentScope(AuthFilesystemWriteScope),
    requireEnvironmentScope(AuthOrchestrationOperateScope),
  ],
  { discard: true },
);

export const layer = HttpApiBuilder.group(
  EnvironmentHttpApi,
  "meshContinuation",
  Effect.fnUntraced(function* (handlers) {
    const planned = yield* Effect.serviceOption(MeshPlannedHandoff);
    const continuation = yield* Continuation.MeshContinuationService;
    const backups = yield* Backups.MeshCheckpointBackups;
    const startup = yield* ServerRuntimeStartup.ServerRuntimeStartup;
    const replication = yield* Effect.serviceOption(MeshEventReplication.MeshEventReplication);
    const config = yield* Effect.serviceOption(ServerConfig.ServerConfig);
    return handlers
      .handle(
        "exportCheckpoint",
        Effect.fn("environment.mesh.exportCheckpoint")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.name);
          yield* authorize;
          return yield* startup
            .enqueueCommand(continuation.exportCheckpoint(args.payload))
            .pipe(
              Effect.mapError((cause) => new MeshContinuationError({ message: cause.message })),
            );
        }),
      )
      .handle(
        "restoreCheckpoint",
        Effect.fn("environment.mesh.restoreCheckpoint")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.name);
          yield* authorize;
          return yield* startup
            .enqueueCommand(continuation.restoreCheckpoint(args.payload))
            .pipe(
              Effect.mapError((cause) => new MeshContinuationError({ message: cause.message })),
            );
        }),
      )
      .handle(
        "getBackupTarget",
        Effect.fn("environment.mesh.getBackupTarget")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.name);
          yield* authorize;
          return yield* backups.getTarget(args.params.threadId);
        }),
      )
      .handle(
        "setBackupTarget",
        Effect.fn("environment.mesh.setBackupTarget")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.name);
          yield* authorize;
          return yield* backups.setTarget(args.payload);
        }),
      )
      .handle(
        "listBackups",
        Effect.fn("environment.mesh.listBackups")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.name);
          yield* authorize;
          return yield* backups.list;
        }),
      )
      .handle(
        "restoreBackup",
        Effect.fn("environment.mesh.restoreBackup")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.name);
          yield* authorize;
          return yield* startup
            .enqueueCommand(backups.restore(args.payload))
            .pipe(
              Effect.mapError((cause) => new MeshContinuationError({ message: cause.message })),
            );
        }),
      )
      .handle(
        "discardBackup",
        Effect.fn("environment.mesh.discardBackup")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.name);
          yield* authorize;
          yield* backups.discard(args.payload.id);
        }),
      )
      .handle(
        "executePlannedHandoff",
        Effect.fn("environment.mesh.executePlannedHandoff")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.name);
          yield* authorize;
          if (Option.isNone(planned))
            return yield* new MeshContinuationError({ message: "Planned handoff is unavailable." });
          return yield* startup
            .enqueueCommand(planned.value.execute(args.payload))
            .pipe(
              Effect.mapError((cause) => new MeshContinuationError({ message: cause.message })),
            );
        }),
      )
      .handle(
        "abortPlannedHandoff",
        Effect.fn("environment.mesh.abortPlannedHandoff")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.name);
          yield* authorize;
          if (Option.isNone(planned))
            return yield* new MeshContinuationError({ message: "Planned handoff is unavailable." });
          return yield* startup
            .enqueueCommand(planned.value.abort(args.payload))
            .pipe(
              Effect.mapError((cause) => new MeshContinuationError({ message: cause.message })),
            );
        }),
      )
      .handle(
        "forkOfflineThread",
        Effect.fn("environment.mesh.forkOfflineThread")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.name);
          yield* authorize;
          return yield* startup
            .enqueueCommand(continuation.forkContinueOfflineThread(args.payload))
            .pipe(
              Effect.mapError((cause) => new MeshContinuationError({ message: cause.message })),
            );
        }),
      )
      .handle(
        "replicatedThreadSnapshot",
        Effect.fn("environment.mesh.replicatedThreadSnapshot")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.name);
          yield* requireEnvironmentScope(AuthOrchestrationReadScope);
          if (Option.isNone(replication)) {
            return yield* failEnvironmentNotFound("thread_not_found");
          }
          if (
            Option.isSome(config) &&
            isKnownNodeRevoked(config.value.stateDir, args.params.environmentId)
          ) {
            return yield* failEnvironmentNotFound("thread_not_found");
          }
          const projection = yield* replication.value
            .readCachedThreadProjection(args.params.environmentId, args.params.threadId)
            .pipe(
              Effect.catch((cause) =>
                failEnvironmentInternal("orchestration_thread_snapshot_failed", cause),
              ),
            );
          const shell = yield* replication.value
            .readCachedShellSnapshot(args.params.environmentId)
            .pipe(Effect.orElseSucceed(() => ({ snapshotSequence: 0 })));
          if (projection === null) {
            const qaRecord = yield* readOriginHomeQaThread(replication.value, {
              originEnvironmentId: args.params.environmentId,
              threadId: args.params.threadId,
            });
            if (qaRecord === null) {
              return yield* failEnvironmentNotFound("thread_not_found");
            }
            return {
              snapshotSequence: Math.max(shell.snapshotSequence, qaRecord.revision),
              projection: projectThreadProjectionForWire(homeQaRecordToThreadProjection(qaRecord)),
            };
          }
          return {
            snapshotSequence: shell.snapshotSequence,
            projection: projectThreadProjectionForWire(projection),
          };
        }),
      );
  }),
);

const uploadLimits = Multipart.limitsServices({
  maxParts: 3,
  maxFileSize: 1024 * 1024 * 1024,
  maxTotalSize: 1024 * 1024 * 1024,
  fieldMimeTypes: [],
});

export const uploadLayer = Layer.unwrap(
  Effect.gen(function* () {
    const backups = yield* Backups.MeshCheckpointBackups;
    const upload = Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const limits = McpInvocationContext.clientModeCeiling(scope.client);
      if (
        scope.client?.linked !== true ||
        limits.runtimeMode !== "full-access" ||
        limits.interactionMode !== "default"
      )
        return HttpServerResponse.empty({ status: 403 });
      const parts = yield* request.multipart.pipe(Effect.provideContext(uploadLimits));
      const file = (name: string) => {
        const values = parts[name];
        return Array.isArray(values) && values.length === 1 && Multipart.isPersistedFile(values[0])
          ? values[0].path
          : undefined;
      };
      const manifest = file("manifest");
      const session = file("session");
      const workspace = file("workspace");
      if (
        manifest === undefined ||
        session === undefined ||
        (parts.workspace && workspace === undefined)
      )
        return HttpServerResponse.text("A manifest and session file are required.", {
          status: 400,
        });
      yield* backups.receive(scope.client.sessionId, {
        manifest,
        session,
        ...(workspace === undefined ? {} : { workspace }),
      });
      return HttpServerResponse.empty({ status: 204 });
    }).pipe(
      Effect.catch((error) =>
        Effect.succeed(HttpServerResponse.text(error.message, { status: 400 })),
      ),
    );
    return HttpRouter.add("PUT", Backups.backupUploadPath, upload).pipe(
      Layer.provide(layerPeerTransferAuthMiddleware),
    );
  }),
);
