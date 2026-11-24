import {
  AuthAccessWriteScope,
  AuthFilesystemWriteScope,
  AuthOrchestrationOperateScope,
  EnvironmentHttpApi,
  MeshContinuationError,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Layer from "effect/Layer";
import * as Multipart from "effect/http/Multipart";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import { annotateEnvironmentRequest, requireEnvironmentScope } from "../auth/http.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { layerPeerTransferAuthMiddleware } from "../mcp/McpHttpServer.ts";
import * as ServerRuntimeStartup from "../serverRuntimeStartup.ts";
import * as Backups from "./MeshCheckpointBackups.ts";
import * as Continuation from "./MeshContinuationService.ts";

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
    const continuation = yield* Continuation.MeshContinuationService;
    const backups = yield* Backups.MeshCheckpointBackups;
    const startup = yield* ServerRuntimeStartup.ServerRuntimeStartup;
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
