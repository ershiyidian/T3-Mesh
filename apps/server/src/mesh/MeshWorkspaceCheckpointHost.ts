import * as ServerSettings from "../serverSettings.ts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as MeshWorkspaceCheckpoint from "../orchestration-v2/MeshWorkspaceCheckpointService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import {
  MESH_WORKSPACE_CHECKPOINT_CAPTURE_AND_DIFF_PATH,
  MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH,
  MESH_WORKSPACE_CHECKPOINT_DELETE_REFS_PATH,
  MESH_WORKSPACE_CHECKPOINT_DIFF_PATH,
  MESH_WORKSPACE_CHECKPOINT_ROLLBACK_PATH,
  resolveLocalProjectWorkspaceCwd,
  WorkspaceTargetBaselineRequestSchema,
  WorkspaceTargetCaptureRequestSchema,
  WorkspaceTargetDeleteRefsRequestSchema,
  WorkspaceTargetDiffRequestSchema,
  WorkspaceTargetRollbackRequestSchema,
} from "./MeshWorkspaceCheckpointProtocol.ts";

const json = (value: unknown, status = 200) => HttpServerResponse.jsonUnsafe(value, { status });

function transportErrorStatus(
  reason: MeshWorkspaceCheckpoint.WorkspaceTargetTransportError["reason"],
): number {
  switch (reason) {
    case "project-not-found":
      return 404;
    case "offline":
    case "unreachable":
      return 503;
    case "transport-error":
      return 500;
  }
}

function transportErrorResponse(
  error: MeshWorkspaceCheckpoint.WorkspaceTargetTransportError,
): HttpServerResponse.HttpServerResponse {
  return json(
    {
      error: error.detail ?? error.reason,
      reason: error.reason,
    },
    transportErrorStatus(error.reason),
  );
}

export const makeLayer = (): Layer.Layer<
  never,
  never,
  | HttpRouter.HttpRouter
  | ServerEnvironment.ServerEnvironment
  | EnvironmentAuth.EnvironmentAuth
  | ProjectService.ProjectService
  | CheckpointStore.CheckpointStore
  | FileSystem.FileSystem
> =>
  Layer.unwrap(
    Effect.gen(function* () {
      const serverEnvironment = yield* ServerEnvironment.ServerEnvironment;
      const environmentAuth = yield* EnvironmentAuth.EnvironmentAuth;
      const projectService = yield* ProjectService.ProjectService;
      const selfEnvironmentId = yield* serverEnvironment.getEnvironmentId;
      const localTarget = yield* MeshWorkspaceCheckpoint.makeLocalWorkspaceCheckpointTarget({
        ownerEnvironmentId: selfEnvironmentId,
        resolveCwd: (target) =>
          resolveLocalProjectWorkspaceCwd({
            ownerEnvironmentId: selfEnvironmentId,
            projectService,
            target,
          }),
      });

      const settings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
      const authenticatePeer = Effect.fn("MeshWorkspaceCheckpointHost.authenticatePeer")(function* (
        mode: "read" | "write",
      ) {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const client = yield* environmentAuth.authenticateMcpClient(request).pipe(Effect.result);
        if (client._tag === "Failure") {
          return Option.some(HttpServerResponse.empty({ status: 401 }));
        }
        if (
          Option.isSome(settings) &&
          !(yield* settings.value.getSettings.pipe(
            Effect.map((s) => s.linkedEnvironmentsEnabled),
            Effect.orElseSucceed(() => false),
          ))
        )
          return Option.some(HttpServerResponse.empty({ status: 403 }));
        if (!client.success.peerLink) {
          return Option.some(HttpServerResponse.empty({ status: 403 }));
        }
        if (mode === "write" && client.success.access === "read-only") {
          return Option.some(HttpServerResponse.empty({ status: 403 }));
        }
        return Option.none<HttpServerResponse.HttpServerResponse>();
      });

      const handleOperation = Effect.fn("MeshWorkspaceCheckpointHost.handleOperation")(function* <
        A extends { readonly target: { readonly environmentId: string } },
        R,
      >(
        mode: "read" | "write",
        schema: Schema.Decoder<A>,
        run: (input: A) => Effect.Effect<R, MeshWorkspaceCheckpoint.WorkspaceTargetTransportError>,
      ) {
        const rejected = yield* authenticatePeer(mode);
        if (Option.isSome(rejected)) return rejected.value;
        const request = yield* HttpServerRequest.HttpServerRequest;
        const body = yield* request.json.pipe(Effect.orElseSucceed(() => null));
        const decoded = yield* Schema.decodeEffect(schema)(body).pipe(Effect.result);
        if (decoded._tag === "Failure") {
          return json(
            {
              error: "Invalid mesh workspace checkpoint request.",
              reason: "transport-error",
            },
            400,
          );
        }
        if (decoded.success.target.environmentId !== selfEnvironmentId) {
          return json(
            {
              error: `Target environment ${decoded.success.target.environmentId} does not match host ${selfEnvironmentId}.`,
              reason: "project-not-found",
            },
            400,
          );
        }
        const result = yield* run(decoded.success).pipe(Effect.result);
        if (result._tag === "Failure") {
          return transportErrorResponse(result.failure);
        }
        return json(result.success);
      });

      return Layer.mergeAll(
        HttpRouter.add(
          "POST",
          MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH,
          handleOperation("write", WorkspaceTargetBaselineRequestSchema, (input) =>
            localTarget.captureBaseline(input),
          ),
        ),
        HttpRouter.add(
          "POST",
          MESH_WORKSPACE_CHECKPOINT_CAPTURE_AND_DIFF_PATH,
          handleOperation("write", WorkspaceTargetCaptureRequestSchema, (input) =>
            localTarget.captureAndDiff(input),
          ),
        ),
        HttpRouter.add(
          "POST",
          MESH_WORKSPACE_CHECKPOINT_DIFF_PATH,
          handleOperation("read", WorkspaceTargetDiffRequestSchema, (input) =>
            localTarget.diff(input),
          ),
        ),
        HttpRouter.add(
          "POST",
          MESH_WORKSPACE_CHECKPOINT_ROLLBACK_PATH,
          handleOperation("write", WorkspaceTargetRollbackRequestSchema, (input) =>
            localTarget.rollback(input),
          ),
        ),
        HttpRouter.add(
          "POST",
          MESH_WORKSPACE_CHECKPOINT_DELETE_REFS_PATH,
          handleOperation("write", WorkspaceTargetDeleteRefsRequestSchema, (input) =>
            localTarget.deleteRefs(input).pipe(Effect.as({ ok: true as const })),
          ),
        ),
      );
    }),
  );

export const layer = makeLayer();
