import * as FetchHttpClient from "effect/http/FetchHttpClient";
import type { ScopedProjectRef } from "@t3tools/contracts";
import * as Digest from "effect/crypto/Digest";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as SqlClient from "effect/sql/SqlClient";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as MeshWorkspaceCheckpoint from "../orchestration-v2/MeshWorkspaceCheckpointService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ProjectService from "../project/ProjectService.ts";
import {
  MESH_WORKSPACE_CHECKPOINT_CAPTURE_AND_DIFF_PATH,
  MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH,
  MESH_WORKSPACE_CHECKPOINT_DELETE_REFS_PATH,
  MESH_WORKSPACE_CHECKPOINT_DIFF_PATH,
  MESH_WORKSPACE_CHECKPOINT_ROLLBACK_PATH,
  resolveLocalProjectWorkspaceCwd,
  WorkspaceTargetBaselineResponseSchema,
  WorkspaceTargetCaptureResponseSchema,
  WorkspaceTargetDeleteRefsResponseSchema,
  WorkspaceTargetDiffResponseSchema,
  WorkspaceTargetErrorResponseSchema,
  WorkspaceTargetRollbackResponseSchema,
} from "./MeshWorkspaceCheckpointProtocol.ts";

const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;

export interface MeshWorkspaceCheckpointTransportOptions {
  readonly requestTimeoutMs?: number;
}

const decodeErrorResponse = Schema.decodeUnknownOption(WorkspaceTargetErrorResponseSchema);

function mapHttpFailureReason(
  status: number,
  parsedReason?: MeshWorkspaceCheckpoint.WorkspaceTargetTransportError["reason"],
): MeshWorkspaceCheckpoint.WorkspaceTargetTransportError["reason"] {
  if (status === 404) return "project-not-found";
  if (status === 502 || status === 503 || status === 504) return "offline";
  return parsedReason ?? "transport-error";
}

export const makeLayer = (
  options?: MeshWorkspaceCheckpointTransportOptions,
): Layer.Layer<
  MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointTransport,
  never,
  | ServerEnvironment.ServerEnvironment
  | ProjectService.ProjectService
  | CheckpointStore.CheckpointStore
  | FileSystem.FileSystem
  | HttpClient.HttpClient
> =>
  Layer.effect(
    MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointTransport,
    Effect.gen(function* () {
      const serverEnvironment = yield* ServerEnvironment.ServerEnvironment;
      const projectService = yield* ProjectService.ProjectService;
      const httpClient = yield* HttpClient.HttpClient;
      const peerLinksOption = yield* Effect.serviceOption(PeerLinks.PeerLinks);
      const selfEnvironmentId = yield* serverEnvironment.getEnvironmentId;
      const timeoutDuration = Duration.millis(
        options?.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
      );

      const localTarget = yield* MeshWorkspaceCheckpoint.makeLocalWorkspaceCheckpointTarget({
        ownerEnvironmentId: selfEnvironmentId,
        resolveCwd: (target) =>
          resolveLocalProjectWorkspaceCwd({
            ownerEnvironmentId: selfEnvironmentId,
            projectService,
            target,
          }),
      });

      const callRemote = Effect.fn("MeshWorkspaceCheckpointTransport.callRemote")(function* <A>(
        target: ScopedProjectRef,
        path: string,
        payload: unknown,
        responseSchema: Schema.Decoder<A>,
      ) {
        if (Option.isNone(peerLinksOption)) {
          return yield* new MeshWorkspaceCheckpoint.WorkspaceTargetTransportError({
            environmentId: target.environmentId,
            projectId: target.projectId,
            reason: "offline",
            detail: "PeerLinks service is unavailable.",
          });
        }
        const resolved = yield* peerLinksOption.value.resolve(target.environmentId).pipe(
          Effect.mapError(
            (cause) =>
              new MeshWorkspaceCheckpoint.WorkspaceTargetTransportError({
                environmentId: target.environmentId,
                projectId: target.projectId,
                reason: "offline",
                detail: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          ),
        );
        const endpoint = `${resolved.url.replace(/\/+$/, "")}${path}`;
        const request = HttpClientRequest.post(endpoint).pipe(
          HttpClientRequest.setHeader("authorization", `Bearer ${resolved.token}`),
          HttpClientRequest.setHeader("accept", "application/json"),
          HttpClientRequest.setBody(HttpBody.jsonUnsafe(payload)),
        );
        const response = yield* httpClient.execute(request).pipe(
          Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
          Effect.timeout(timeoutDuration),
          Effect.mapError(
            (cause) =>
              new MeshWorkspaceCheckpoint.WorkspaceTargetTransportError({
                environmentId: target.environmentId,
                projectId: target.projectId,
                reason: "unreachable",
                detail: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          ),
        );
        const bodyJson = yield* response.json.pipe(Effect.orElseSucceed(() => null));
        if (response.status >= 400) {
          const parsedError = decodeErrorResponse(bodyJson);
          const reason = mapHttpFailureReason(
            response.status,
            Option.isSome(parsedError) ? parsedError.value.reason : undefined,
          );
          const detail = Option.isSome(parsedError)
            ? parsedError.value.error
            : `Remote checkpoint host returned HTTP ${response.status}.`;
          return yield* new MeshWorkspaceCheckpoint.WorkspaceTargetTransportError({
            environmentId: target.environmentId,
            projectId: target.projectId,
            reason,
            detail,
          });
        }
        return yield* Schema.decodeEffect(responseSchema)(bodyJson).pipe(
          Effect.mapError(
            (cause) =>
              new MeshWorkspaceCheckpoint.WorkspaceTargetTransportError({
                environmentId: target.environmentId,
                projectId: target.projectId,
                reason: "transport-error",
                detail: "Remote checkpoint host returned an invalid response payload.",
                cause,
              }),
          ),
        );
      });

      const captureBaseline: MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointTransportShape["captureBaseline"] =
        (request) =>
          request.target.environmentId === selfEnvironmentId
            ? localTarget.captureBaseline(request)
            : callRemote(
                request.target,
                MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH,
                request,
                WorkspaceTargetBaselineResponseSchema,
              );

      const captureAndDiff: MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointTransportShape["captureAndDiff"] =
        (request) =>
          request.target.environmentId === selfEnvironmentId
            ? localTarget.captureAndDiff(request)
            : callRemote(
                request.target,
                MESH_WORKSPACE_CHECKPOINT_CAPTURE_AND_DIFF_PATH,
                request,
                WorkspaceTargetCaptureResponseSchema,
              );

      const diff: MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointTransportShape["diff"] = (
        request,
      ) =>
        request.target.environmentId === selfEnvironmentId
          ? localTarget.diff(request)
          : callRemote(
              request.target,
              MESH_WORKSPACE_CHECKPOINT_DIFF_PATH,
              request,
              WorkspaceTargetDiffResponseSchema,
            );

      const rollback: MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointTransportShape["rollback"] = (
        request,
      ) =>
        request.target.environmentId === selfEnvironmentId
          ? localTarget.rollback(request)
          : callRemote(
              request.target,
              MESH_WORKSPACE_CHECKPOINT_ROLLBACK_PATH,
              request,
              WorkspaceTargetRollbackResponseSchema,
            );

      const deleteRefs: MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointTransportShape["deleteRefs"] =
        (request) =>
          request.target.environmentId === selfEnvironmentId
            ? localTarget.deleteRefs(request)
            : callRemote(
                request.target,
                MESH_WORKSPACE_CHECKPOINT_DELETE_REFS_PATH,
                request,
                WorkspaceTargetDeleteRefsResponseSchema,
              ).pipe(Effect.asVoid);

      return {
        ownerEnvironmentId: selfEnvironmentId,
        captureBaseline,
        captureAndDiff,
        diff,
        rollback,
        deleteRefs,
      } satisfies MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointTransportShape;
    }),
  );

export const layer = makeLayer();

export const layerService: Layer.Layer<
  MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointService,
  never,
  | ServerEnvironment.ServerEnvironment
  | ProjectService.ProjectService
  | CheckpointStore.CheckpointStore
  | FileSystem.FileSystem
  | HttpClient.HttpClient
  | Digest.Digest
  | SqlClient.SqlClient
> = MeshWorkspaceCheckpoint.layer.pipe(Layer.provide(layer));
