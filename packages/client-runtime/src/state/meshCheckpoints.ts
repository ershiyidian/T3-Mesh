import type {
  EnvironmentId,
  MeshCheckpointBackupRestoreInput,
  MeshCheckpointBackupTarget,
  MeshOfflineThreadForkInput,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import type { HttpClient } from "effect/http";
import { Atom } from "effect/reactivity";
import * as Result from "effect/Result";
import type { EnvironmentRegistry } from "../connection/registry.ts";
import { executeConnectedEnvironmentHttpRequest } from "./environmentHttpAuth.ts";
import { createEnvironmentCommand, createEnvironmentQueryAtomFamily } from "./runtime.ts";

const metadataTimeoutMs = 8_000;

export interface MeshPlannedHandoffExecuteInput {
  readonly threadId: ThreadId;
  readonly targetEnvironmentId: EnvironmentId;
  readonly targetProjectId: ProjectId;
  readonly handoffId: string;
}

export interface MeshPlannedHandoffAbortInput {
  readonly threadId: ThreadId;
  readonly handoffId: string;
}

export function createMeshCheckpointEnvironmentAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | HttpClient.HttpClient | R, E>,
) {
  return {
    target: createEnvironmentQueryAtomFamily(runtime, {
      label: "environment-data:checkpoint:target",
      staleTimeMs: 0,
      execute: (threadId: ThreadId) =>
        executeConnectedEnvironmentHttpRequest({
          group: "meshContinuation",
          method: "GET",
          url: (urls) => urls.getBackupTarget({ params: { threadId } }),
          timeoutMs: metadataTimeoutMs,
          request: ({ client, headers }) =>
            client.getBackupTarget({ headers, params: { threadId } }),
        }),
    }),
    backups: createEnvironmentQueryAtomFamily(runtime, {
      label: "environment-data:checkpoint:backups",
      staleTimeMs: 0,
      execute: (_input: null) =>
        executeConnectedEnvironmentHttpRequest({
          group: "meshContinuation",
          method: "GET",
          url: (urls) => urls.listBackups(),
          timeoutMs: metadataTimeoutMs,
          request: ({ client, headers }) => client.listBackups({ headers }),
        }),
    }),
    setTarget: createEnvironmentCommand(runtime, {
      label: "environment-data:checkpoint:set-target",
      execute: (payload: MeshCheckpointBackupTarget) =>
        executeConnectedEnvironmentHttpRequest({
          group: "meshContinuation",
          method: "PUT",
          url: (urls) => urls.setBackupTarget(),
          timeoutMs: metadataTimeoutMs,
          request: ({ client, headers }) => client.setBackupTarget({ headers, payload }),
        }),
    }),
    restore: createEnvironmentCommand(runtime, {
      label: "environment-data:checkpoint:restore",
      concurrency: {
        mode: "singleFlight",
        key: ({ environmentId, input }) => JSON.stringify([environmentId, input.id]),
      },
      execute: (payload: MeshCheckpointBackupRestoreInput) =>
        executeConnectedEnvironmentHttpRequest({
          group: "meshContinuation",
          method: "POST",
          url: (urls) => urls.restoreBackup(),
          timeoutMs: 180_000,
          request: ({ client, headers }) =>
            client.restoreBackup({ headers, payload }).pipe(
              Effect.map(Result.succeed),
              Effect.catchTags({
                MeshContinuationError: (error) => Effect.succeed(Result.fail(error)),
              }),
            ),
        }).pipe(Effect.flatMap(Effect.fromResult)),
    }),
    discard: createEnvironmentCommand(runtime, {
      label: "environment-data:checkpoint:discard",
      execute: (id: string) =>
        executeConnectedEnvironmentHttpRequest({
          group: "meshContinuation",
          method: "POST",
          url: (urls) => urls.discardBackup(),
          timeoutMs: metadataTimeoutMs,
          request: ({ client, headers }) => client.discardBackup({ headers, payload: { id } }),
        }),
    }),
    forkOffline: createEnvironmentCommand(runtime, {
      label: "environment-data:checkpoint:fork-offline",
      execute: (payload: MeshOfflineThreadForkInput) =>
        executeConnectedEnvironmentHttpRequest({
          group: "meshContinuation",
          method: "POST",
          url: (urls) => urls.forkOfflineThread(),
          timeoutMs: 60_000,
          request: ({ client, headers }) =>
            client.forkOfflineThread({ headers, payload }).pipe(
              Effect.map(Result.succeed),
              Effect.catchTags({
                MeshContinuationError: (error) => Effect.succeed(Result.fail(error)),
              }),
            ),
        }).pipe(Effect.flatMap(Effect.fromResult)),
    }),
    executePlannedHandoff: createEnvironmentCommand(runtime, {
      label: "environment-data:checkpoint:execute-planned-handoff",
      concurrency: {
        mode: "singleFlight",
        key: ({ environmentId, input }) =>
          JSON.stringify([environmentId, input.threadId, input.handoffId]),
      },
      execute: (payload: MeshPlannedHandoffExecuteInput) =>
        executeConnectedEnvironmentHttpRequest({
          group: "meshContinuation",
          method: "POST",
          url: (urls) => urls.executePlannedHandoff(),
          timeoutMs: 180_000,
          request: ({ client, headers }) =>
            client.executePlannedHandoff({ headers, payload }).pipe(
              Effect.map(Result.succeed),
              Effect.catchTags({
                MeshContinuationError: (error) => Effect.succeed(Result.fail(error)),
              }),
            ),
        }).pipe(Effect.flatMap(Effect.fromResult)),
    }),
    abortPlannedHandoff: createEnvironmentCommand(runtime, {
      label: "environment-data:checkpoint:abort-planned-handoff",
      execute: (payload: MeshPlannedHandoffAbortInput) =>
        executeConnectedEnvironmentHttpRequest({
          group: "meshContinuation",
          method: "POST",
          url: (urls) => urls.abortPlannedHandoff(),
          timeoutMs: 30_000,
          request: ({ client, headers }) =>
            client.abortPlannedHandoff({ headers, payload }).pipe(
              Effect.map(Result.succeed),
              Effect.catchTags({
                MeshContinuationError: (error) => Effect.succeed(Result.fail(error)),
              }),
            ),
        }).pipe(Effect.flatMap(Effect.fromResult)),
    }),
    replicatedThread: createEnvironmentQueryAtomFamily(runtime, {
      label: "environment-data:checkpoint:replicated-thread",
      staleTimeMs: 5_000,
      execute: (input: {
        readonly originEnvironmentId: EnvironmentId;
        readonly threadId: ThreadId;
      }) =>
        executeConnectedEnvironmentHttpRequest({
          group: "meshContinuation",
          method: "GET",
          url: (urls) =>
            urls.replicatedThreadSnapshot({
              params: { environmentId: input.originEnvironmentId, threadId: input.threadId },
            }),
          timeoutMs: metadataTimeoutMs,
          request: ({ client, headers }) =>
            client.replicatedThreadSnapshot({
              headers,
              params: { environmentId: input.originEnvironmentId, threadId: input.threadId },
            }),
        }),
    }),
  };
}
