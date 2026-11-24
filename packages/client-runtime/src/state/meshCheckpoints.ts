import type {
  MeshCheckpointBackupRestoreInput,
  MeshCheckpointBackupTarget,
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
        }).pipe(
          Effect.flatMap((result) =>
            Result.isSuccess(result) ? Effect.succeed(result.success) : Effect.fail(result.failure),
          ),
        ),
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
  };
}
