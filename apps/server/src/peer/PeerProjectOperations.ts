import {
  type EnvironmentId,
  type ProjectId,
  OrchestratorMcpFailure,
  type FilesystemBrowseInput,
  FilesystemBrowseResult,
  Project,
  ProjectCreateNewResult,
  RemoteOpenTarget,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as PeerMcpClient from "./PeerMcpClient.ts";

export const read = Effect.fn("PeerProjectOperations.read")(function* (input: {
  readonly environmentId: EnvironmentId;
  readonly projectId: ProjectId;
}) {
  const peer = yield* PeerMcpClient.PeerMcpClient;
  const [project, remoteOpenTargets] = yield* Effect.all(
    [
      peer
        .call({
          environmentId: input.environmentId,
          tool: "t3_project_read",
          arguments: { projectId: input.projectId },
          limits: { runtimeMode: "auto", interactionMode: "plan" },
          success: Project,
        })
        .pipe(
          Effect.timeoutOrElse({
            duration: "10 seconds",
            orElse: () =>
              Effect.fail(
                new OrchestratorMcpFailure({
                  code: "orchestration_error",
                  message: "The linked environment did not respond while loading the workspace.",
                }),
              ),
          }),
        ),
      peer
        .call({
          environmentId: input.environmentId,
          tool: "t3_environment_read",
          arguments: { includeRemoteOpenTargets: true },
          limits: { runtimeMode: "auto", interactionMode: "plan" },
          success: Schema.Struct({
            remoteOpenTargets: Schema.optionalKey(Schema.Array(RemoteOpenTarget)),
          }),
        })
        .pipe(
          Effect.timeoutOption("10 seconds"),
          Effect.map((result) => Option.getOrUndefined(result)),
          Effect.map((result) => result?.remoteOpenTargets ?? []),
          Effect.orElseSucceed(() => []),
        ),
    ],
    { concurrency: 2 },
  );
  return { project, remoteOpenTargets };
});

export const browse = Effect.fn("PeerProjectOperations.browse")(function* ({
  environmentId,
  ...input
}: FilesystemBrowseInput & { readonly environmentId: EnvironmentId }) {
  const peer = yield* PeerMcpClient.PeerMcpClient;
  return yield* peer.call({
    environmentId,
    tool: "t3_project_browse_folders",
    arguments: input,
    limits: { runtimeMode: "full-access", interactionMode: "default" },
    success: FilesystemBrowseResult,
  });
});

export const create = Effect.fn("PeerProjectOperations.create")(function* (input: {
  readonly environmentId: EnvironmentId;
  readonly name: string;
}) {
  const peer = yield* PeerMcpClient.PeerMcpClient;
  return yield* peer.call({
    environmentId: input.environmentId,
    tool: "t3_project_create_empty",
    arguments: { name: input.name },
    limits: { runtimeMode: "full-access", interactionMode: "default" },
    success: ProjectCreateNewResult,
  });
});

export const register = Effect.fn("PeerProjectOperations.register")(function* (input: {
  readonly environmentId: EnvironmentId;
  readonly title: string;
  readonly workspaceRoot: string;
}) {
  const peer = yield* PeerMcpClient.PeerMcpClient;
  return yield* peer.call({
    environmentId: input.environmentId,
    tool: "t3_project_create",
    arguments: { title: input.title, workspaceRoot: input.workspaceRoot },
    limits: { runtimeMode: "full-access", interactionMode: "default" },
    success: Project,
  });
});
