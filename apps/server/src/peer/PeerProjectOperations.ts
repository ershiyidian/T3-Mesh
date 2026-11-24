import {
  type EnvironmentId,
  type FilesystemBrowseInput,
  FilesystemBrowseResult,
  Project,
  ProjectCreateNewResult,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as PeerMcpClient from "./PeerMcpClient.ts";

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
