import { expect, it } from "@effect/vitest";
import { EnvironmentId, OrchestratorMcpFailure, ProjectId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as PeerMcpClient from "./PeerMcpClient.ts";
import * as PeerProjectOperations from "./PeerProjectOperations.ts";

it.effect("reads a project from an older peer that does not advertise editor routes", () =>
  Effect.gen(function* () {
    const project = { id: ProjectId.make("project"), workspaceRoot: "/work/project" };
    const call = ((input: { tool: string }) =>
      input.tool === "t3_project_read"
        ? Effect.succeed(project)
        : Effect.fail(
            new OrchestratorMcpFailure({ code: "invalid_request", message: "unsupported" }),
          )) as PeerMcpClient.PeerMcpClient["Service"]["call"];
    const result = yield* PeerProjectOperations.read({
      environmentId: EnvironmentId.make("peer"),
      projectId: project.id,
    }).pipe(Effect.provideService(PeerMcpClient.PeerMcpClient, { call }));
    expect(result).toEqual({ project, remoteOpenTargets: [] });
  }),
);
