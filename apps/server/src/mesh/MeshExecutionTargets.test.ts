import { EnvironmentId, ProjectId } from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { WorkspaceUnavailable, resolveExecutionTargets } from "./MeshExecutionTargets.ts";

const owner = EnvironmentId.make("laptop");
const projectId = ProjectId.make("work");
const s1 = { environmentId: EnvironmentId.make("s1"), projectId };
const s2 = { environmentId: EnvironmentId.make("s2"), projectId };

it.effect("orders by explicit primary and keeps remote paths scoped even when names collide", () =>
  Effect.gen(function* () {
    const result = yield* resolveExecutionTargets(
      {
        owner,
        resolve: (ref) => Effect.succeed({ environmentId: ref.environmentId, cwd: "/work" }),
      },
      { projectId, primaryWorkspace: s2, additionalWorkspaces: [s1, s2, s1] },
      "E:/tree",
    );
    assert.deepEqual(result, [
      { environmentId: "s2", cwd: "/work" },
      { environmentId: owner, cwd: "E:/tree" },
      { environmentId: "s1", cwd: "/work" },
    ]);
  }),
);

it.effect("does not substitute the host for an offline or stale primary", () =>
  Effect.gen(function* () {
    for (const selected of [[s1], [s2]]) {
      const error = yield* Effect.flip(
        resolveExecutionTargets(
          { owner, resolve: () => Effect.fail(new WorkspaceUnavailable({ message: "offline" })) },
          { projectId, primaryWorkspace: s2, additionalWorkspaces: selected },
          "E:/tree",
        ),
      );
      assert.equal(
        error.message,
        selected.includes(s2) ? "offline" : "The primary workspace is no longer selected.",
      );
    }
  }),
);

it.effect("keeps the primary usable when an additional node is offline", () =>
  Effect.gen(function* () {
    const targets = yield* resolveExecutionTargets(
      {
        owner,
        resolve: (ref) =>
          ref.environmentId === s1.environmentId
            ? Effect.fail(new WorkspaceUnavailable({ message: "offline" }))
            : Effect.succeed({ environmentId: ref.environmentId, cwd: "/work" }),
      },
      { projectId, primaryWorkspace: s2, additionalWorkspaces: [s1, s2] },
      "E:/tree",
    );
    assert.deepEqual(
      targets.map((t) => t.environmentId),
      ["s2", owner],
    );
  }),
);
