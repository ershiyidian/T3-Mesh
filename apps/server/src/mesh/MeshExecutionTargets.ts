import type { EnvironmentId, ScopedProjectRef, OrchestrationV2AppThread } from "@t3tools/contracts";
import type { ProviderExecutionEnvironment } from "@t3tools/provider-core/server/ProviderAdapter";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export class WorkspaceUnavailable extends Schema.TaggedError<WorkspaceUnavailable>()(
  "WorkspaceUnavailable",
  { message: Schema.String },
) {}

export class MeshExecutionTargets extends Context.Service<
  MeshExecutionTargets,
  {
    readonly resolve: (
      ref: ScopedProjectRef,
    ) => Effect.Effect<ProviderExecutionEnvironment, WorkspaceUnavailable>;
    readonly owner: EnvironmentId;
  }
>()("t3/mesh/MeshExecutionTargets") {}

export const resolveExecutionTargets = Effect.fn("MeshExecutionTargets.resolveSelection")(
  function* (
    directory: MeshExecutionTargets["Service"],
    thread: Pick<
      OrchestrationV2AppThread,
      "projectId" | "primaryWorkspace" | "additionalWorkspaces"
    >,
    cwd: string,
  ) {
    const home = { environmentId: directory.owner, projectId: thread.projectId };
    const primary = thread.primaryWorkspace ?? home;
    const selected = thread.additionalWorkspaces ?? [];
    const matches = (a: ScopedProjectRef, b: ScopedProjectRef) =>
      a.environmentId === b.environmentId && a.projectId === b.projectId;
    if (thread.primaryWorkspace && !selected.some((ref) => matches(ref, primary))) {
      return yield* new WorkspaceUnavailable({
        message: "The primary workspace is no longer selected.",
      });
    }
    const ordered = [primary, home, ...selected].filter(
      (ref, index, refs) => refs.findIndex((other) => matches(other, ref)) === index,
    );
    const resolved = yield* Effect.forEach(
      ordered,
      (ref, index) => {
        if (matches(ref, home))
          return Effect.succeed<ProviderExecutionEnvironment>({
            environmentId: directory.owner,
            cwd,
          });
        const target = directory.resolve(ref);
        return index === 0
          ? target
          : target.pipe(
              Effect.catch(() =>
                Effect.logWarning("Additional workspace unavailable", ref).pipe(
                  Effect.as(undefined),
                ),
              ),
            );
      },
      { concurrency: 4 },
    );
    return resolved.filter((target) => target !== undefined);
  },
);
