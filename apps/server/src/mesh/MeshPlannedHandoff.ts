import type { ThreadId, ProjectId, EnvironmentId, MeshContinuationError } from "@t3tools/contracts";
import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";
import type { PlannedHandoffResult } from "./MeshWriterHandoffService.ts";

interface RequestIdentity {
  readonly threadId: ThreadId;
  readonly handoffId: string;
}
export class MeshPlannedHandoff extends Context.Service<
  MeshPlannedHandoff,
  {
    readonly execute: (
      input: RequestIdentity & {
        readonly targetProjectId: ProjectId;
        readonly targetEnvironmentId: EnvironmentId;
      },
    ) => Effect.Effect<PlannedHandoffResult, MeshContinuationError>;
    readonly abort: (input: RequestIdentity) => Effect.Effect<void, MeshContinuationError>;
  }
>()("t3/mesh/MeshPlannedHandoff") {}
