import * as GeneratedNamespaces from "./_generated/namespaces.gen.ts";
import * as ExperimentalSchema from "./_internal/experimental.ts";

export * from "./_generated/schema.gen.ts";
export * from "./rpc.ts";
export { v1 } from "./_generated/namespaces.gen.ts";
export {
  V2EnvironmentAddParams,
  V2EnvironmentAddParams__EnvironmentSkillsParams,
  V2EnvironmentAddResponse,
  V2ThreadEnvironmentAttachParams,
  V2ThreadEnvironmentAttachResponse,
  V2ThreadStartParams,
  V2TurnStartParams,
} from "./_internal/experimental.ts";

export const v2 = {
  ...GeneratedNamespaces.v2,
  EnvironmentAddParams: ExperimentalSchema.V2EnvironmentAddParams,
  EnvironmentAddResponse: ExperimentalSchema.V2EnvironmentAddResponse,
  ThreadEnvironmentAttachParams: ExperimentalSchema.V2ThreadEnvironmentAttachParams,
  ThreadEnvironmentAttachResponse: ExperimentalSchema.V2ThreadEnvironmentAttachResponse,
  ThreadStartParams: ExperimentalSchema.V2ThreadStartParams,
  TurnStartParams: ExperimentalSchema.V2TurnStartParams,
} as const;

// Mirrors codex_protocol::protocol::MAX_THREAD_GOAL_OBJECTIVE_CHARS, which the
// generated schema does not carry. Codex counts Unicode scalar values (Rust
// `chars()`), not UTF-16 code units.
export const MAX_THREAD_GOAL_OBJECTIVE_CHARS = 4_000;
