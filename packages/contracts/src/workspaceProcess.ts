import * as Schema from "effect/Schema";
import { NonNegativeInt, TrimmedNonEmptyString } from "./baseSchemas.ts";
import { OrchestratorMcpClientRequestId } from "./orchestratorMcp.ts";
import { TerminalResizeInput } from "./terminal.ts";

export const WorkspaceSandbox = Schema.Literals(["workspace-write", "full-access"]);

export const CodexNativeTool = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("function"),
    name: Schema.String,
    description: Schema.optionalKey(Schema.String),
    parameters: Schema.Json,
  }),
  Schema.Struct({
    type: Schema.Literal("custom"),
    name: Schema.String,
    description: Schema.optionalKey(Schema.String),
    format: Schema.optionalKey(Schema.Json),
  }),
]);
export type CodexNativeTool = typeof CodexNativeTool.Type;

const TerminalSize = Schema.Struct({
  rows: TerminalResizeInput.fields.rows,
  cols: TerminalResizeInput.fields.cols,
});

export const WorkspaceProcessStart = Schema.Struct({
  clientRequestId: OrchestratorMcpClientRequestId,
  command: Schema.TupleWithRest(Schema.Tuple([TrimmedNonEmptyString]), [Schema.String]),
  sandbox: Schema.optionalKey(WorkspaceSandbox),
  tty: Schema.optionalKey(Schema.Boolean),
  size: Schema.optionalKey(TerminalSize),
  timeoutMs: Schema.optionalKey(
    Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 3_600_000 })),
  ),
  outputBytesCap: Schema.optionalKey(
    Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 65_536 })),
  ),
});
export type WorkspaceProcessStart = typeof WorkspaceProcessStart.Type;

const OutputCursor = {
  stdoutCursor: Schema.optionalKey(NonNegativeInt),
  stderrCursor: Schema.optionalKey(NonNegativeInt),
};

export const WorkspaceProcessAction = Schema.Union([
  Schema.Struct({
    ...OutputCursor,
    action: Schema.Literal("read"),
    waitMs: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 10_000 }))),
  }),
  Schema.Struct({
    ...OutputCursor,
    action: Schema.Literal("write"),
    text: Schema.optionalKey(Schema.NonEmptyString.check(Schema.isMaxLength(8192))),
    closeStdin: Schema.optionalKey(Schema.Boolean),
  }),
  Schema.Struct({ ...OutputCursor, action: Schema.Literal("resize"), size: TerminalSize }),
  Schema.Struct({ ...OutputCursor, action: Schema.Literal("terminate") }),
]);
export type WorkspaceProcessAction = typeof WorkspaceProcessAction.Type;

export const WorkspaceProcessSnapshot = Schema.Struct({
  processId: Schema.String,
  phase: Schema.Literals(["starting", "running", "exited", "failed"]),
  stdout: Schema.String,
  stderr: Schema.String,
  stdoutCursor: NonNegativeInt,
  stderrCursor: NonNegativeInt,
  stdoutTruncated: Schema.Boolean,
  stderrTruncated: Schema.Boolean,
  exitCode: Schema.NullOr(Schema.Int),
  error: Schema.NullOr(Schema.String),
});
export type WorkspaceProcessSnapshot = typeof WorkspaceProcessSnapshot.Type;
