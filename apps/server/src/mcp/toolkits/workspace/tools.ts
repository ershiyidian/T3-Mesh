import {
  CodexNativeTool,
  EnvironmentId,
  MeshMediaId,
  NonNegativeInt,
  OrchestratorMcpEnvironmentTarget,
  OrchestratorMcpFailure,
  ProjectId,
  ProjectReadFileInput,
  ProjectReadFileResult,
  ProjectWriteFileInput,
  ProjectWriteFileResult,
  TrimmedNonEmptyString,
  WorkspaceProcessAction,
  WorkspaceProcessSnapshot,
  WorkspaceProcessStart,
  WorkspaceSandbox,
  WorkspaceDirectoryEntry,
  WorkspacePathMetadata,
} from "@t3tools/contracts";
import { Tool, Toolkit } from "effect/ai";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderInstanceRegistry from "../../../provider/ProviderInstanceRegistry.ts";
import * as WorkspaceFileSystem from "../../../workspace/WorkspaceFileSystem.ts";
import * as WorkspaceTransfer from "../../../workspace/WorkspaceTransfer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as MeshFederation from "../../MeshFederation.ts";

const workspaceTools = {
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ProjectService.ProjectService,
    FileSystem.FileSystem,
    ProviderInstanceRegistry.ProviderInstanceRegistry,
    WorkspaceFileSystem.WorkspaceFileSystem,
  ],
};
const workspaceTarget = {
  workspace: MeshFederation.WorkspaceHandleParam,
  environmentId: OrchestratorMcpEnvironmentTarget,
  projectId: Schema.optionalKey(ProjectId),
};
const workspaceFileTarget = {
  ...workspaceTarget,
  relativePath: ProjectReadFileInput.fields.relativePath,
};
const WorkspaceReadTool = Tool.make("t3_workspace_read_file", {
  ...workspaceTools,
  description: "Read a UTF-8 file up to 1 MiB inside a project on the chosen environment.",
  parameters: Schema.Struct(workspaceFileTarget),
  success: ProjectReadFileResult,
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

const WorkspaceInspectTool = Tool.make("t3_workspace_inspect", {
  ...workspaceTools,
  description:
    "List direct children of a workspace directory or inspect the resolved path's metadata. Omit relativePath for the project root. Use nextOffset to request another page.",
  parameters: Schema.Struct({
    ...workspaceTarget,
    relativePath: Schema.optionalKey(ProjectReadFileInput.fields.relativePath),
    operation: Schema.Literals(["list", "metadata"]),
    offset: Schema.optionalKey(NonNegativeInt),
    limit: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 500 }))),
  }),
  success: Schema.Struct({
    relativePath: Schema.String,
    entries: Schema.optionalKey(Schema.Array(WorkspaceDirectoryEntry)),
    nextOffset: Schema.optionalKey(Schema.NullOr(NonNegativeInt)),
    metadata: Schema.optionalKey(WorkspacePathMetadata),
  }),
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);
const WorkspaceWriteTool = Tool.make("t3_workspace_write_file", {
  ...workspaceTools,
  description:
    "Write or replace a UTF-8 file up to 1 MiB inside a project on the chosen environment.",
  parameters: Schema.Struct({
    ...workspaceFileTarget,
    contents: ProjectWriteFileInput.fields.contents,
  }),
  success: ProjectWriteFileResult,
}).annotate(Tool.Destructive, true);

const workspaceSandbox = Schema.optionalKey(WorkspaceSandbox);
const workspaceExecResult = Schema.Struct({
  exitCode: Schema.Int,
  stdout: Schema.String,
  stderr: Schema.String,
});
const WorkspaceExecTool = Tool.make("t3_workspace_exec", {
  ...workspaceTools,
  description:
    "Run a bounded command with the selected project's Codex. Pass the executable and arguments separately. For continuous commands use t3_workspace_process_start.",
  parameters: Schema.Struct({
    ...workspaceTarget,
    command: Schema.TupleWithRest(Schema.Tuple([TrimmedNonEmptyString]), [Schema.String]),
    sandbox: workspaceSandbox,
    timeoutMs: Schema.optionalKey(
      Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 60_000 })),
    ),
    outputBytesCap: Schema.optionalKey(
      Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 65_536 })),
    ),
  }),
  success: workspaceExecResult,
}).annotate(Tool.Destructive, true);

const WorkspaceApplyPatchTool = Tool.make("t3_workspace_apply_patch", {
  ...workspaceTools,
  description:
    "Apply a Codex patch in the selected project with the installed Codex patch tool. Pass the full patch with Begin Patch and End Patch markers.",
  parameters: Schema.Struct({
    ...workspaceTarget,
    patch: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(8192)),
    sandbox: workspaceSandbox,
  }),
  success: workspaceExecResult,
}).annotate(Tool.Destructive, true);

const WorkspaceTransferTool = Tool.make("t3_workspace_transfer", {
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    WorkspaceTransfer.WorkspaceTransfer,
  ],
  description:
    "Copy one file between projects on local or linked environments. The destination is replaced after the whole file arrives. Reuse clientRequestId when retrying the same transfer.",
  parameters: WorkspaceTransfer.WorkspaceTransferInput,
  success: WorkspaceTransfer.WorkspaceTransferResult,
}).annotate(Tool.Destructive, true);

const WorkspaceProcessStartTool = Tool.make("t3_workspace_process_start", {
  ...workspaceTools,
  description:
    "Start a live Codex command or terminal in a project and return its processId. Use the same environment and project with t3_workspace_process. Pass command arguments separately and reuse clientRequestId when retrying. Windows streaming requires explicitly approved full-access mode.",
  parameters: Schema.Struct({ ...workspaceTarget, ...WorkspaceProcessStart.fields }),
  success: WorkspaceProcessSnapshot,
}).annotate(Tool.Destructive, true);

const WorkspaceProcessTool = Tool.make("t3_workspace_process", {
  ...workspaceTools,
  description:
    "Read, write, resize or terminate a live process on its original project and environment. Pass the returned stdoutCursor and stderrCursor to continue reading without repeated output. read accepts an optional waitMs.",
  parameters: Schema.Struct({
    ...workspaceTarget,
    processId: TrimmedNonEmptyString,
    operation: WorkspaceProcessAction,
  }),
  success: WorkspaceProcessSnapshot,
}).annotate(Tool.Destructive, true);

const WorkspaceNativeToolsTool = Tool.make("t3_workspace_codex_tools", {
  ...workspaceTools,
  description:
    "Get the current Codex native tool names and argument schemas from the selected project's environment.",
  parameters: Schema.Struct(workspaceTarget),
  success: Schema.Struct({ tools: Schema.Array(CodexNativeTool) }),
}).annotate(Tool.Readonly, true);

export const WorkspaceNativeCallTool = Tool.make("t3_workspace_codex_call", {
  ...workspaceTools,
  description:
    "Execute one native Codex tool on the selected project's environment. Use a JSON object for function tools or raw text for custom tools. Call write_stdin on the same environment, project and sandbox as the original exec_command.",
  parameters: Schema.Struct({
    ...workspaceTarget,
    name: TrimmedNonEmptyString,
    arguments: Schema.Union([Schema.Record(Schema.String, Schema.Json), Schema.String]),
    sandbox: workspaceSandbox,
  }),
  success: Schema.Struct({
    output: Schema.Json,
    meshMedia: Schema.optionalKey(
      Schema.Struct({
        mediaId: MeshMediaId,
        ownerEnvironmentId: EnvironmentId,
        mimeType: Schema.String,
        byteLength: Schema.Number,
        fileName: Schema.optionalKey(Schema.String),
        url: Schema.String,
        originalPath: Schema.String,
      }),
    ),
  }),
}).annotate(Tool.Destructive, true);

const MeshCatalogTool = Tool.make("t3_mesh_catalog", {
  description:
    "List all online/offline T3 Mesh nodes and unified workspace handles (node/project) in one call. Pass a returned workspace handle to any workspace or Codex tool instead of environmentId + projectId.",
  parameters: Schema.Struct({
    includeResources: Schema.optionalKey(Schema.Boolean),
  }),
  success: MeshFederation.MeshCatalogResultSchema,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [McpInvocationContext.McpInvocationContext, MeshFederation.MeshFederation],
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

export const WorkspaceToolkit = Toolkit.make(
  MeshCatalogTool,
  WorkspaceNativeToolsTool,
  WorkspaceNativeCallTool,
  WorkspaceReadTool,
  WorkspaceInspectTool,
  WorkspaceWriteTool,
  WorkspaceExecTool,
  WorkspaceApplyPatchTool,
  WorkspaceTransferTool,
  WorkspaceProcessStartTool,
  WorkspaceProcessTool,
);
