import {
  MESH_CODEX,
  OrchestratorMcpFailure,
  type ProjectId,
  type WorkspaceProcessAction,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { resolveGenericMediaForConsumer } from "../../../mesh/MeshMediaAdapter.ts";
import * as Project from "../../../project/ProjectService.ts";
import * as ProviderInstanceRegistry from "../../../provider/ProviderInstanceRegistry.ts";
import {
  PROJECT_READ_FILE_MAX_BYTES,
  WorkspaceFileSystem,
} from "../../../workspace/WorkspaceFileSystem.ts";
import { WorkspaceTransfer } from "../../../workspace/WorkspaceTransfer.ts";
import { McpInvocationContext, type McpInvocationScope } from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as MeshFederation from "../../MeshFederation.ts";
import { readCaller, unavailable } from "../../threadAccess.ts";
import { mapMeshMediaAdapterError, resolveWorkspaceReadPath } from "./genericExecution.ts";
import { WorkspaceToolkit } from "./tools.ts";

const workspaceFileFailure = (error: { readonly message: string }) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message: error.message });

const encodeOwner = Schema.encodeSync(Schema.fromJsonString(Schema.Array(Schema.String)));
const processOwner = (scope: McpInvocationScope, projectId: ProjectId) => {
  const sender = scope.client?.senderThread;
  return encodeOwner(
    sender === undefined
      ? [scope.thread?.threadId ?? scope.requestNamespace, projectId]
      : [scope.requestNamespace, sender.environmentId, sender.threadId, projectId],
  );
};

const managedWorkspaceTools = Effect.gen(function* () {
  const registry = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const codex = yield* registry.getInstance(MESH_CODEX.instanceId);
  if (!codex?.enabled || !codex.workspaceTools)
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message: "Managed Codex workspace tools are unavailable on this environment.",
    });
  return codex.workspaceTools;
});

const requireProjectId = (projectId: ProjectId | undefined) =>
  projectId === undefined
    ? Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Pass workspace (from t3_mesh_catalog) or projectId.",
        }),
      )
    : Effect.succeed(projectId);

const resolveProjectCwd = Effect.fn("mcp.resolveProjectCwd")(function* (
  projectIdInput: ProjectId | undefined,
) {
  const projectId = yield* requireProjectId(projectIdInput);
  yield* readCaller();
  const projects = yield* Project.ProjectService;
  const project = yield* projects.getById(projectId).pipe(Effect.mapError(unavailable));
  if (Option.isNone(project))
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "The project was not found.",
    });
  return { projectId, cwd: project.value.workspaceRoot };
});

const resolveWorkspaceTools = Effect.fn("mcp.resolveWorkspaceTools")(function* (
  projectIdInput: ProjectId | undefined,
) {
  const { projectId, cwd } = yield* resolveProjectCwd(projectIdInput);
  return { projectId, cwd, tools: yield* managedWorkspaceTools };
});

const operateProcess = Effect.fn("mcp.operateWorkspaceProcess")(function* (
  input: {
    readonly projectId?: ProjectId;
    readonly processId: string;
    readonly operation: WorkspaceProcessAction;
  },
  recheck?: Effect.Effect<unknown, OrchestratorMcpFailure, never>,
) {
  const scope = yield* McpInvocationContext;
  const tools = yield* managedWorkspaceTools;
  const projectId = yield* requireProjectId(input.projectId);
  if (recheck !== undefined) {
    yield* recheck;
  }
  return yield* tools.processes
    .act(processOwner(scope, projectId), input.processId, input.operation)
    .pipe(Effect.mapError(workspaceFileFailure));
});

const resolveNativeTools = Effect.fn("mcp.resolveNativeTools")(function* (
  projectId: ProjectId | undefined,
) {
  const { projectId: resolvedId, cwd, tools } = yield* resolveWorkspaceTools(projectId);
  if (tools.native === undefined)
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message: "Native Codex tools are unavailable on this environment.",
    });
  return { projectId: resolvedId, cwd, native: tools.native };
});

const extractViewImagePath = (args: unknown): string | null => {
  if (!args || typeof args !== "object") return null;
  const argRec = args as Record<string, unknown>;
  if (typeof argRec.path === "string" && argRec.path.trim().length > 0) {
    return argRec.path.trim();
  }
  if (typeof argRec.file_path === "string" && argRec.file_path.trim().length > 0) {
    return argRec.file_path.trim();
  }
  return null;
};

const handleDirectViewImage = Effect.fn("mcp.handleDirectViewImage")(function* (input: {
  readonly projectId?: ProjectId;
  readonly arguments: unknown;
}) {
  const scope = yield* McpInvocationContext;
  const { cwd } = yield* resolveProjectCwd(input.projectId);
  const rawPath = extractViewImagePath(input.arguments);
  if (rawPath === null) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "view_image requires a non-empty path.",
    });
  }
  const { realTargetPath, relativePath } = yield* resolveWorkspaceReadPath(cwd, rawPath);
  const resolved = yield* resolveGenericMediaForConsumer({
    target: {
      kind: "workspace-file",
      ownerEnvironmentId: scope.environmentId,
      filePath: realTargetPath,
      source: "view_image",
    },
    materializeBytes: false,
  }).pipe(Effect.mapError(mapMeshMediaAdapterError));
  return {
    output: {
      ok: true,
      relativePath,
      mediaRef: resolved.media.url,
      mimeType: resolved.media.mimeType,
      byteLength: resolved.media.byteLength,
    },
    meshMedia: {
      mediaId: resolved.media.mediaId,
      ownerEnvironmentId: resolved.media.ownerEnvironmentId,
      mimeType: resolved.media.mimeType,
      byteLength: resolved.media.byteLength,
      ...(resolved.media.fileName ? { fileName: resolved.media.fileName } : {}),
      url: resolved.media.url,
      originalPath: rawPath,
    },
  };
});

export const layer = McpToolAccess.toLayer(WorkspaceToolkit, {
  t3_mesh_catalog: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const federation = yield* MeshFederation.MeshFederation;
      return yield* federation.catalog(
        input.includeResources === undefined
          ? undefined
          : { includeResources: input.includeResources },
      );
    }),
  ),
  t3_workspace_codex_tools: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const { cwd, native } = yield* resolveNativeTools(input.projectId);
      const tools = yield* native.tools(cwd).pipe(Effect.mapError(workspaceFileFailure));
      return { tools };
    }),
  ),
  t3_workspace_codex_call: McpToolAccess.either(
    (input) => input.name === "view_image",
    McpToolAccess.reads((input) => handleDirectViewImage(input)),
    McpToolAccess.writesEnvironment((input, check) =>
      Effect.gen(function* () {
        if (input.name === "apply_patch" && typeof input.arguments === "string") {
          const { cwd, tools } = yield* resolveWorkspaceTools(input.projectId);
          yield* check;
          const output = yield* tools
            .exec({
              cwd,
              patch: input.arguments,
              sandbox: input.sandbox ?? "full-access",
              timeoutMs: 15_000,
            })
            .pipe(Effect.mapError(workspaceFileFailure));
          return { output };
        }
        const scope = yield* McpInvocationContext;
        const { projectId, cwd, native } = yield* resolveNativeTools(input.projectId);
        yield* check;
        const output = yield* native
          .call({
            owner: processOwner(scope, projectId),
            cwd,
            sandbox: input.sandbox ?? "full-access",
            name: input.name,
            arguments: input.arguments,
          })
          .pipe(Effect.mapError(workspaceFileFailure));
        return { output };
      }),
    ),
  ),
  t3_workspace_inspect: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const { cwd, tools } = yield* resolveWorkspaceTools(input.projectId);
      const workspace = yield* WorkspaceFileSystem;
      const { realTargetPath, relativePath } = yield* workspace
        .resolveProjectRead({
          cwd,
          relativePath: input.relativePath ?? ".",
          allowRoot: true,
        })
        .pipe(Effect.mapError(workspaceFileFailure));
      if (input.operation === "metadata") {
        const { isFile, isDirectory, createdAtMs, modifiedAtMs } = yield* tools
          .metadata(realTargetPath)
          .pipe(Effect.mapError(workspaceFileFailure));
        return { relativePath, metadata: { isFile, isDirectory, createdAtMs, modifiedAtMs } };
      }
      const entries = yield* tools
        .listDirectory(realTargetPath)
        .pipe(Effect.mapError(workspaceFileFailure));
      const offset = input.offset ?? 0;
      const end = offset + (input.limit ?? 100);
      return {
        relativePath,
        entries: entries
          .toSorted((a, b) => a.fileName.localeCompare(b.fileName))
          .slice(offset, end),
        nextOffset: end < entries.length ? end : null,
      };
    }),
  ),
  t3_workspace_read_file: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const { cwd, tools } = yield* resolveWorkspaceTools(input.projectId);
      const workspace = yield* WorkspaceFileSystem;
      const { realTargetPath, relativePath } = yield* workspace
        .resolveProjectRead({ cwd, relativePath: input.relativePath })
        .pipe(Effect.mapError(workspaceFileFailure));
      const fs = yield* FileSystem.FileSystem;
      const stat = yield* fs.stat(realTargetPath).pipe(Effect.mapError(unavailable));
      if (stat.type !== "File" || stat.size > PROJECT_READ_FILE_MAX_BYTES)
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "The path must be a file of at most 1 MiB.",
        });
      const data = yield* tools.read(realTargetPath).pipe(Effect.mapError(workspaceFileFailure));
      const bytes = Buffer.from(data, "base64");
      const contents = yield* Effect.try({
        try: () => new TextDecoder("utf-8", { fatal: true }).decode(bytes),
        catch: () =>
          new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "The file is not UTF-8 text.",
          }),
      });
      return {
        relativePath,
        contents,
        byteLength: bytes.byteLength,
        exists: true,
        truncated: false,
      };
    }),
  ),
  t3_workspace_write_file: McpToolAccess.writesEnvironment((input, check) =>
    Effect.gen(function* () {
      const bytes = Buffer.from(input.contents, "utf-8");
      if (bytes.byteLength > PROJECT_READ_FILE_MAX_BYTES)
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "The file must be at most 1 MiB.",
        });
      const { cwd, tools } = yield* resolveWorkspaceTools(input.projectId);
      const workspace = yield* WorkspaceFileSystem;
      const { relativePath, realTargetPath } = yield* workspace
        .resolveProjectWrite({ cwd, relativePath: input.relativePath })
        .pipe(Effect.mapError(workspaceFileFailure));
      yield* check;
      yield* tools
        .write(realTargetPath, bytes.toString("base64"))
        .pipe(Effect.mapError(workspaceFileFailure));
      return { relativePath };
    }),
  ),
  t3_workspace_exec: McpToolAccess.writesEnvironment((input, check) =>
    Effect.gen(function* () {
      const { cwd, tools } = yield* resolveWorkspaceTools(input.projectId);
      yield* check;
      return yield* tools
        .exec({
          cwd,
          command: input.command,
          sandbox: input.sandbox ?? "full-access",
          timeoutMs: input.timeoutMs ?? 15_000,
          ...(input.outputBytesCap === undefined ? {} : { outputBytesCap: input.outputBytesCap }),
        })
        .pipe(Effect.mapError(workspaceFileFailure));
    }),
  ),
  t3_workspace_apply_patch: McpToolAccess.writesEnvironment((input, check) =>
    Effect.gen(function* () {
      const { cwd, tools } = yield* resolveWorkspaceTools(input.projectId);
      yield* check;
      return yield* tools
        .exec({
          cwd,
          patch: input.patch,
          sandbox: input.sandbox ?? "full-access",
          timeoutMs: 15_000,
        })
        .pipe(Effect.mapError(workspaceFileFailure));
    }),
  ),
  t3_workspace_transfer: McpToolAccess.writesEnvironment((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext;
      const transfer = yield* WorkspaceTransfer;
      return yield* transfer.copy(input, {
        environmentId: scope.environmentId,
        namespace: scope.requestNamespace,
        linkedEnvironments: scope.linkedEnvironments,
      });
    }),
  ),
  t3_workspace_process_start: McpToolAccess.writesEnvironment(({ projectId, ...input }, check) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext;
      const { projectId: resolvedId, cwd, tools } = yield* resolveWorkspaceTools(projectId);
      yield* check;
      return yield* tools.processes
        .start(processOwner(scope, resolvedId), cwd, input)
        .pipe(Effect.mapError(workspaceFileFailure));
    }),
  ),
  t3_workspace_process: McpToolAccess.either(
    (input) => input.operation.action === "read",
    McpToolAccess.reads((input) => readCaller().pipe(Effect.andThen(operateProcess(input)))),
    McpToolAccess.writesEnvironment((input, check) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext;
        const tools = yield* managedWorkspaceTools;
        const projectId = yield* requireProjectId(input.projectId);
        yield* check;
        return yield* tools.processes
          .act(processOwner(scope, projectId), input.processId, input.operation)
          .pipe(Effect.mapError(workspaceFileFailure));
      }),
    ),
  ),
});
