// @effect-diagnostics nodeBuiltinImport:off
import * as NodePath from "node:path";
import {
  EnvironmentId,
  MESH_MEDIA_ALLOWED_IMAGE_MIMES,
  MESH_MEDIA_MAX_BYTES,
  MeshMediaId,
  OrchestratorMcpEnvironmentTarget,
  OrchestratorMcpFailure,
  ProjectId,
  ProjectReadFileInput,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import { McpSchema, Tool, Toolkit } from "effect/ai";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import {
  formatGenericMcpImageResult,
  MeshMediaAdapterError,
  resolveGenericMediaForConsumer,
  type ResolveGenericMediaInput,
  type ResolvedGenericMedia,
} from "../../../mesh/MeshMediaAdapter.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import { WorkspaceFileSystem } from "../../../workspace/WorkspaceFileSystem.ts";
import { McpInvocationContext } from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as MeshFederation from "../../MeshFederation.ts";
import { readCaller, unavailable } from "../../threadAccess.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";

export const GENERIC_WORKSPACE_MCP_TOOLS = [
  "t3_mesh_catalog",
  "t3_workspace_inspect",
  "t3_workspace_read_file",
  "t3_workspace_write_file",
  "t3_workspace_exec",
  "t3_workspace_apply_patch",
  "t3_workspace_process_start",
  "t3_workspace_process",
  "t3_workspace_transfer",
  "t3_workspace_read_media",
] as const;

const MediaMimeSchema = Schema.Literals(MESH_MEDIA_ALLOWED_IMAGE_MIMES);

export const GenericMediaSummarySchema = Schema.Struct({
  mediaId: MeshMediaId,
  ownerEnvironmentId: EnvironmentId,
  mimeType: MediaMimeSchema,
  byteLength: Schema.Number,
  url: Schema.String,
  fileName: Schema.optionalKey(Schema.String),
});
export type GenericMediaSummary = typeof GenericMediaSummarySchema.Type;

export const WorkspaceReadMediaInputSchema = Schema.Struct({
  workspace: MeshFederation.WorkspaceHandleParam,
  environmentId: OrchestratorMcpEnvironmentTarget,
  projectId: Schema.optionalKey(ProjectId),
  relativePath: Schema.optionalKey(ProjectReadFileInput.fields.relativePath),
  mediaRef: Schema.optionalKey(TrimmedNonEmptyString),
  mediaId: Schema.optionalKey(MeshMediaId),
  ownerEnvironmentId: Schema.optionalKey(EnvironmentId),
  includeImage: Schema.optionalKey(Schema.Boolean),
  maxInlineBytes: Schema.optionalKey(
    Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: MESH_MEDIA_MAX_BYTES })),
  ),
});
export type WorkspaceReadMediaInput = typeof WorkspaceReadMediaInputSchema.Type;

export const WorkspaceReadMediaResultSchema = Schema.Struct({
  media: GenericMediaSummarySchema,
  inlineBytesMaterialized: Schema.Number,
  image: Schema.optionalKey(
    Schema.Struct({
      mimeType: MediaMimeSchema,
      dataBase64: Schema.String,
    }),
  ),
});
export type WorkspaceReadMediaResult = typeof WorkspaceReadMediaResultSchema.Type;

export const WorkspaceReadMediaTool = Tool.make("t3_workspace_read_media", {
  description:
    "Read a workspace image or resolve a mesh media reference directly without starting model inference. Set includeImage to false to return only the media reference.",
  parameters: WorkspaceReadMediaInputSchema,
  success: WorkspaceReadMediaResultSchema,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ProjectService.ProjectService,
    WorkspaceFileSystem,
  ],
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

export const WorkspaceMediaToolkit = Toolkit.make(WorkspaceReadMediaTool);

export const mapMeshMediaAdapterError = (error: MeshMediaAdapterError): OrchestratorMcpFailure =>
  new OrchestratorMcpFailure({
    code:
      error.code === "aborted" || error.code === "internal_error"
        ? "orchestration_error"
        : "invalid_request",
    message: error.message,
  });

export const resolveWorkspaceReadPath = Effect.fn("mcp.resolveWorkspaceReadPath")(function* (
  cwd: string,
  rawPath: string,
) {
  const trimmed = rawPath.trim();
  if (trimmed.length === 0) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "A non-empty workspace path is required.",
    });
  }
  const relativeCandidate = NodePath.isAbsolute(trimmed)
    ? NodePath.relative(cwd, trimmed)
    : trimmed;
  if (
    relativeCandidate.length === 0 ||
    relativeCandidate === ".." ||
    relativeCandidate.startsWith(`..${NodePath.sep}`) ||
    relativeCandidate.startsWith("../") ||
    NodePath.isAbsolute(relativeCandidate)
  ) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `Path "${trimmed}" resolves outside the project workspace.`,
    });
  }
  const workspace = yield* WorkspaceFileSystem;
  return yield* workspace
    .resolveProjectRead({ cwd, relativePath: relativeCandidate })
    .pipe(
      Effect.mapError(
        (error) => new OrchestratorMcpFailure({ code: "invalid_request", message: error.message }),
      ),
    );
});

export interface WorkspaceMediaRuntimeOptions {
  readonly rootDir?: string;
  readonly stateDir?: string;
  readonly signal?: AbortSignal;
  readonly fetchImpl?: typeof fetch;
  readonly onTransfer?: ResolveGenericMediaInput["onTransfer"];
  readonly peersOverride?: ResolveGenericMediaInput["peersOverride"];
  readonly resolveStoredMedia?: ResolveGenericMediaInput["resolveStoredMedia"];
  readonly resolveMedia?: typeof resolveGenericMediaForConsumer;
}

export const resolveWorkspaceMedia = Effect.fn("mcp.resolveWorkspaceMedia")(function* (
  input: Omit<WorkspaceReadMediaInput, "workspace" | "environmentId">,
  options: WorkspaceMediaRuntimeOptions = {},
) {
  const scope = yield* McpInvocationContext;
  yield* readCaller();

  const selectors = [
    input.relativePath !== undefined ? "relativePath" : null,
    input.mediaRef !== undefined ? "mediaRef" : null,
    input.mediaId !== undefined ? "mediaId" : null,
  ].filter((value): value is string => value !== null);

  if (selectors.length !== 1) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "Specify exactly one of relativePath, mediaRef, or mediaId.",
    });
  }

  let target: ResolveGenericMediaInput["target"];
  if (input.relativePath !== undefined) {
    if (input.projectId === undefined) {
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "Pass workspace (from t3_mesh_catalog) or projectId when reading relativePath.",
      });
    }
    const projects = yield* ProjectService.ProjectService;
    const project = yield* projects.getById(input.projectId).pipe(Effect.mapError(unavailable));
    if (Option.isNone(project)) {
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "The project was not found.",
      });
    }
    const { realTargetPath } = yield* resolveWorkspaceReadPath(
      project.value.workspaceRoot,
      input.relativePath,
    );
    target = {
      kind: "workspace-file",
      ownerEnvironmentId: scope.environmentId,
      filePath: realTargetPath,
      source: "t3_workspace_read_media",
    };
  } else if (input.mediaRef !== undefined) {
    target = {
      kind: "media-ref",
      ref: input.mediaRef,
    };
  } else {
    target = {
      kind: "media-id",
      mediaId: input.mediaId!,
      ...(input.ownerEnvironmentId === undefined
        ? {}
        : { ownerEnvironmentId: input.ownerEnvironmentId }),
    };
  }

  const resolver = options.resolveMedia ?? resolveGenericMediaForConsumer;
  const resolved = yield* resolver({
    target,
    materializeBytes: input.includeImage !== false,
    ...(input.maxInlineBytes === undefined ? {} : { maxInlineBytes: input.maxInlineBytes }),
    ...(options.rootDir === undefined ? {} : { rootDir: options.rootDir }),
    ...(options.stateDir === undefined ? {} : { stateDir: options.stateDir }),
    ...(options.signal === undefined ? {} : { signal: options.signal }),
    ...(options.fetchImpl === undefined ? {} : { fetchImpl: options.fetchImpl }),
    ...(options.onTransfer === undefined ? {} : { onTransfer: options.onTransfer }),
    ...(options.peersOverride === undefined ? {} : { peersOverride: options.peersOverride }),
    ...(options.resolveStoredMedia === undefined
      ? {}
      : { resolveStoredMedia: options.resolveStoredMedia }),
  }).pipe(Effect.mapError(mapMeshMediaAdapterError));

  return {
    media: resolved.media,
    inlineBytesMaterialized: resolved.inlineBytesMaterialized,
    ...(resolved.contentBlock === undefined
      ? {}
      : {
          image: {
            mimeType: resolved.contentBlock.mimeType,
            dataBase64: resolved.contentBlock.data,
          },
        }),
  } satisfies WorkspaceReadMediaResult;
});

export const makeWorkspaceMediaLayer = (options: WorkspaceMediaRuntimeOptions = {}) =>
  McpToolAccess.toLayer(WorkspaceMediaToolkit, {
    t3_workspace_read_media: McpToolAccess.reads((input) => resolveWorkspaceMedia(input, options)),
  });

export const layer = makeWorkspaceMediaLayer();

export const toMcpMediaCallToolResult = (
  result: WorkspaceReadMediaResult,
): McpSchema.CallToolResult => {
  const structured = {
    meshMedia: result.media,
    inlineBytesMaterialized: result.inlineBytesMaterialized,
  };
  return new McpSchema.CallToolResult({
    isError: false,
    structuredContent: structured,
    content: [
      { type: "text", text: JSON.stringify(structured) },
      ...(result.image === undefined
        ? []
        : [
            {
              type: "image" as const,
              data: new Uint8Array(Buffer.from(result.image.dataBase64, "base64")),
              mimeType: result.image.mimeType,
            },
          ]),
    ],
  });
};

export const formatResolvedGenericMediaCallToolResult = (
  resolved: ResolvedGenericMedia,
): McpSchema.CallToolResult => {
  const formatted = formatGenericMcpImageResult(resolved);
  const structured = {
    ...formatted.structuredContent,
    inlineBytesMaterialized: resolved.inlineBytesMaterialized,
  };
  return new McpSchema.CallToolResult({
    isError: false,
    structuredContent: structured,
    content: [
      { type: "text", text: JSON.stringify(structured) },
      ...formatted.content.map((block) => ({
        type: "image" as const,
        data: new Uint8Array(Buffer.from(block.data, "base64")),
        mimeType: block.mimeType,
      })),
    ],
  });
};
