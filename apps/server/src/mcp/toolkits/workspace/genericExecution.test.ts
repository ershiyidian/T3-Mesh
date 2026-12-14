// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { expect, it } from "@effect/vitest";
import { NodeFileSystem } from "@effect/platform-node";
import {
  EnvironmentId,
  MESH_CODEX,
  ProjectId,
  type WorkspaceProcessAction,
  type WorkspaceProcessSnapshot,
  type WorkspaceProcessStart,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import { configureMeshMediaPlane, ingestMeshMediaFile } from "../../../mesh/MeshMediaPlane.ts";
import { ProviderDriverError } from "../../../provider/Errors.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderInstanceRegistry from "../../../provider/ProviderInstanceRegistry.ts";
import * as WorkspaceFileSystem from "../../../workspace/WorkspaceFileSystem.ts";
import * as WorkspaceTransfer from "../../../workspace/WorkspaceTransfer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as McpToolAccessTestkit from "../../McpToolAccess.testkit.ts";
import * as MeshFederation from "../../MeshFederation.ts";
import {
  makeWorkspaceMediaLayer,
  resolveWorkspaceMedia,
  toMcpMediaCallToolResult,
  WorkspaceMediaToolkit,
} from "./genericExecution.ts";
import * as WorkspaceHandlers from "./handlers.ts";
import { WorkspaceToolkit } from "./tools.ts";

const envS1 = EnvironmentId.make("env-c5-s1");
const envS2 = EnvironmentId.make("env-c5-s2");
const projectS1 = ProjectId.make("proj-c5-s1");
const projectS2 = ProjectId.make("proj-c5-s2");

const pngHeader = (marker: number) =>
  Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, marker]);

const makeClientScope = (
  environmentId: EnvironmentId,
  access: "read-only" | "full-access",
): McpInvocationContext.McpInvocationScope => ({
  environmentId,
  requestNamespace: `client:${access}`,
  thread: undefined,
  client: { sessionId: `sess-${access}`, label: "ExternalClient", access },
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
});

const makeWorkspaceFileSystemMock = (roots: ReadonlyMap<string, string>) =>
  Layer.mock(WorkspaceFileSystem.WorkspaceFileSystem)({
    resolveProjectRead: ({
      cwd,
      relativePath,
    }: {
      readonly cwd: string;
      readonly relativePath: string;
    }) =>
      Effect.tryPromise({
        try: async () => {
          const resolvedRoot = await NodeFSP.realpath(roots.get(cwd) ?? cwd);
          const candidate = NodePath.resolve(resolvedRoot, relativePath);
          const resolvedTarget = await NodeFSP.realpath(candidate);
          const rel = NodePath.relative(resolvedRoot, resolvedTarget);
          if (rel.startsWith("..") || NodePath.isAbsolute(rel)) {
            throw new Error(`Path "${relativePath}" escapes workspace root.`);
          }
          return {
            relativePath: rel.replaceAll("\\", "/"),
            realTargetPath: resolvedTarget,
          };
        },
        catch: (error) =>
          new WorkspaceFileSystem.WorkspaceFilePathEscapeError({
            workspaceRoot: cwd,
            relativePath,
            resolvedWorkspaceRoot: cwd,
            resolvedPath: String(error),
          }),
      }),
  } as any);

it.effect(
  "executes commands, patches, interactive processes, and view_image without invoking Codex native inference",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const tempRoot = yield* Effect.promise(() =>
          NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-c5-exec-")),
        );
        const projectDir = NodePath.join(tempRoot, "repo-s1");
        yield* Effect.addFinalizer(() =>
          Effect.promise(async () => {
            await NodeFSP.rm(tempRoot, { recursive: true, force: true });
          }),
        );
        yield* Effect.promise(async () => {
          await NodeFSP.mkdir(projectDir, { recursive: true });
          await NodeFSP.writeFile(NodePath.join(projectDir, "chart.png"), pngHeader(0x11));
          await NodeFSP.writeFile(NodePath.join(tempRoot, "outside.png"), pngHeader(0x99));
        });
        configureMeshMediaPlane(tempRoot);

        let nativeCalls = 0;
        let nativeToolsProbes = 0;
        const execCalls: Array<unknown> = [];
        const processActions: Array<{
          readonly kind: string;
          readonly processId?: string;
          readonly action?: string;
        }> = [];
        const processSnapshots = new Map<string, WorkspaceProcessSnapshot>();

        const providerLayer = Layer.mock(ProviderInstanceRegistry.ProviderInstanceRegistry)({
          getInstance: (id) =>
            Effect.succeed(
              id === MESH_CODEX.instanceId
                ? ({
                    instanceId: MESH_CODEX.instanceId,
                    enabled: true,
                    workspaceTools: {
                      codexHome: tempRoot,
                      nativeThreadPath: () => Effect.succeed(null),
                      read: (filePath: string) =>
                        Effect.promise(async () =>
                          (await NodeFSP.readFile(filePath)).toString("base64"),
                        ),
                      write: () => Effect.void,
                      listDirectory: () => Effect.succeed([]),
                      metadata: () =>
                        Effect.succeed({
                          isFile: true,
                          isDirectory: false,
                          createdAtMs: 0,
                          modifiedAtMs: 0,
                        }),
                      exec: (input: unknown) =>
                        Effect.sync(() => {
                          execCalls.push(input);
                          return { exitCode: 0, stdout: "ok", stderr: "" };
                        }),
                      native: {
                        tools: () =>
                          Effect.sync(() => {
                            nativeToolsProbes += 1;
                            return [];
                          }),
                        call: () =>
                          Effect.suspend(() => {
                            nativeCalls += 1;
                            return Effect.fail(
                              new ProviderDriverError({
                                driver: MESH_CODEX.driver,
                                instanceId: MESH_CODEX.instanceId,
                                detail: "native inference must not be called",
                              }),
                            );
                          }),
                      },
                      processes: {
                        start: (_owner: string, _cwd: string, input: WorkspaceProcessStart) =>
                          Effect.sync(() => {
                            const snapshot: WorkspaceProcessSnapshot = {
                              processId: `proc-${input.clientRequestId}`,
                              phase: "running",
                              stdout: "started\n",
                              stderr: "",
                              stdoutCursor: 8,
                              stderrCursor: 0,
                              stdoutTruncated: false,
                              stderrTruncated: false,
                              exitCode: null,
                              error: null,
                            };
                            processSnapshots.set(snapshot.processId, snapshot);
                            processActions.push({ kind: "start", processId: snapshot.processId });
                            return snapshot;
                          }),
                        act: (
                          _owner: string,
                          processId: string,
                          operation: WorkspaceProcessAction,
                        ) =>
                          Effect.sync(() => {
                            processActions.push({
                              kind: "act",
                              processId,
                              action: operation.action,
                            });
                            const current = processSnapshots.get(processId)!;
                            const next: WorkspaceProcessSnapshot =
                              operation.action === "terminate"
                                ? { ...current, phase: "exited", exitCode: 0 }
                                : operation.action === "write"
                                  ? {
                                      ...current,
                                      stdout: `${current.stdout}${operation.text ?? ""}`,
                                      stdoutCursor:
                                        current.stdoutCursor + (operation.text?.length ?? 0),
                                    }
                                  : current;
                            processSnapshots.set(processId, next);
                            return next;
                          }),
                      },
                    },
                  } as any)
                : undefined,
            ),
        });

        const baseLayer = Layer.mergeAll(
          McpToolAccess.HandlersLayer.layer(WorkspaceHandlers.layer),
          McpToolAccessTestkit.liveThreadsLayer,
          providerLayer,
          NodeFileSystem.layer,
          makeWorkspaceFileSystemMock(new Map([[projectDir, projectDir]])),
          Layer.mock(WorkspaceTransfer.WorkspaceTransfer)({}),
          Layer.mock(MeshFederation.MeshFederation)({
            catalog: () =>
              Effect.succeed({
                gatewayEnvironmentId: envS1,
                nodes: [],
                workspaces: [],
              }),
          } as any),
          Layer.mock(ProjectService.ProjectService)({
            getById: (id: ProjectId) =>
              id === projectS1
                ? Effect.succeedSome({
                    id: projectS1,
                    title: "repo-s1",
                    workspaceRoot: projectDir,
                  } as any)
                : Effect.succeedNone,
          } as any),
        );

        const toolkit = yield* WorkspaceToolkit.pipe(Effect.provide(baseLayer));
        const runTool = <Name extends keyof (typeof WorkspaceToolkit)["tools"]>(
          name: Name,
          params: Parameters<typeof toolkit.handle<Name>>[1],
          scope: McpInvocationContext.McpInvocationScope,
        ) =>
          toolkit
            .handle(name, params)
            .pipe(
              Stream.unwrap,
              Stream.run(Sink.last()),
              Effect.flatMap(Effect.fromOption),
              Effect.provide(baseLayer),
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            );

        const fullAccess = makeClientScope(envS1, "full-access");
        const readOnly = makeClientScope(envS1, "read-only");

        const execRes = yield* runTool(
          "t3_workspace_exec",
          { projectId: projectS1, command: ["echo", "hi"] },
          fullAccess,
        );
        expect(execRes.isFailure).toBe(false);
        expect(execRes.result).toEqual({ exitCode: 0, stdout: "ok", stderr: "" });

        const patchRes = yield* runTool(
          "t3_workspace_codex_call",
          {
            projectId: projectS1,
            name: "apply_patch",
            arguments: "*** Begin Patch\n*** End Patch\n",
          },
          fullAccess,
        );
        expect(patchRes.isFailure).toBe(false);
        expect(execCalls.length).toBe(2);

        const started = yield* runTool(
          "t3_workspace_process_start",
          { projectId: projectS1, clientRequestId: "req-1", command: ["node", "-i"] },
          fullAccess,
        );
        expect(started.isFailure).toBe(false);
        const processId = (started.result as WorkspaceProcessSnapshot).processId;

        const readProc = yield* runTool(
          "t3_workspace_process",
          { projectId: projectS1, processId, operation: { action: "read" } },
          readOnly,
        );
        expect(readProc.isFailure).toBe(false);

        const stopDenied = yield* runTool(
          "t3_workspace_process",
          { projectId: projectS1, processId, operation: { action: "terminate" } },
          readOnly,
        );
        expect(stopDenied.isFailure).toBe(true);
        expect((stopDenied.result as { code: string }).code).toBe("capability_denied");

        const execDenied = yield* runTool(
          "t3_workspace_exec",
          { projectId: projectS1, command: ["echo", "blocked"] },
          readOnly,
        );
        expect(execDenied.isFailure).toBe(true);
        expect((execDenied.result as { code: string }).code).toBe("capability_denied");

        const stopped = yield* runTool(
          "t3_workspace_process",
          { projectId: projectS1, processId, operation: { action: "terminate" } },
          fullAccess,
        );
        expect(stopped.isFailure).toBe(false);
        expect((stopped.result as WorkspaceProcessSnapshot).phase).toBe("exited");

        const viewed = yield* runTool(
          "t3_workspace_codex_call",
          {
            projectId: projectS1,
            name: "view_image",
            arguments: { path: "chart.png" },
          },
          readOnly,
        );
        expect(viewed.isFailure).toBe(false);
        expect((viewed.result as any).meshMedia).toMatchObject({
          ownerEnvironmentId: envS1,
          mimeType: "image/png",
          originalPath: "chart.png",
        });

        const escaped = yield* runTool(
          "t3_workspace_codex_call",
          {
            projectId: projectS1,
            name: "view_image",
            arguments: { path: "../outside.png" },
          },
          readOnly,
        );
        expect(escaped.isFailure).toBe(true);
        expect((escaped.result as { code: string }).code).toBe("invalid_request");

        expect(nativeCalls).toBe(0);
        expect(nativeToolsProbes).toBe(0);
      }),
    ),
);

it.effect(
  "returns B5 media references lazily and emits native MCP image content blocks per owner without conflating same-named files",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const tempRoot = yield* Effect.promise(() =>
          NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-c5-media-")),
        );
        const mediaRoot = NodePath.join(tempRoot, "mesh-media");
        const dirS1 = NodePath.join(tempRoot, "s1");
        const dirS2 = NodePath.join(tempRoot, "s2");
        yield* Effect.addFinalizer(() =>
          Effect.promise(async () => {
            await NodeFSP.rm(tempRoot, { recursive: true, force: true });
          }),
        );
        const bytesS1 = pngHeader(0x31);
        const bytesS2 = pngHeader(0x62);
        yield* Effect.promise(async () => {
          await NodeFSP.mkdir(dirS1, { recursive: true });
          await NodeFSP.mkdir(dirS2, { recursive: true });
          await NodeFSP.writeFile(NodePath.join(dirS1, "plot.png"), bytesS1);
          await NodeFSP.writeFile(NodePath.join(dirS2, "plot.png"), bytesS2);
        });
        configureMeshMediaPlane(tempRoot);

        const ingestedS2 = yield* Effect.promise(() =>
          ingestMeshMediaFile({
            filePath: NodePath.join(dirS2, "plot.png"),
            ownerEnvironmentId: envS2,
            rootDir: mediaRoot,
            source: "test-s2",
          }),
        );

        const mediaLayer = Layer.mergeAll(
          McpToolAccess.HandlersLayer.layer(makeWorkspaceMediaLayer({ rootDir: mediaRoot })),
          McpToolAccessTestkit.liveThreadsLayer,
          makeWorkspaceFileSystemMock(
            new Map([
              [dirS1, dirS1],
              [dirS2, dirS2],
            ]),
          ),
          Layer.mock(ProjectService.ProjectService)({
            getById: (id: ProjectId) =>
              id === projectS1
                ? Effect.succeedSome({ id: projectS1, title: "api", workspaceRoot: dirS1 } as any)
                : id === projectS2
                  ? Effect.succeedSome({ id: projectS2, title: "api", workspaceRoot: dirS2 } as any)
                  : Effect.succeedNone,
          } as any),
        );

        const toolkit = yield* WorkspaceMediaToolkit.pipe(Effect.provide(mediaLayer));
        const runMedia = (
          params: Parameters<typeof toolkit.handle<"t3_workspace_read_media">>[1],
          scope: McpInvocationContext.McpInvocationScope,
        ) =>
          toolkit
            .handle("t3_workspace_read_media", params)
            .pipe(
              Stream.unwrap,
              Stream.run(Sink.last()),
              Effect.flatMap(Effect.fromOption),
              Effect.provide(mediaLayer),
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            );

        const readOnlyS1 = makeClientScope(envS1, "read-only");

        const refOnly = yield* runMedia(
          { projectId: projectS1, relativePath: "plot.png", includeImage: false },
          readOnlyS1,
        );
        expect(refOnly.isFailure).toBe(false);
        const refResult = refOnly.result as any;
        expect(refResult.inlineBytesMaterialized).toBe(0);
        expect(refResult.image).toBeUndefined();
        expect(refResult.media.ownerEnvironmentId).toBe(envS1);

        const refOnlyMcp = toMcpMediaCallToolResult(refResult);
        expect(refOnlyMcp.content.some((block) => block.type === "image")).toBe(false);

        const withImageS1 = yield* runMedia(
          { projectId: projectS1, relativePath: "plot.png" },
          readOnlyS1,
        );
        expect(withImageS1.isFailure).toBe(false);
        const mcpS1 = toMcpMediaCallToolResult(withImageS1.result as any);
        const imgBlockS1 = mcpS1.content.find((block) => block.type === "image");
        expect(imgBlockS1).toBeDefined();
        expect(imgBlockS1?.type === "image" ? Buffer.from(imgBlockS1.data) : null).toEqual(bytesS1);

        const withImageS2 = yield* runMedia({ mediaRef: ingestedS2.url }, readOnlyS1);
        expect(withImageS2.isFailure).toBe(false);
        const mcpS2 = toMcpMediaCallToolResult(withImageS2.result as any);
        const imgBlockS2 = mcpS2.content.find((block) => block.type === "image");
        expect(imgBlockS2).toBeDefined();
        expect(imgBlockS2?.type === "image" ? Buffer.from(imgBlockS2.data) : null).toEqual(bytesS2);
        expect((mcpS2.structuredContent as any).meshMedia.ownerEnvironmentId).toBe(envS2);
      }),
    ),
);

it.effect("preserves cancellation via AbortSignal and fiber interruption during media reads", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const tempRoot = yield* Effect.promise(() =>
        NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-c5-cancel-")),
      );
      const mediaRoot = NodePath.join(tempRoot, "mesh-media");
      const projectDir = NodePath.join(tempRoot, "repo");
      yield* Effect.addFinalizer(() =>
        Effect.promise(async () => {
          await NodeFSP.rm(tempRoot, { recursive: true, force: true });
        }),
      );
      yield* Effect.promise(async () => {
        await NodeFSP.mkdir(projectDir, { recursive: true });
        await NodeFSP.writeFile(NodePath.join(projectDir, "shot.png"), pngHeader(0x44));
      });
      configureMeshMediaPlane(tempRoot);

      const envLayer = Layer.mergeAll(
        McpToolAccessTestkit.liveThreadsLayer,
        makeWorkspaceFileSystemMock(new Map([[projectDir, projectDir]])),
        Layer.mock(ProjectService.ProjectService)({
          getById: () =>
            Effect.succeedSome({ id: projectS1, title: "repo", workspaceRoot: projectDir } as any),
        } as any),
      );
      const scope = makeClientScope(envS1, "read-only");

      const aborted = yield* resolveWorkspaceMedia(
        { projectId: projectS1, relativePath: "shot.png" },
        { rootDir: mediaRoot, signal: AbortSignal.abort() },
      ).pipe(
        Effect.flip,
        Effect.provide(envLayer),
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
      );
      expect(aborted.code).toBe("orchestration_error");
      expect(aborted.message.toLowerCase()).toContain("abort");

      const started = yield* Deferred.make<void>();
      const interrupted = yield* Deferred.make<void>();
      const fiber = yield* resolveWorkspaceMedia(
        { projectId: projectS1, relativePath: "shot.png" },
        {
          rootDir: mediaRoot,
          resolveMedia: () =>
            Deferred.succeed(started, undefined).pipe(
              Effect.andThen(Effect.never),
              Effect.onInterrupt(() =>
                Deferred.succeed(interrupted, undefined).pipe(Effect.asVoid),
              ),
            ),
        },
      ).pipe(
        Effect.provide(envLayer),
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.forkChild,
      );
      yield* Deferred.await(started);
      yield* Fiber.interrupt(fiber);
      yield* Deferred.await(interrupted);
      const exit = yield* Fiber.await(fiber);
      expect(Exit.isFailure(exit)).toBe(true);
    }),
  ),
);
