// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { expect, it } from "@effect/vitest";
import { NodeHttpServer } from "@effect/platform-node";
import {
  type CodexNativeTool,
  EnvironmentId,
  OrchestratorMcpEnvironmentTarget,
  OrchestratorMcpFailure,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { Tool, Toolkit } from "effect/ai";
import { HttpBody, HttpClient, HttpRouter } from "effect/http";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerForwarding from "../peer/PeerForwarding.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as MeshDevicePlane from "../mesh/MeshDevicePlane.ts";
import * as WorkspaceFileSystem from "../workspace/WorkspaceFileSystem.ts";
import * as WorkspaceTransfer from "../workspace/WorkspaceTransfer.ts";
import * as McpHttpServer from "./McpHttpServer.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import * as McpSessionRegistry from "./McpSessionRegistry.ts";
import * as McpToolAccess from "./McpToolAccess.ts";
import * as McpToolAccessTestkit from "./McpToolAccess.testkit.ts";
import * as MeshFederation from "./MeshFederation.ts";
import * as WorkspaceHandlers from "./toolkits/workspace/handlers.ts";
import { WorkspaceToolkit } from "./toolkits/workspace/tools.ts";

const gatewayEnv = EnvironmentId.make("env-gateway");
const s1Env = EnvironmentId.make("env-s1");
const s2Env = EnvironmentId.make("env-s2");
const localProjId = ProjectId.make("proj-local-1");
const s1ProjA = ProjectId.make("proj-s1-aaaa1111");
const s1ProjB = ProjectId.make("proj-s1-bbbb2222");

const makeMockFederationEnv = (
  remoteCodexTools: () => ReadonlyArray<CodexNativeTool>,
  onProjectList = () => {},
  onCodexToolsProbe = () => {},
) => {
  const links = [
    {
      environmentId: s1Env,
      label: "s1",
      status: "reachable" as const,
      access: "full-access" as const,
      expiresAt: DateTime.makeUnsafe("2027-01-01T00:00:00Z"),
      lastError: null,
      urls: [],
      linkedAt: DateTime.makeUnsafe("2025-01-01T00:00:00Z"),
      lastReachedAt: null,
      lastRenewedAt: null,
    },
    {
      environmentId: s2Env,
      label: "s2",
      status: "reachable" as const,
      access: "full-access" as const,
      expiresAt: DateTime.makeUnsafe("2027-01-01T00:00:00Z"),
      lastError: null,
      urls: [],
      linkedAt: DateTime.makeUnsafe("2025-01-01T00:00:00Z"),
      lastReachedAt: null,
      lastRenewedAt: null,
    },
  ];
  const peerLinksLayer = Layer.mock(PeerLinks.PeerLinks)({
    enabled: Effect.succeed(true),
    list: Effect.succeed(links),
    listStored: Effect.succeed(links),
  });
  const peerClientLayer = Layer.mock(PeerMcpClient.PeerMcpClient)({
    call: (input) => {
      if (input.environmentId === s2Env) {
        return Effect.fail(
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "connection refused",
          }),
        );
      }
      if (input.tool === "t3_project_list") {
        return Effect.sync(() => {
          onProjectList();
          return {
            projects: [
              { id: s1ProjA, title: "ml-lab", workspaceRoot: "/data/ml-lab" },
              { id: s1ProjB, title: "ml-lab", workspaceRoot: "/data/ml-lab-2" },
            ],
          } as any;
        });
      }
      if (input.tool === "t3_workspace_codex_tools") {
        return Effect.sync(() => {
          onCodexToolsProbe();
          return { tools: remoteCodexTools() } as any;
        });
      }
      return Effect.fail(
        new OrchestratorMcpFailure({ code: "invalid_request", message: "unexpected" }),
      );
    },
  });
  const envLayer = Layer.mock(ServerEnvironment.ServerEnvironment)({
    getDescriptor: Effect.succeed({
      environmentId: gatewayEnv,
      label: "home-gateway",
    } as any),
  });
  const projectLayer = Layer.mock(ProjectService.ProjectService)({
    snapshot: Effect.succeed({
      projects: [{ id: localProjId, title: "docs", workspaceRoot: "/srv/docs" }],
    } as any),
  });
  const providerLayer = Layer.mock(ProviderInstanceRegistry.ProviderInstanceRegistry)({
    getInstance: () => Effect.undefined,
  });
  return MeshFederation.layer.pipe(
    Layer.provide(
      Layer.mergeAll(peerLinksLayer, peerClientLayer, envLayer, projectLayer, providerLayer),
    ),
  );
};

it.effect(
  "shares the same peer refresh across concurrent catalog reads and workspace resolution",
  () => {
    let projectLists = 0;
    return Effect.gen(function* () {
      const federation = yield* MeshFederation.MeshFederation;
      const handle = `s1/ml-lab#${s1ProjA.slice(0, 6)}`;
      const [catalog, repeated, workspace] = yield* Effect.all(
        [federation.catalog(), federation.catalog(), federation.resolveWorkspace(handle)],
        { concurrency: "unbounded" },
      );
      expect(repeated).toEqual(catalog);
      expect(workspace.projectId).toBe(s1ProjA);
      expect(projectLists).toBe(1);
    }).pipe(
      Effect.provide(
        makeMockFederationEnv(
          () => [],
          () => {
            projectLists += 1;
          },
        ),
      ),
    );
  },
);

it.effect(
  "aggregates online/offline nodes, disambiguates handles, and isolates failed peers",
  () => {
    let codexProbes = 0;
    return Effect.gen(function* () {
      const federation = yield* MeshFederation.MeshFederation;
      const cat = yield* federation.catalog();
      expect(codexProbes).toBe(0);
      expect(cat.gatewayEnvironmentId).toBe(gatewayEnv);
      expect(
        cat.nodes.map((n) => ({ label: n.label, status: n.status, codex: n.hasNativeCodex })),
      ).toEqual([
        { label: "home-gateway", status: "online", codex: false },
        { label: "s1", status: "online", codex: false },
        { label: "s2", status: "offline", codex: false },
      ]);
      const probed = yield* federation.catalog({ probeNativeCodex: true });
      expect(codexProbes).toBe(1);
      expect(probed.nodes.find((n) => n.label === "s1")?.hasNativeCodex).toBe(true);
      expect(cat.nodes.find((n) => n.label === "s2")?.lastError).toContain("connection refused");
      expect(cat.workspaces.map((w) => w.workspace)).toEqual([
        "home-gateway/docs",
        `s1/ml-lab#${s1ProjA.slice(0, 6)}`,
        `s1/ml-lab#${s1ProjB.slice(0, 6)}`,
      ]);
      const resolved = yield* federation.resolveWorkspace(`s1/ml-lab#${s1ProjA.slice(0, 6)}`);
      expect(resolved).toMatchObject({ environmentId: s1Env, projectId: s1ProjA, local: false });
      const offlineErr = yield* federation.resolveWorkspace("s2/anything").pipe(Effect.flip);
      expect(offlineErr.code).toBe("orchestration_error");
      expect(offlineErr.message).toContain("offline");
      expect(offlineErr.message).toContain("home-gateway/docs");
    }).pipe(
      Effect.provide(
        makeMockFederationEnv(
          () => [
            {
              type: "function",
              name: "exec_command",
              description: "Run cmd",
              parameters: {
                type: "object",
                properties: { cmd: { type: "string" } },
                required: ["cmd"],
              },
            },
          ],
          () => {},
          () => {
            codexProbes += 1;
          },
        ),
      ),
    );
  },
);

it.effect("includes registered mobile-edge devices in the mesh catalog", () =>
  Effect.gen(function* () {
    const directory = yield* Effect.promise(() =>
      NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-catalog-device-")),
    );
    yield* Effect.addFinalizer(() =>
      Effect.promise(() => NodeFSP.rm(directory, { recursive: true, force: true })),
    );
    MeshDevicePlane.configureMeshDevicePlane(directory, { gatewayId: "gateway-catalog" });
    yield* Effect.promise(() =>
      MeshDevicePlane.registerDevice({
        deviceId: "catalog-tablet",
        label: "Tablet",
        platform: "android",
        capabilities: ["device.status"],
        grantedScopes: ["device.status"],
      }),
    );
    const federation = yield* MeshFederation.MeshFederation;
    const catalog = yield* federation.catalog();
    expect(catalog.devices).toMatchObject([
      {
        deviceId: "catalog-tablet",
        role: "mobile-edge",
        platform: "android",
        presence: "online",
        capabilities: ["device.status"],
        grantedScopes: ["device.status"],
      },
    ]);
  }).pipe(Effect.provide(makeMockFederationEnv(() => []))),
);

it.effect(
  "federates remote Codex tools when gateway has none and auto-exposes 12 newly added tools on refresh",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        let currentTools: ReadonlyArray<CodexNativeTool> = [
          {
            type: "function",
            name: "exec_command",
            description: "Run cmd",
            parameters: {
              type: "object",
              properties: { cmd: { type: "string" } },
              required: ["cmd"],
            },
          },
          {
            type: "function",
            name: "write_stdin",
            description: "Write stdin",
            parameters: { type: "object", properties: { chars: { type: "string" } } },
          },
          { type: "custom", name: "apply_patch", description: "Apply patch" },
        ];
        const fedLayer = makeMockFederationEnv(() => currentTools);
        const nativeNames = new Set<string>();
        let prepare: Effect.Effect<void> = Effect.void;
        const regLayer = Layer.effectDiscard(
          McpHttpServer.makeNativeToolRegistration(nativeNames, 0).pipe(
            Effect.tap((load) =>
              Effect.sync(() => {
                prepare = load;
              }),
            ),
          ),
        ).pipe(Layer.provide(McpToolAccess.HandlersLayer.layer(WorkspaceHandlers.layer)));
        const geminiScope: McpInvocationContext.McpInvocationScope = {
          environmentId: gatewayEnv,
          requestNamespace: "client:external",
          thread: undefined,
          client: { sessionId: "ext-1", label: "ExternalClient", access: "full-access" },
          capabilities: new Set(["orchestration"]),
          issuedAt: 1,
        };
        const srv = McpHttpServer.layerMcpTransport(
          Layer.mergeAll(
            McpHttpServer.toolkitRegistration(WorkspaceToolkit, WorkspaceHandlers.layer),
            McpHttpServer.makeLayerToolSearch(nativeNames),
            regLayer,
          ),
          Effect.suspend(() => prepare),
        ).pipe(
          Layer.provide(fedLayer),
          Layer.provide(ServerSettings.layerTest()),
          Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
          Layer.provide(
            Layer.mock(McpSessionRegistry.McpSessionRegistry)({ resolve: () => Effect.undefined }),
          ),
          Layer.provide(
            Layer.mock(ProjectService.ProjectService)({ getById: () => Effect.succeedNone } as any),
          ),
          Layer.provide(
            Layer.mock(ProviderInstanceRegistry.ProviderInstanceRegistry)({
              getInstance: () => Effect.undefined,
            } as any),
          ),
          Layer.provide(Layer.mock(WorkspaceFileSystem.WorkspaceFileSystem)({})),
          Layer.provide(Layer.mock(WorkspaceTransfer.WorkspaceTransfer)({})),
          Layer.provide(
            Layer.succeed(McpHttpServer.McpClientAuthenticator, {
              authenticate: () => Effect.succeed(geminiScope),
            }),
          ),
        );
        yield* HttpRouter.serve(srv, { disableListenLog: true, disableLogger: true }).pipe(
          Layer.build,
        );
        const hc = yield* HttpClient.HttpClient;
        const h = {
          accept: "application/json, text/event-stream",
          authorization: "Bearer g.sig",
          "user-agent": "ExternalMCP/1.0",
        };
        const init = yield* hc.post("/mcp", {
          headers: h,
          body: HttpBody.text(
            JSON.stringify({
              jsonrpc: "2.0",
              id: 1,
              method: "initialize",
              params: {
                protocolVersion: "2025-06-18",
                capabilities: {},
                clientInfo: { name: "g", version: "1" },
              },
            }),
            "application/json",
          ),
        });
        const listTools = () =>
          hc
            .post("/mcp", {
              headers: {
                ...h,
                "mcp-session-id": init.headers["mcp-session-id"]!,
                "mcp-protocol-version": "2025-06-18",
              },
              body: HttpBody.text(
                JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tools/list", params: {} }),
                "application/json",
              ),
            })
            .pipe(
              Effect.flatMap((r) => r.text),
              Effect.map((txt) => {
                const msg = txt
                  .split("\n")
                  .filter((l) => l.startsWith("data: ") || l.startsWith("{"))
                  .map((l) => JSON.parse(l.replace(/^data: /u, "")))
                  .find((m: any) => m.id === 2);
                return (msg.result.tools as Array<{ name: string }>).map((x) => x.name).sort();
              }),
            );

        const first = yield* listTools();
        expect(first).toContain("apply_patch");
        expect(first).toContain("exec_command");
        expect(first).toContain("write_stdin");
        expect(first).toContain("t3_mesh_catalog");

        // Simulate Codex upgrading and adding 12 brand-new tools + 1 colliding T3 name.
        const added = Array.from({ length: 12 }, (_, i): CodexNativeTool => ({
          type: "function",
          name: `codex_future_tool_${i + 1}`,
          description: `Future tool ${i + 1}`,
          parameters: { type: "object", properties: { arg: { type: "string" } } },
        }));
        currentTools = [
          ...currentTools,
          ...added,
          {
            type: "function",
            name: "t3_mesh_catalog",
            description: "collide",
            parameters: { type: "object" },
          },
        ];

        const refreshed = yield* listTools();
        for (let i = 1; i <= 12; i++) {
          expect(refreshed).toContain(`codex_future_tool_${i}`);
        }
        expect(refreshed.length).toBe(first.length + 12);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "shares single-handle workspace routing and t3_mesh_catalog across GPT (deferred) and Gemini callers",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const forwarded: Array<{ env: EnvironmentId; params: unknown }> = [];
        const SampleToolkit = Toolkit.make(
          Tool.make("t3_mesh_catalog", {
            description: "Unified catalog.",
            success: Schema.Struct({ ok: Schema.Boolean }),
            failure: OrchestratorMcpFailure,
            failureMode: "return",
          }),
          Tool.make("sample_workspace_op", {
            description: "Runs on a workspace.",
            parameters: Schema.Struct({
              workspace: MeshFederation.WorkspaceHandleParam,
              environmentId: OrchestratorMcpEnvironmentTarget,
              projectId: Schema.optionalKey(ProjectId),
              cmd: Schema.String,
            }),
            success: Schema.Struct({ target: Schema.String }),
            failure: OrchestratorMcpFailure,
            failureMode: "return",
          }),
        );
        const fedLayer = makeMockFederationEnv(() => []);
        const fwdLayer = Layer.mock(PeerForwarding.PeerForwarding)({
          call: (_scope, _tool, env, params) => {
            forwarded.push({ env, params });
            return Effect.succeed({ target: `${env}:${(params as any).projectId}` } as any);
          },
        });
        const gptScope: McpInvocationContext.McpThreadInvocationScope = {
          environmentId: gatewayEnv,
          requestNamespace: "thread:gpt",
          thread: {
            threadId: ThreadId.make("t-gpt"),
            providerSessionId: "ps-gpt",
            providerInstanceId: ProviderInstanceId.make("codex"),
          },
          client: undefined,
          capabilities: new Set(["orchestration"]),
          issuedAt: 1,
          linkedEnvironments: true,
        };
        const geminiScope: McpInvocationContext.McpInvocationScope = {
          environmentId: gatewayEnv,
          requestNamespace: "client:gemini",
          thread: undefined,
          client: { sessionId: "gem-shared", label: "Google", access: "full-access" },
          capabilities: new Set(["orchestration"]),
          issuedAt: 1,
          linkedEnvironments: true,
        };
        const srv = McpHttpServer.layerMcpTransport(
          Layer.mergeAll(
            McpHttpServer.toolkitRegistration(
              SampleToolkit,
              McpToolAccess.toLayer(SampleToolkit, {
                t3_mesh_catalog: McpToolAccess.reads(() => Effect.succeed({ ok: true })),
                sample_workspace_op: McpToolAccess.reads((input) =>
                  Effect.succeed({ target: `local:${input.projectId}` }),
                ),
              }),
            ),
            McpHttpServer.makeLayerToolSearch(new Set(["sample_workspace_op"])),
          ),
        ).pipe(
          Layer.provide(fedLayer),
          Layer.provide(fwdLayer),
          Layer.provide(ServerSettings.layerTest()),
          Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
          Layer.provide(
            Layer.mock(McpSessionRegistry.McpSessionRegistry)({
              resolve: (tok) => Effect.succeed(tok === "gpt" ? gptScope : undefined),
            }),
          ),
          Layer.provide(
            Layer.succeed(McpHttpServer.McpClientAuthenticator, {
              authenticate: (req) =>
                Effect.succeed(
                  req.headers.authorization === "Bearer gem.s" ? geminiScope : undefined,
                ),
            }),
          ),
        );
        yield* HttpRouter.serve(srv, { disableListenLog: true, disableLogger: true }).pipe(
          Layer.build,
        );
        const hc = yield* HttpClient.HttpClient;
        const open = (tok: string, extraHeaders: Record<string, string>) =>
          Effect.gen(function* () {
            const h = {
              accept: "application/json, text/event-stream",
              authorization: `Bearer ${tok}`,
              ...extraHeaders,
            };
            const init = yield* hc.post("/mcp", {
              headers: h,
              body: HttpBody.text(
                JSON.stringify({
                  jsonrpc: "2.0",
                  id: 1,
                  method: "initialize",
                  params: {
                    protocolVersion: "2025-06-18",
                    capabilities: {},
                    clientInfo: { name: "c", version: "1" },
                  },
                }),
                "application/json",
              ),
            });
            const rpc = (method: string, params: object) =>
              hc
                .post("/mcp", {
                  headers: {
                    ...h,
                    "mcp-session-id": init.headers["mcp-session-id"]!,
                    "mcp-protocol-version": "2025-06-18",
                  },
                  body: HttpBody.text(
                    JSON.stringify({ jsonrpc: "2.0", id: 2, method, params }),
                    "application/json",
                  ),
                })
                .pipe(
                  Effect.flatMap((r) => r.text),
                  Effect.map((txt): any =>
                    txt
                      .split("\n")
                      .filter((l) => l.startsWith("data: ") || l.startsWith("{"))
                      .map((l) => JSON.parse(l.replace(/^data: /u, "")))
                      .find((m) => m.id === 2),
                  ),
                );
            return {
              listed: rpc("tools/list", {}).pipe(
                Effect.map((b) =>
                  (b.result.tools as Array<{ name: string }>).map((x) => x.name).sort(),
                ),
              ),
              call: (name: string, args: object) =>
                rpc("tools/call", { name, arguments: args }).pipe(Effect.map((b) => b.result)),
            };
          });

        const gpt = yield* open("gpt", { "t3-tool-exposure": "deferred" });
        const gemini = yield* open("gem.s", { "user-agent": "Google" });
        expect(yield* gpt.listed).toContain("t3_mesh_catalog");
        expect(yield* gemini.listed).toContain("t3_mesh_catalog");

        const remoteHandle = `s1/ml-lab#${s1ProjA.slice(0, 6)}`;
        expect(
          yield* gpt.call("sample_workspace_op", { workspace: remoteHandle, cmd: "nvidia-smi" }),
        ).toMatchObject({
          isError: false,
          structuredContent: { target: `${s1Env}:${s1ProjA}` },
        });
        expect(
          yield* gemini.call("sample_workspace_op", {
            workspace: remoteHandle,
            cmd: "nvidia-smi",
            t3TaskId: "0dd30991-a0b1-487c-8fe3-89910c6b1fa4",
          }),
        ).toMatchObject({
          isError: false,
          structuredContent: { target: `${s1Env}:${s1ProjA}` },
        });
        expect(
          yield* gemini.call("sample_workspace_op", { workspace: "home-gateway/docs", cmd: "ls" }),
        ).toMatchObject({
          isError: false,
          structuredContent: { target: `local:${localProjId}` },
        });
        expect(forwarded.length).toBe(2);
        expect(forwarded[0]).toMatchObject({
          env: s1Env,
          params: { projectId: s1ProjA, cmd: "nvidia-smi", environmentId: s1Env },
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
