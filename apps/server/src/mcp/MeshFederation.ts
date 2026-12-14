import {
  CodexNativeTool,
  EnvironmentId,
  HostResourcesSnapshot,
  MeshDeviceDescriptor,
  MESH_CODEX,
  OrchestratorMcpFailure,
  ProjectId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as HostResources from "../resourceTelemetry/HostResources.ts";
import * as MeshDevicePlane from "../mesh/MeshDevicePlane.ts";

const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

export const MeshCatalogWorkspaceSchema = Schema.Struct({
  workspace: Schema.String,
  environmentId: EnvironmentId,
  environmentLabel: Schema.String,
  projectId: ProjectId,
  title: Schema.String,
  workspaceRoot: Schema.String,
  local: Schema.Boolean,
  status: Schema.Literals(["online", "offline"]),
  hasNativeCodex: Schema.Boolean,
});
export type MeshCatalogWorkspace = typeof MeshCatalogWorkspaceSchema.Type;

export const MeshCatalogNodeSchema = Schema.Struct({
  environmentId: EnvironmentId,
  label: Schema.String,
  local: Schema.Boolean,
  status: Schema.Literals(["online", "offline"]),
  hasNativeCodex: Schema.Boolean,
  projectCount: Schema.Int,
  lastError: Schema.NullOr(Schema.String),
  resources: Schema.optionalKey(HostResourcesSnapshot),
});
export type MeshCatalogNode = typeof MeshCatalogNodeSchema.Type;

export const MeshCatalogResultSchema = Schema.Struct({
  gatewayEnvironmentId: EnvironmentId,
  nodes: Schema.Array(MeshCatalogNodeSchema),
  workspaces: Schema.Array(MeshCatalogWorkspaceSchema),
  devices: Schema.optionalKey(Schema.Array(MeshDeviceDescriptor)),
});
export type MeshCatalogResult = typeof MeshCatalogResultSchema.Type;

export interface ResolvedWorkspaceTarget {
  readonly workspace: string;
  readonly environmentId: EnvironmentId;
  readonly environmentLabel: string;
  readonly projectId: ProjectId;
  readonly local: boolean;
}

const RemoteProjectListSchema = Schema.Struct({
  projects: Schema.Array(
    Schema.Struct({
      id: ProjectId,
      title: Schema.String,
      workspaceRoot: Schema.String,
    }),
  ),
});
const RemoteEnvironmentReadSchema = Schema.Struct({
  resources: Schema.optionalKey(HostResourcesSnapshot),
});
const RemoteCodexToolsSchema = Schema.Struct({
  tools: Schema.Array(CodexNativeTool),
});

const REMOTE_PROBE_TIMEOUT = Duration.seconds(4);
const CATALOG_CACHE_TTL = Duration.seconds(5);
const FEDERATED_LIMITS: PeerMcpClient.PeerCallLimits = {
  runtimeMode: "full-access",
  interactionMode: "default",
};

const normalizeHandleSegment = (value: string) => value.trim().replaceAll("/", "-");

export function formatWorkspaceHandles(
  items: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly environmentLabel: string;
    readonly projectId: ProjectId;
    readonly title: string;
    readonly workspaceRoot: string;
    readonly local: boolean;
    readonly status: "online" | "offline";
    readonly hasNativeCodex: boolean;
  }>,
): ReadonlyArray<MeshCatalogWorkspace> {
  const counts = new Map<string, number>();
  for (const item of items) {
    const base = `${normalizeHandleSegment(item.environmentLabel)}/${normalizeHandleSegment(item.title)}`;
    counts.set(base.toLowerCase(), (counts.get(base.toLowerCase()) ?? 0) + 1);
  }
  return items.map((item) => {
    const base = `${normalizeHandleSegment(item.environmentLabel)}/${normalizeHandleSegment(item.title)}`;
    const duplicate = (counts.get(base.toLowerCase()) ?? 0) > 1;
    const workspace = duplicate ? `${base}#${item.projectId.slice(0, 6)}` : base;
    return { ...item, workspace };
  });
}

export class MeshFederation extends Context.Service<
  MeshFederation,
  {
    readonly catalog: (options?: {
      readonly includeResources?: boolean;
      readonly probeNativeCodex?: boolean;
    }) => Effect.Effect<MeshCatalogResult, OrchestratorMcpFailure>;
    readonly resolveWorkspace: (
      workspace: string,
    ) => Effect.Effect<ResolvedWorkspaceTarget, OrchestratorMcpFailure>;
    readonly discoverNativeCodexTools: () => Effect.Effect<ReadonlyArray<CodexNativeTool>>;
  }
>()("t3/mcp/MeshFederation") {}

export const WorkspaceHandleParam = Schema.optionalKey(TrimmedNonEmptyString);

export const layer = Layer.effect(
  MeshFederation,
  Effect.gen(function* () {
    const environment = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
    const projects = yield* Effect.serviceOption(ProjectService.ProjectService);
    const resources = yield* Effect.serviceOption(HostResources.HostResources);
    const instances = yield* Effect.serviceOption(
      ProviderInstanceRegistry.ProviderInstanceRegistry,
    );
    const peerLinks = yield* Effect.serviceOption(PeerLinks.PeerLinks);
    const peerClient = yield* Effect.serviceOption(PeerMcpClient.PeerMcpClient);

    const storedLinks = Option.isSome(peerLinks)
      ? peerLinks.value.enabled.pipe(
          Effect.flatMap((enabled) => (enabled ? peerLinks.value.listStored : Effect.succeed([]))),
          Effect.orElseSucceed(() => []),
        )
      : Effect.succeed([]);

    const localCodexNative = Effect.gen(function* () {
      if (Option.isNone(instances)) return undefined;
      const instance = yield* instances.value
        .getInstance(MESH_CODEX.instanceId)
        .pipe(Effect.orElseSucceed(() => undefined));
      return instance?.enabled ? instance.workspaceTools?.native : undefined;
    });

    const buildCatalog = Effect.fn("MeshFederation.buildCatalog")(function* (options?: {
      readonly includeResources?: boolean;
      readonly probeNativeCodex?: boolean;
    }) {
      const descriptor = Option.isSome(environment)
        ? yield* environment.value.getDescriptor
        : { environmentId: EnvironmentId.make("local"), label: "local" };
      const localNative = yield* localCodexNative;
      const localProjects = Option.isSome(projects)
        ? yield* projects.value.snapshot.pipe(
            Effect.map((snap) => snap.projects),
            Effect.orElseSucceed(() => []),
          )
        : [];
      const localResources =
        options?.includeResources === true && Option.isSome(resources)
          ? yield* resources.value.readWithGpu.pipe(Effect.orElseSucceed(() => undefined))
          : undefined;

      const nodes: Array<MeshCatalogNode> = [
        {
          environmentId: descriptor.environmentId,
          label: descriptor.label,
          local: true,
          status: "online",
          hasNativeCodex: localNative !== undefined,
          projectCount: localProjects.length,
          lastError: null,
          ...(localResources === undefined ? {} : { resources: localResources }),
        },
      ];
      const rawWorkspaces: Array<{
        readonly environmentId: EnvironmentId;
        readonly environmentLabel: string;
        readonly projectId: ProjectId;
        readonly title: string;
        readonly workspaceRoot: string;
        readonly local: boolean;
        readonly status: "online" | "offline";
        readonly hasNativeCodex: boolean;
      }> = localProjects.map((project) => ({
        environmentId: descriptor.environmentId,
        environmentLabel: descriptor.label,
        projectId: project.id,
        title: project.title,
        workspaceRoot: project.workspaceRoot,
        local: true,
        status: "online" as const,
        hasNativeCodex: localNative !== undefined,
      }));

      const links = yield* storedLinks;
      const now = yield* DateTime.now;

      if (links.length > 0 && Option.isSome(peerClient)) {
        const remoteResults = yield* Effect.forEach(
          links,
          (link) =>
            Effect.gen(function* () {
              if (DateTime.isLessThanOrEqualTo(link.expiresAt, now)) {
                return {
                  node: {
                    environmentId: link.environmentId,
                    label: link.label,
                    local: false,
                    status: "offline" as const,
                    hasNativeCodex: false,
                    projectCount: 0,
                    lastError: "The peer link expired.",
                  } satisfies MeshCatalogNode,
                  projects: [] as ReadonlyArray<{
                    readonly id: ProjectId;
                    readonly title: string;
                    readonly workspaceRoot: string;
                  }>,
                  hasNativeCodex: false,
                };
              }
              const listed = yield* peerClient.value
                .call({
                  environmentId: link.environmentId,
                  tool: "t3_project_list",
                  arguments: { limit: 100 },
                  limits: FEDERATED_LIMITS,
                  success: RemoteProjectListSchema,
                })
                .pipe(Effect.timeoutOption(REMOTE_PROBE_TIMEOUT), Effect.result);
              if (listed._tag === "Failure" || Option.isNone(listed.success)) {
                const reason =
                  listed._tag === "Failure"
                    ? listed.failure.message
                    : "Timed out contacting peer environment.";
                return {
                  node: {
                    environmentId: link.environmentId,
                    label: link.label,
                    local: false,
                    status: "offline" as const,
                    hasNativeCodex: false,
                    projectCount: 0,
                    lastError: reason,
                  } satisfies MeshCatalogNode,
                  projects: [] as ReadonlyArray<{
                    readonly id: ProjectId;
                    readonly title: string;
                    readonly workspaceRoot: string;
                  }>,
                  hasNativeCodex: false,
                };
              }
              const peerProjects = listed.success.value.projects;
              const firstProject = peerProjects[0];
              const remoteCodex =
                options?.probeNativeCodex !== true || firstProject === undefined
                  ? false
                  : yield* peerClient.value
                      .call({
                        environmentId: link.environmentId,
                        tool: "t3_workspace_codex_tools",
                        arguments: { projectId: firstProject.id },
                        limits: FEDERATED_LIMITS,
                        success: RemoteCodexToolsSchema,
                      })
                      .pipe(
                        Effect.timeoutOption(REMOTE_PROBE_TIMEOUT),
                        Effect.map((opt) => Option.isSome(opt) && opt.value.tools.length > 0),
                        Effect.orElseSucceed(() => false),
                      );
              const remoteRes =
                options?.includeResources === true
                  ? yield* peerClient.value
                      .call({
                        environmentId: link.environmentId,
                        tool: "t3_environment_read",
                        arguments: { includeResources: true },
                        limits: FEDERATED_LIMITS,
                        success: RemoteEnvironmentReadSchema,
                      })
                      .pipe(
                        Effect.timeoutOption(REMOTE_PROBE_TIMEOUT),
                        Effect.map((opt) => (Option.isSome(opt) ? opt.value.resources : undefined)),
                        Effect.orElseSucceed(() => undefined),
                      )
                  : undefined;
              return {
                node: {
                  environmentId: link.environmentId,
                  label: link.label,
                  local: false,
                  status: "online" as const,
                  hasNativeCodex: remoteCodex,
                  projectCount: peerProjects.length,
                  lastError: null,
                  ...(remoteRes === undefined ? {} : { resources: remoteRes }),
                } satisfies MeshCatalogNode,
                projects: peerProjects,
                hasNativeCodex: remoteCodex,
              };
            }),
          { concurrency: "unbounded" },
        );
        for (const entry of remoteResults) {
          nodes.push(entry.node);
          for (const project of entry.projects) {
            rawWorkspaces.push({
              environmentId: entry.node.environmentId,
              environmentLabel: entry.node.label,
              projectId: project.id,
              title: project.title,
              workspaceRoot: project.workspaceRoot,
              local: false,
              status: entry.node.status,
              hasNativeCodex: entry.hasNativeCodex,
            });
          }
        }
      }
      const result: MeshCatalogResult = {
        gatewayEnvironmentId: descriptor.environmentId,
        nodes,
        workspaces: formatWorkspaceHandles(rawWorkspaces),
        devices: MeshDevicePlane.listDevices(),
      };
      return result;
    });

    let catalogFetchedAt: number | undefined;
    const [cachedCatalog, invalidateCatalog] = yield* Effect.cachedInvalidateWithTTL(
      buildCatalog().pipe(
        Effect.tap(() =>
          Clock.currentTimeMillis.pipe(
            Effect.map((now) => {
              catalogFetchedAt = now;
            }),
          ),
        ),
      ),
      CATALOG_CACHE_TTL,
    );
    const cachedResources = yield* Effect.cachedWithTTL(
      buildCatalog({ includeResources: true }),
      CATALOG_CACHE_TTL,
    );

    const resolveWorkspace = Effect.fn("MeshFederation.resolveWorkspace")(function* (
      workspaceInput: string,
    ) {
      const normalized = workspaceInput.trim();
      const now = yield* Clock.currentTimeMillis;
      let catalogResult = yield* cachedCatalog;

      const findMatch = (cat: MeshCatalogResult) =>
        cat.workspaces.find((entry) => entry.workspace === normalized) ??
        cat.workspaces.find((entry) => entry.workspace.toLowerCase() === normalized.toLowerCase());

      let match = findMatch(catalogResult);
      if (
        match === undefined &&
        catalogFetchedAt !== undefined &&
        now - catalogFetchedAt >= 1_000
      ) {
        yield* invalidateCatalog;
        catalogResult = yield* cachedCatalog;
        match = findMatch(catalogResult);
      }

      if (match === undefined) {
        const offlineNode = catalogResult.nodes.find(
          (node) =>
            node.status === "offline" &&
            normalized
              .toLowerCase()
              .startsWith(`${normalizeHandleSegment(node.label).toLowerCase()}/`),
        );
        const onlineHandles = catalogResult.workspaces
          .filter((entry) => entry.status === "online")
          .map((entry) => entry.workspace);
        const availableText =
          onlineHandles.length > 0
            ? ` Available online workspaces: ${onlineHandles.join(", ")}.`
            : " No online workspaces are currently available.";
        if (offlineNode !== undefined) {
          return yield* new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: `Target node "${offlineNode.label}" is currently offline (${offlineNode.lastError ?? "unreachable"}).${availableText}`,
          });
        }
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `Unknown workspace handle ${encodeJson(workspaceInput)}. Call t3_mesh_catalog to list workspaces.${availableText}`,
        });
      }

      if (match.status !== "online") {
        const onlineHandles = catalogResult.workspaces
          .filter((entry) => entry.status === "online")
          .map((entry) => entry.workspace);
        return yield* new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: `Workspace "${match.workspace}" is on offline node "${match.environmentLabel}".${
            onlineHandles.length > 0 ? ` Online workspaces: ${onlineHandles.join(", ")}.` : ""
          }`,
        });
      }

      return {
        workspace: match.workspace,
        environmentId: match.environmentId,
        environmentLabel: match.environmentLabel,
        projectId: match.projectId,
        local: match.local,
      } satisfies ResolvedWorkspaceTarget;
    });

    const discoverNativeCodexTools = Effect.fn("MeshFederation.discoverNativeCodexTools")(
      function* () {
        const localNative = yield* localCodexNative;
        if (localNative !== undefined) {
          const localTools = yield* localNative.tools().pipe(Effect.orElseSucceed(() => []));
          if (localTools.length > 0) return localTools;
        }
        // Federated fallback: if this gateway has no local Codex, discover tools from any online peer with Codex.
        if (Option.isNone(peerClient)) return [];
        const links = yield* storedLinks;
        const now = yield* DateTime.now;
        const candidates = links.filter((link) => DateTime.isGreaterThan(link.expiresAt, now));
        if (candidates.length === 0) return [];

        return yield* Effect.raceAll(
          candidates.map((link) =>
            Effect.gen(function* () {
              const listed = yield* peerClient.value.call({
                environmentId: link.environmentId,
                tool: "t3_project_list",
                arguments: { limit: 1 },
                limits: FEDERATED_LIMITS,
                success: RemoteProjectListSchema,
              });
              const firstProject = yield* Effect.fromOption(
                Option.fromUndefinedOr(listed.projects[0]),
              );
              const { tools } = yield* peerClient.value.call({
                environmentId: link.environmentId,
                tool: "t3_workspace_codex_tools",
                arguments: { projectId: firstProject.id },
                limits: FEDERATED_LIMITS,
                success: RemoteCodexToolsSchema,
              });
              return yield* Effect.fromOption(
                Option.liftPredicate(tools, (tools) => tools.length > 0),
              );
            }).pipe(Effect.timeout(REMOTE_PROBE_TIMEOUT)),
          ),
        ).pipe(Effect.orElseSucceed(() => []));
      },
    );

    return MeshFederation.of({
      catalog: Effect.fn("MeshFederation.catalog")((options) =>
        options?.probeNativeCodex === true
          ? buildCatalog(options)
          : options?.includeResources === true
            ? cachedResources
            : cachedCatalog,
      ),
      resolveWorkspace,
      discoverNativeCodexTools,
    });
  }),
);
