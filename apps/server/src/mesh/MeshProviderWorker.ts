// @effect-diagnostics nodeBuiltinImport:off
import * as crypto from "node:crypto";
import type {
  EnvironmentId,
  MeshProviderRoute,
  MeshProviderRouteLease,
  ProjectId,
  ScopedProjectRef,
} from "@t3tools/contracts";
import { MeshControlPlaneError as MeshControlPlaneErrorType } from "@t3tools/contracts";

const DEFAULT_LEASE_MS = 30_000;

export interface MeshProviderExecutionRequest {
  readonly lease: MeshProviderRouteLease;
  readonly operation: string;
  readonly payload: unknown;
}

export interface MeshProviderWorkerTransport {
  readonly execute: (request: MeshProviderExecutionRequest) => Promise<unknown>;
  readonly executeStream?: (request: MeshProviderExecutionRequest) => AsyncIterable<unknown>;
  readonly cancel: (leaseId: string) => Promise<void>;
}

export interface MeshProjectIdentityQuery {
  readonly name?: string;
  readonly workspaceKey?: string;
}

export function normalizeMeshWorkspaceKey(input: {
  readonly repositoryKey?: string | null;
  readonly workspaceRoot?: string;
  readonly title?: string;
}): string {
  const repo = input.repositoryKey?.trim().toLowerCase();
  if (repo && repo.length > 0) return `repo:${repo}`;
  const root = input.workspaceRoot?.trim().replace(/[\\/]+$/, "");
  if (root && root.length > 0) {
    const segments = root.split(/[\\/]/).filter((part) => part.length > 0);
    const leaf = segments.at(-1)?.toLowerCase();
    if (leaf) return `dir:${leaf}`;
  }
  const title = input.title?.trim().toLowerCase();
  return title && title.length > 0 ? `name:${title}` : "";
}

export function resolveWorkerProjectId(
  route: MeshProviderRoute,
  input: {
    readonly projectId: ProjectId;
    readonly environmentId?: EnvironmentId;
    readonly allowCrossNodeProjectIdMatch?: boolean;
    readonly projectIdentity?: MeshProjectIdentityQuery;
  },
): ProjectId | undefined {
  const direct = route.reachableProjects.find(
    (project) =>
      project.projectId === input.projectId &&
      (input.allowCrossNodeProjectIdMatch === true ||
        input.environmentId === undefined ||
        project.environmentId === input.environmentId),
  );
  if (direct !== undefined) return direct.projectId;
  const identities = route.projectIdentities;
  if (identities === undefined || identities.length === 0 || input.projectIdentity === undefined) {
    return undefined;
  }
  const targetKey = input.projectIdentity.workspaceKey?.trim().toLowerCase();
  if (targetKey) {
    const byKey = identities.filter(
      (candidate) => candidate.workspaceKey.trim().toLowerCase() === targetKey,
    );
    // Refuse ambiguous matches when multiple projects share the same key.
    if (byKey.length === 1) return byKey[0]!.projectId;
    if (byKey.length > 1) return undefined;
  }
  const targetName = input.projectIdentity.name?.trim().toLowerCase();
  if (targetName) {
    const byName = identities.filter(
      (candidate) => candidate.name.trim().toLowerCase() === targetName,
    );
    // Refuse ambiguous matches when multiple projects share the same display name.
    if (byName.length === 1) return byName[0]!.projectId;
    if (byName.length > 1) return undefined;
  }
  return undefined;
}

export function selectMeshProviderRoute(input: {
  readonly routes: ReadonlyArray<MeshProviderRoute>;
  readonly project: ScopedProjectRef;
  readonly providerInstanceId?: string;
  readonly model?: string;
  readonly excludeExecutionNodeId?: string;
  readonly allowCrossNodeProjectIdMatch?: boolean;
  readonly projectIdentity?: MeshProjectIdentityQuery;
}): MeshProviderRoute | undefined {
  return input.routes
    .filter(
      (route) =>
        route.installed &&
        route.authenticated === "yes" &&
        route.status === "ready" &&
        (input.excludeExecutionNodeId === undefined ||
          route.executionNodeId !== input.excludeExecutionNodeId) &&
        (input.providerInstanceId === undefined ||
          route.providerInstanceId === input.providerInstanceId) &&
        (input.model === undefined ||
          route.models.length === 0 ||
          route.models.some((model) => model.slug === input.model)) &&
        resolveWorkerProjectId(route, {
          projectId: input.project.projectId,
          environmentId: input.project.environmentId,
          ...(input.allowCrossNodeProjectIdMatch === undefined
            ? {}
            : { allowCrossNodeProjectIdMatch: input.allowCrossNodeProjectIdMatch }),
          ...(input.projectIdentity === undefined
            ? {}
            : { projectIdentity: input.projectIdentity }),
        }) !== undefined,
    )
    .sort((left, right) => left.executionNodeId.localeCompare(right.executionNodeId))[0];
}

export class MeshProviderWorker {
  private readonly leases = new Map<string, MeshProviderRouteLease>();
  private readonly selfEnvironmentId: EnvironmentId;
  private readonly transport: MeshProviderWorkerTransport;
  private readonly leaseDurationMs: number;

  constructor(
    selfEnvironmentId: EnvironmentId,
    transport: MeshProviderWorkerTransport,
    leaseDurationMs = DEFAULT_LEASE_MS,
  ) {
    this.selfEnvironmentId = selfEnvironmentId;
    this.transport = transport;
    this.leaseDurationMs = leaseDurationMs;
  }

  acquire(input: {
    readonly ownerEnvironmentId: EnvironmentId;
    readonly route: MeshProviderRoute;
    readonly projectId: ProjectId;
    readonly nowMs: number;
  }): MeshProviderRouteLease {
    if (input.route.executionNodeId !== `server:${this.selfEnvironmentId}`) {
      throw new MeshControlPlaneErrorType({
        reason: "unauthorized",
        message: "The provider route is owned by another execution node.",
        environmentId: this.selfEnvironmentId,
      });
    }
    if (!input.route.installed || input.route.authenticated !== "yes" || input.route.status !== "ready") {
      throw new MeshControlPlaneErrorType({
        reason: "unavailable",
        message: "The selected provider is not ready on this execution node.",
        environmentId: this.selfEnvironmentId,
      });
    }
    const lease: MeshProviderRouteLease = {
      leaseId: crypto.randomUUID(),
      ownerEnvironmentId: input.ownerEnvironmentId,
      executionNodeId: input.route.executionNodeId,
      projectId: input.projectId,
      providerInstanceId: input.route.providerInstanceId,
      expiresAt: input.nowMs + this.leaseDurationMs,
    };
    this.leases.set(lease.leaseId, lease);
    return lease;
  }

  async execute(input: MeshProviderExecutionRequest, nowMs: number): Promise<unknown> {
    this.assertLease(input.lease, nowMs);
    try {
      const result = await this.transport.execute(input);
      this.leases.delete(input.lease.leaseId);
      return result;
    } catch (cause) {
      this.leases.delete(input.lease.leaseId);
      throw new MeshControlPlaneErrorType({
        reason: "route_lost",
        message: `Provider worker execution failed: ${String(cause)}`,
        environmentId: this.selfEnvironmentId,
      });
    }
  }

  executeStream(
    input: MeshProviderExecutionRequest,
    nowMs: number,
  ): AsyncIterable<unknown> {
    const transport = this.transport.executeStream;
    if (transport === undefined) {
      throw new MeshControlPlaneErrorType({
        reason: "unavailable",
        message: "This provider worker does not support streaming execution.",
        environmentId: this.selfEnvironmentId,
      });
    }
    this.assertLease(input.lease, nowMs);
    const leaseId = input.lease.leaseId;
    const selfEnvironmentId = this.selfEnvironmentId;
    const leases = this.leases;
    return (async function* () {
      try {
        for await (const event of transport(input)) yield event;
      } catch (cause) {
        throw new MeshControlPlaneErrorType({
          reason: "route_lost",
          message: `Provider worker stream failed: ${String(cause)}`,
          environmentId: selfEnvironmentId,
        });
      } finally {
        leases.delete(leaseId);
      }
    })();
  }

  release(lease: MeshProviderRouteLease): void {
    const current = this.leases.get(lease.leaseId);
    if (current?.ownerEnvironmentId === lease.ownerEnvironmentId) {
      this.leases.delete(lease.leaseId);
    }
  }

  async cancel(lease: MeshProviderRouteLease, nowMs: number): Promise<void> {
    // Decouple active-turn cancellation from short routing lease TTL so long-running turns
    // (>30s) can always be cancelled by their owner while the execution is still registered.
    this.assertLeaseOwnership(lease);
    void nowMs;
    this.leases.delete(lease.leaseId);
    try {
      await this.transport.cancel(lease.leaseId);
    } catch (cause) {
      throw new MeshControlPlaneErrorType({
        reason: "route_lost",
        message: `Provider worker cancellation failed: ${String(cause)}`,
        environmentId: this.selfEnvironmentId,
      });
    }
  }

  resume(lease: MeshProviderRouteLease, nowMs: number): MeshProviderRouteLease {
    this.assertLease(lease, nowMs);
    const renewed = { ...lease, expiresAt: nowMs + this.leaseDurationMs };
    this.leases.set(lease.leaseId, renewed);
    return renewed;
  }

  private assertLeaseOwnership(lease: MeshProviderRouteLease): MeshProviderRouteLease {
    const current = this.leases.get(lease.leaseId);
    if (
      current === undefined ||
      current.ownerEnvironmentId !== lease.ownerEnvironmentId ||
      current.executionNodeId !== lease.executionNodeId ||
      current.projectId !== lease.projectId ||
      current.providerInstanceId !== lease.providerInstanceId
    ) {
      this.leases.delete(lease.leaseId);
      throw new MeshControlPlaneErrorType({
        reason: "route_lost",
        message: "The provider execution lease expired or is no longer owned by this worker.",
        environmentId: this.selfEnvironmentId,
      });
    }
    return current;
  }

  private assertLease(lease: MeshProviderRouteLease, nowMs: number): void {
    const current = this.assertLeaseOwnership(lease);
    if (current.expiresAt <= nowMs) {
      this.leases.delete(lease.leaseId);
      throw new MeshControlPlaneErrorType({
        reason: "route_lost",
        message: "The provider execution lease expired or is no longer owned by this worker.",
        environmentId: this.selfEnvironmentId,
      });
    }
  }
}
