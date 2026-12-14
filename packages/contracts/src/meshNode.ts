import * as Schema from "effect/Schema";

import { EnvironmentId, ProjectId, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";
import { ScopedProjectRef, ScopedThreadRef } from "./environment.ts";
import { HostResourcesSnapshot } from "./resourceTelemetry.ts";
import {
  MeshDeviceCapability,
  MeshDeviceDescriptor,
  MeshDevicePresence,
  MeshDevicePushChannel,
} from "./meshDevice.ts";
import { OrchestrationV2ShellSnapshot } from "./orchestrationV2.ts";
import { ProviderDriverKind, ProviderInstanceId } from "./providerInstance.ts";
import { ServerProviderModel } from "./server.ts";

export const MeshNodeId = TrimmedNonEmptyString;
export type MeshNodeId = typeof MeshNodeId.Type;

export const MeshNodeKind = Schema.Literals(["server", "mobile-edge"]);
export type MeshNodeKind = typeof MeshNodeKind.Type;

export const MeshCapabilityState = Schema.Literals(["available", "degraded", "unavailable"]);
export type MeshCapabilityState = typeof MeshCapabilityState.Type;

export const MeshCapabilityDescriptor = Schema.Struct({
  id: TrimmedNonEmptyString,
  state: MeshCapabilityState,
  details: Schema.optionalKey(Schema.Record(Schema.String, Schema.Unknown)),
});
export type MeshCapabilityDescriptor = typeof MeshCapabilityDescriptor.Type;

export const MeshNodeDescriptor = Schema.Struct({
  nodeId: MeshNodeId,
  kind: MeshNodeKind,
  environmentId: Schema.optionalKey(EnvironmentId),
  deviceId: Schema.optionalKey(Schema.String),
  label: Schema.String,
  presence: MeshDevicePresence,
  capabilities: Schema.Array(MeshCapabilityDescriptor),
  grantedScopes: Schema.Array(MeshDeviceCapability),
  resources: Schema.optionalKey(HostResourcesSnapshot),
  platform: Schema.optionalKey(Schema.Literals(["android", "ios"])),
  model: Schema.optionalKey(Schema.String),
  osVersion: Schema.optionalKey(Schema.String),
  appVersion: Schema.optionalKey(Schema.String),
  pushChannel: Schema.optionalKey(MeshDevicePushChannel),
  lastSeenAt: Schema.Number,
  leaseExpiresAt: Schema.Number,
});
export type MeshNodeDescriptor = typeof MeshNodeDescriptor.Type;

export const MeshProjectIdentity = Schema.Struct({
  environmentId: EnvironmentId,
  projectId: ProjectId,
  name: Schema.String,
  workspaceKey: Schema.String,
});
export type MeshProjectIdentity = typeof MeshProjectIdentity.Type;

export const MeshProviderRoute = Schema.Struct({
  executionNodeId: MeshNodeId,
  providerInstanceId: ProviderInstanceId,
  provider: ProviderDriverKind,
  installed: Schema.Boolean,
  authenticated: Schema.Literals(["yes", "no", "unknown"]),
  status: Schema.String,
  models: Schema.Array(ServerProviderModel),
  reachableProjects: Schema.Array(ScopedProjectRef),
  projectIdentities: Schema.optionalKey(Schema.Array(MeshProjectIdentity)),
  observedAt: Schema.Number,
});
export type MeshProviderRoute = typeof MeshProviderRoute.Type;

export const MeshProviderRouteCatalog = Schema.Struct({
  routes: Schema.Array(MeshProviderRoute),
  unavailableEnvironments: Schema.Array(EnvironmentId),
  devices: Schema.optionalKey(Schema.Array(MeshDeviceDescriptor)),
  observedAt: Schema.Number,
});
export type MeshProviderRouteCatalog = typeof MeshProviderRouteCatalog.Type;

export const MeshViewNodeSnapshot = Schema.Struct({
  environmentId: EnvironmentId,
  snapshotSequence: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  snapshot: OrchestrationV2ShellSnapshot,
});
export type MeshViewNodeSnapshot = typeof MeshViewNodeSnapshot.Type;

export const MeshThreadAlias = Schema.Struct({
  clusterId: TrimmedNonEmptyString,
  logicalThreadId: ThreadId,
  legacyRefs: Schema.Array(ScopedThreadRef),
  writerRef: Schema.optionalKey(ScopedThreadRef),
});
export type MeshThreadAlias = typeof MeshThreadAlias.Type;

export const MeshViewSnapshot = Schema.Struct({
  threadAliases: Schema.optionalKey(Schema.Array(MeshThreadAlias)),
  revision: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  observedAt: Schema.Number,
  nodes: Schema.Array(MeshViewNodeSnapshot),
  unavailableEnvironments: Schema.Array(EnvironmentId),
  projects: Schema.Array(ScopedProjectRef),
  threads: Schema.Array(ScopedThreadRef),
});
export type MeshViewSnapshot = typeof MeshViewSnapshot.Type;

export const MeshViewDelta = Schema.Struct({
  baseRevision: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  revision: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  upsertedNodes: Schema.Array(MeshViewNodeSnapshot),
  removedEnvironments: Schema.Array(EnvironmentId),
  unavailableEnvironments: Schema.Array(EnvironmentId),
});
export type MeshViewDelta = typeof MeshViewDelta.Type;

export const MeshNodesListInput = Schema.Struct({});
export const MeshNodesListResult = Schema.Struct({
  nodes: Schema.Array(MeshNodeDescriptor),
  observedAt: Schema.Number,
});

export const MeshViewSnapshotInput = Schema.Struct({
  includeArchived: Schema.optionalKey(Schema.Boolean),
});

export const MeshProviderCatalogInput = Schema.Struct({
  project: Schema.optionalKey(ScopedProjectRef),
});

export const MeshProviderRouteLease = Schema.Struct({
  leaseId: TrimmedNonEmptyString,
  ownerEnvironmentId: EnvironmentId,
  executionNodeId: MeshNodeId,
  projectId: ProjectId,
  providerInstanceId: ProviderInstanceId,
  expiresAt: Schema.Number,
});
export type MeshProviderRouteLease = typeof MeshProviderRouteLease.Type;

export const MeshProviderExecuteInput = Schema.Struct({
  lease: MeshProviderRouteLease,
  operation: TrimmedNonEmptyString,
  payload: Schema.Unknown,
});

export const MeshProviderExecuteResult = Schema.Struct({
  accepted: Schema.Boolean,
  leaseId: TrimmedNonEmptyString,
});

export class MeshControlPlaneError extends Schema.TaggedError<MeshControlPlaneError>()(
  "MeshControlPlaneError",
  {
    reason: Schema.Literals(["unavailable", "unauthorized", "stale_view", "route_lost"]),
    message: Schema.String,
    environmentId: Schema.optionalKey(EnvironmentId),
  },
) {}
