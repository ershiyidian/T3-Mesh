import * as Schema from "effect/Schema";

export const MeshNodeRole = Schema.Literals(["compute", "gateway", "mobile-edge"]);
export type MeshNodeRole = typeof MeshNodeRole.Type;

export const MeshDevicePresence = Schema.Literals(["online", "asleep-pushable", "offline"]);
export type MeshDevicePresence = typeof MeshDevicePresence.Type;

export const MeshDeviceCapability = Schema.Literals([
  "device.status",
  "device.notify",
  "device.confirm",
  "device.clipboard.read",
  "device.photo.capture",
  "device.file.pick",
]);
export type MeshDeviceCapability = typeof MeshDeviceCapability.Type;

export const MeshDevicePushChannel = Schema.Struct({
  kind: Schema.Literals(["fcm", "unifiedpush", "poll-only"]),
  token: Schema.optionalKey(Schema.String),
  endpoint: Schema.optionalKey(Schema.String),
  updatedAt: Schema.Number,
});
export type MeshDevicePushChannel = typeof MeshDevicePushChannel.Type;

export const MeshDeviceDescriptor = Schema.Struct({
  deviceId: Schema.String,
  label: Schema.String,
  role: Schema.Literal("mobile-edge"),
  platform: Schema.Literals(["android", "ios"]),
  model: Schema.optionalKey(Schema.String),
  osVersion: Schema.optionalKey(Schema.String),
  appVersion: Schema.optionalKey(Schema.String),
  presence: MeshDevicePresence,
  capabilities: Schema.Array(MeshDeviceCapability),
  grantedScopes: Schema.Array(MeshDeviceCapability),
  pushChannel: Schema.optionalKey(MeshDevicePushChannel),
  connectedGatewayId: Schema.optionalKey(Schema.String),
  lastSeenAt: Schema.Number,
  leaseExpiresAt: Schema.Number,
  revoked: Schema.optionalKey(Schema.Boolean),
});
export type MeshDeviceDescriptor = typeof MeshDeviceDescriptor.Type;

export const MeshDeviceCommandStatus = Schema.Literals([
  "queued",
  "dispatched",
  "acked",
  "completed",
  "failed",
  "expired",
  "denied",
]);
export type MeshDeviceCommandStatus = typeof MeshDeviceCommandStatus.Type;

export const MeshDeviceCommand = Schema.Struct({
  commandId: Schema.String,
  deviceId: Schema.String,
  action: MeshDeviceCapability,
  params: Schema.Record(Schema.String, Schema.Unknown),
  requestedBy: Schema.Struct({
    clientLabel: Schema.optionalKey(Schema.String),
    threadId: Schema.optionalKey(Schema.String),
    environmentId: Schema.optionalKey(Schema.String),
  }),
  requiresUserApproval: Schema.Boolean,
  createdAt: Schema.Number,
  expiresAt: Schema.Number,
  status: MeshDeviceCommandStatus,
  result: Schema.optionalKey(Schema.Unknown),
  error: Schema.optionalKey(Schema.String),
  completedAt: Schema.optionalKey(Schema.Number),
});
export type MeshDeviceCommand = typeof MeshDeviceCommand.Type;

export const MeshBootstrapGateway = Schema.Struct({
  environmentId: Schema.String,
  label: Schema.String,
  baseUrl: Schema.String,
  priority: Schema.Number,
  online: Schema.Boolean,
});
export type MeshBootstrapGateway = typeof MeshBootstrapGateway.Type;
