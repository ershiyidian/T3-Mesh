export type MeshNodeRole = "compute" | "gateway" | "mobile-edge";

export type MeshDevicePresence = "online" | "asleep-pushable" | "offline";

export type MeshDeviceCapability =
  | "device.status"
  | "device.notify"
  | "device.confirm"
  | "device.clipboard.read"
  | "device.photo.capture"
  | "device.file.pick";

export const ALL_MESH_DEVICE_CAPABILITIES: ReadonlyArray<MeshDeviceCapability> = [
  "device.status",
  "device.notify",
  "device.confirm",
  "device.clipboard.read",
  "device.photo.capture",
  "device.file.pick",
];

export const DEFAULT_GRANTED_SCOPES: ReadonlyArray<MeshDeviceCapability> = [
  "device.status",
  "device.notify",
  "device.confirm",
];

export const HIGH_SENSITIVITY_CAPABILITIES: ReadonlySet<MeshDeviceCapability> = new Set([
  "device.confirm",
  "device.clipboard.read",
  "device.photo.capture",
  "device.file.pick",
]);

export interface MeshDevicePushChannel {
  readonly kind: "fcm" | "unifiedpush" | "poll-only";
  readonly token?: string;
  readonly endpoint?: string;
  readonly updatedAt: number;
}

export interface MeshDeviceDescriptor {
  readonly deviceId: string;
  readonly label: string;
  readonly role: "mobile-edge";
  readonly platform: "android" | "ios";
  readonly model?: string;
  readonly osVersion?: string;
  readonly appVersion?: string;
  readonly presence: MeshDevicePresence;
  readonly capabilities: ReadonlyArray<MeshDeviceCapability>;
  readonly grantedScopes: ReadonlyArray<MeshDeviceCapability>;
  readonly pushChannel?: MeshDevicePushChannel;
  readonly connectedGatewayId?: string;
  readonly lastSeenAt: number;
  readonly leaseExpiresAt: number;
  readonly revoked?: boolean;
}

export type MeshDeviceCommandStatus =
  | "queued"
  | "dispatched"
  | "acked"
  | "completed"
  | "failed"
  | "expired"
  | "denied";

export interface MeshDeviceCommand {
  readonly commandId: string;
  readonly deviceId: string;
  readonly action: MeshDeviceCapability;
  readonly params: Record<string, unknown>;
  readonly requestedBy: {
    readonly clientLabel?: string;
    readonly threadId?: string;
    readonly environmentId?: string;
  };
  readonly requiresUserApproval: boolean;
  readonly createdAt: number;
  readonly expiresAt: number;
  readonly status: MeshDeviceCommandStatus;
  readonly result?: unknown;
  readonly error?: string;
  readonly completedAt?: number;
}

export interface MeshBootstrapGateway {
  readonly environmentId: string;
  readonly label: string;
  readonly baseUrl: string;
  readonly priority: number;
  readonly online: boolean;
  readonly clusterId?: string;
}

export interface MeshEdgePersistedConfig {
  readonly enabled: boolean;
  readonly deviceId: string;
  readonly label: string;
  readonly gateways: ReadonlyArray<MeshBootstrapGateway>;
  readonly grantedScopes: ReadonlyArray<MeshDeviceCapability>;
  readonly pushChannel: MeshDevicePushChannel;
  readonly keepForegroundNotification: boolean;
}

export interface MeshEdgePendingApproval {
  readonly command: MeshDeviceCommand;
  readonly resolve: (decision: { readonly approved: boolean; readonly note?: string }) => void;
}

export interface MeshEdgeRuntimeSnapshot {
  readonly enabled: boolean;
  readonly deviceId: string;
  readonly label: string;
  readonly registered: boolean;
  readonly presence: MeshDevicePresence;
  readonly activeGateway: MeshBootstrapGateway | null;
  readonly activeClusterId: string | null;
  readonly gateways: ReadonlyArray<MeshBootstrapGateway>;
  readonly grantedScopes: ReadonlyArray<MeshDeviceCapability>;
  readonly pushChannel: MeshDevicePushChannel;
  readonly streamConnected: boolean;
  readonly lastHeartbeatAt: number | null;
  readonly lastError: string | null;
  readonly handledCommandCount: number;
  readonly pendingApproval: MeshEdgePendingApproval | null;
}
export function createDefaultMeshEdgeConfig(
  deviceId: string,
  label = "Android Device",
): MeshEdgePersistedConfig {
  return {
    enabled: false,
    deviceId,
    label,
    gateways: [],
    grantedScopes: [...DEFAULT_GRANTED_SCOPES],
    pushChannel: { kind: "poll-only", updatedAt: Date.now() },
    keepForegroundNotification: false,
  };
}
