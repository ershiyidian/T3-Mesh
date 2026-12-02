// @effect-diagnostics nodeBuiltinImport:off globalDate:off globalProcess:off globalTimers:off globalFetch:off processEnvInEffect:off
import * as crypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import {
  MeshDeviceCapability,
  type MeshDeviceCommand,
  type MeshDeviceDescriptor,
  type MeshDevicePushChannel,
  type MeshBootstrapGateway,
} from "@t3tools/contracts";
import { replicateMeshDevice, setMeshDeviceReplicationSnapshot } from "./NatsMeshPlane.ts";

type Mutable<T> = { -readonly [K in keyof T]: T[K] };
type DeviceRecord = { device: Mutable<MeshDeviceDescriptor>; tokenHash: string };
type StoredState = {
  devices: Record<string, DeviceRecord>;
  commands: Record<string, Mutable<MeshDeviceCommand>>;
  audits: Array<{
    deviceId: string;
    commandId: string;
    action: MeshDeviceCapability;
    status: MeshDeviceCommand["status"];
    requestedBy: RequestedBy;
    at: number;
  }>;
};
type Registration = Pick<MeshDeviceDescriptor, "label" | "platform"> &
  Partial<
    Pick<
      MeshDeviceDescriptor,
      | "deviceId"
      | "model"
      | "osVersion"
      | "appVersion"
      | "capabilities"
      | "grantedScopes"
      | "pushChannel"
    >
  >;
type RequestedBy = MeshDeviceCommand["requestedBy"];

const LEASE_MS = 45_000;
const DEFAULT_TTL_MS = 120_000;
const MAX_TTL_MS = 3_600_000;
const APPROVAL_ACTIONS = new Set<MeshDeviceCapability>([
  "device.confirm",
  "device.clipboard.read",
  "device.photo.capture",
  "device.file.pick",
]);
const EMPTY_STATE = (): StoredState => ({ devices: {}, commands: {}, audits: [] });
let state = EMPTY_STATE();
let statePath: string | undefined;
let saveChain: Promise<void> = Promise.resolve();
const commandListeners = new Map<string, Set<(command: MeshDeviceCommand) => void>>();
const revocationListeners = new Map<string, Set<() => void>>();
const disconnectListeners = new Map<string, Set<() => void>>();
const wakeListeners = new Set<
  (wake: {
    type: "t3_mesh_device_wake";
    deviceId: string;
    commandId: string;
    expiresAt: number;
  }) => void
>();
let fetcher: typeof fetch = fetch;
let gatewayId = "local";

function persist(): Promise<void> {
  if (!statePath) return Promise.resolve();
  const serialized = JSON.stringify(state);
  saveChain = saveChain
    .catch(() => {})
    .then(async () => {
      await NodeFS.promises.mkdir(NodePath.dirname(statePath!), { recursive: true });
      const tempPath = `${statePath}.tmp`;
      await NodeFS.promises.writeFile(tempPath, serialized, { mode: 0o600 });
      await NodeFS.promises.rename(tempPath, statePath!);
    });
  return saveChain;
}

export function flushMeshDevicePersistence(): Promise<void> {
  return saveChain;
}

export function configureMeshDevicePlane(
  path: string,
  options?: { gatewayId?: string; fetcher?: typeof fetch },
): void {
  statePath = NodePath.join(path, "mesh-devices.json");
  if (options?.gatewayId) gatewayId = options.gatewayId;
  else {
    try {
      gatewayId =
        NodeFS.readFileSync(NodePath.join(path, "environment-id"), "utf8").trim() || gatewayId;
    } catch {
      /* Server identity may not be written yet. */
    }
  }
  fetcher = options?.fetcher ?? fetch;
  setMeshDeviceReplicationSnapshot(() => [
    ...Object.entries(state.devices).map(([id, value]) => ({ kind: "device" as const, id, value })),
    ...Object.entries(state.commands).map(([id, value]) => ({
      kind: "command" as const,
      id,
      value,
    })),
  ]);
  try {
    const parsed = JSON.parse(NodeFS.readFileSync(statePath, "utf8")) as StoredState;
    if (parsed && parsed.devices && parsed.commands)
      state = { ...parsed, audits: parsed.audits ?? [] };
  } catch {
    state = EMPTY_STATE();
  }
}

const isLoopbackHost = (hostname: string): boolean => {
  const normalized = hostname.toLowerCase();
  return normalized === "127.0.0.1" || normalized === "localhost" || normalized === "::1" || normalized === "[::1]";
};

const isAllowedSecureUrl = (raw: string): boolean => {
  try {
    const url = new URL(raw);
    return url.protocol === "https:" || (url.protocol === "http:" && isLoopbackHost(url.hostname));
  } catch {
    return false;
  }
};

const validPush = (channel?: MeshDevicePushChannel): boolean =>
  channel?.kind === "unifiedpush" && Boolean(channel.endpoint?.trim()) && isAllowedSecureUrl(channel.endpoint!.trim());

function presence(
  device: MeshDeviceDescriptor,
  now = Date.now(),
): MeshDeviceDescriptor["presence"] {
  if (device.revoked) return "offline";
  if (device.leaseExpiresAt > now) return "online";
  return validPush(device.pushChannel) ? "asleep-pushable" : "offline";
}

function withPresence(device: MeshDeviceDescriptor, now = Date.now()): MeshDeviceDescriptor {
  return { ...device, presence: presence(device, now) };
}

export function listDevices(): MeshDeviceDescriptor[] {
  return Object.values(state.devices)
    .map(({ device }) => withPresence(device))
    .filter((device) => !device.revoked);
}

export function getDevice(deviceId: string): MeshDeviceDescriptor | undefined {
  const record = state.devices[deviceId];
  return record ? withPresence(record.device) : undefined;
}

export async function registerDevice(
  input: Registration,
  options?: { allowScopeExpansion?: boolean },
): Promise<{ device: MeshDeviceDescriptor; deviceToken?: string }> {
  const now = Date.now();
  const deviceId = input.deviceId?.trim() || crypto.randomUUID();
  if (!/^[A-Za-z0-9._-]{1,128}$/.test(deviceId)) throw new Error("Invalid device ID");
  const current = state.devices[deviceId];
  const deviceToken =
    current && !current.device.revoked ? undefined : crypto.randomBytes(32).toString("base64url");
  const allowScopeExpansion = options?.allowScopeExpansion ?? true;
  const grantedScopes =
    current && !current.device.revoked && !allowScopeExpansion
      ? input.grantedScopes
        ? current.device.grantedScopes.filter((scope) => input.grantedScopes!.includes(scope))
        : current.device.grantedScopes
      : (input.grantedScopes ?? current?.device.grantedScopes ?? []);
  const descriptor: Mutable<MeshDeviceDescriptor> = {
    ...(current?.device ?? ({} as MeshDeviceDescriptor)),
    deviceId,
    label: input.label,
    role: "mobile-edge",
    platform: input.platform,
    ...(input.model === undefined ? {} : { model: input.model }),
    ...(input.osVersion === undefined ? {} : { osVersion: input.osVersion }),
    ...(input.appVersion === undefined ? {} : { appVersion: input.appVersion }),
    capabilities: input.capabilities ?? current?.device.capabilities ?? [],
    grantedScopes,
    ...(input.pushChannel === undefined ? {} : { pushChannel: input.pushChannel }),
    presence: "online",
    connectedGatewayId: gatewayId,
    lastSeenAt: now,
    leaseExpiresAt: now + LEASE_MS,
    revoked: false,
  };
  state.devices[deviceId] = {
    device: descriptor,
    tokenHash: deviceToken ? hashToken(deviceToken) : current!.tokenHash,
  };
  replicateMeshDevice("device", deviceId, state.devices[deviceId]);
  await persist();
  return { device: withPresence(descriptor, now), ...(deviceToken ? { deviceToken } : {}) };
}

function hashToken(token: string): string {
  return crypto.createHash("sha256").update(token).digest("hex");
}

export function authenticateDevice(deviceId: string, token: string): boolean {
  const record = state.devices[deviceId];
  if (!record || record.device.revoked || !token) return false;
  const actual = Buffer.from(hashToken(token), "hex");
  const expected = Buffer.from(record.tokenHash, "hex");
  return actual.length === expected.length && crypto.timingSafeEqual(actual, expected);
}

export function authenticateAnyDevice(token: string): boolean {
  return Object.keys(state.devices).some((deviceId) => authenticateDevice(deviceId, token));
}

export async function heartbeatDevice(
  deviceId: string,
  patch: Partial<
    Pick<
      MeshDeviceDescriptor,
      | "label"
      | "model"
      | "osVersion"
      | "appVersion"
      | "capabilities"
      | "grantedScopes"
      | "pushChannel"
    >
  >,
  expectedGatewayId?: string,
): Promise<MeshDeviceDescriptor> {
  const current = state.devices[deviceId]?.device;
  if (!current || current.revoked) throw new Error("Device not found or revoked");
  if (expectedGatewayId && current.connectedGatewayId !== expectedGatewayId)
    return withPresence(current);
  const now = Date.now();
  // Device-authenticated heartbeats may only narrow grantedScopes, never expand them.
  const narrowedGrantedScopes = patch.grantedScopes
    ? current.grantedScopes.filter((scope) => patch.grantedScopes!.includes(scope))
    : current.grantedScopes;
  const device = {
    ...current,
    ...patch,
    grantedScopes: narrowedGrantedScopes,
    presence: "online" as const,
    connectedGatewayId: gatewayId,
    lastSeenAt: now,
    leaseExpiresAt: now + LEASE_MS,
  };
  state.devices[deviceId]!.device = device;
  replicateMeshDevice("device", deviceId, state.devices[deviceId]);
  await persist();
  return withPresence(device, now);
}

export async function refreshConnectedDeviceLease(deviceId: string): Promise<MeshDeviceDescriptor> {
  return heartbeatDevice(deviceId, {}, gatewayId);
}

export async function setDeviceAsleep(deviceId: string): Promise<MeshDeviceDescriptor> {
  const current = state.devices[deviceId]?.device;
  if (!current || current.revoked) throw new Error("Device not found or revoked");
  if (current.connectedGatewayId !== gatewayId) return withPresence(current);
  const asleep = {
    ...current,
    leaseExpiresAt: 0,
    presence: presence({ ...current, leaseExpiresAt: 0 }),
  };
  delete asleep.connectedGatewayId;
  state.devices[deviceId]!.device = asleep;
  for (const listener of disconnectListeners.get(deviceId) ?? []) listener();
  replicateMeshDevice("device", deviceId, state.devices[deviceId]);
  await persist();
  return withPresence(asleep);
}

export async function revokeDevice(deviceId: string): Promise<boolean> {
  const record = state.devices[deviceId];
  if (!record) return false;
  Object.assign(record.device, { revoked: true, presence: "offline" });
  delete record.device.connectedGatewayId;
  for (const listener of revocationListeners.get(deviceId) ?? []) listener();
  record.tokenHash = "";
  for (const command of Object.values(state.commands)) {
    if (
      command.deviceId === deviceId &&
      ["queued", "dispatched", "acked"].includes(command.status)
    ) {
      Object.assign(command, {
        status: "denied",
        error: "Device revoked",
        completedAt: Date.now(),
      });
      emitCommand(command);
      replicateMeshDevice("command", command.commandId, command);
    }
  }
  await persist();
  return true;
}

function expireCommand(command: MeshDeviceCommand, now = Date.now()): MeshDeviceCommand {
  if (command.expiresAt <= now && ["queued", "dispatched", "acked"].includes(command.status)) {
    Object.assign(command, { status: "expired", error: "Command expired", completedAt: now });
    replicateMeshDevice("command", command.commandId, command);
    emitCommand(command);
    void persist();
  }
  return command;
}

function emitCommand(command: MeshDeviceCommand): void {
  state.audits.push({
    deviceId: command.deviceId,
    commandId: command.commandId,
    action: command.action,
    status: command.status,
    requestedBy: command.requestedBy,
    at: Date.now(),
  });
  if (state.audits.length > 10_000) state.audits.splice(0, state.audits.length - 10_000);
  for (const listener of commandListeners.get("*") ?? []) listener({ ...command });
  for (const listener of commandListeners.get(command.commandId) ?? []) listener({ ...command });
}

export async function enqueueCommand(input: {
  deviceId: string;
  action: MeshDeviceCapability;
  params?: Record<string, unknown>;
  requestedBy?: RequestedBy;
  commandId?: string;
  ttlMs?: number;
  requiresUserApproval?: boolean;
}): Promise<MeshDeviceCommand> {
  const existing = input.commandId ? state.commands[input.commandId] : undefined;
  if (existing) {
    if (existing.deviceId !== input.deviceId || existing.action !== input.action)
      throw new Error("Command ID is already used for another action");
    return existing;
  }
  if (input.commandId && !/^[A-Za-z0-9._-]{1,128}$/.test(input.commandId))
    throw new Error("Invalid command ID");
  const record = state.devices[input.deviceId];
  if (!record || record.device.revoked) throw new Error("Device not found or revoked");
  if (
    !record.device.capabilities.includes(input.action) ||
    !record.device.grantedScopes.includes(input.action)
  ) {
    throw new Error("Device capability or granted scope does not allow this action");
  }
  const requestedTtl = Number.isFinite(input.ttlMs) ? Math.trunc(input.ttlMs!) : DEFAULT_TTL_MS;
  const ttl = Math.min(MAX_TTL_MS, Math.max(1, requestedTtl));
  const now = Date.now();
  const command: Mutable<MeshDeviceCommand> = {
    commandId: input.commandId ?? crypto.randomUUID(),
    deviceId: input.deviceId,
    action: input.action,
    params: input.params ?? {},
    requestedBy: input.requestedBy ?? {},
    requiresUserApproval: input.requiresUserApproval ?? APPROVAL_ACTIONS.has(input.action),
    createdAt: now,
    expiresAt: now + ttl,
    status: "queued",
  };
  state.commands[command.commandId] = command;
  replicateMeshDevice("command", command.commandId, command);
  await persist();
  emitCommand(command);
  const device = withPresence(record.device, now);
  if (device.presence === "asleep-pushable") {
    const wake = {
      type: "t3_mesh_device_wake" as const,
      deviceId: command.deviceId,
      commandId: command.commandId,
      expiresAt: command.expiresAt,
    };
    for (const listener of wakeListeners) listener(wake);
    if (device.pushChannel?.kind === "unifiedpush" && device.pushChannel.endpoint) {
      try {
        const endpoint = new URL(device.pushChannel.endpoint);
        if (endpoint.protocol === "http:" || endpoint.protocol === "https:") {
          void fetcher(endpoint, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(wake),
          }).catch(() => {});
        }
      } catch {
        /* Invalid push endpoints are ignored. */
      }
    }
  }
  return command;
}

export async function ackCommand(deviceId: string, commandId: string): Promise<MeshDeviceCommand> {
  assertDeviceCanReply(deviceId);
  const command = state.commands[commandId];
  if (!command || command.deviceId !== deviceId) throw new Error("Command not found");
  expireCommand(command);
  if (command.status === "queued") command.status = "acked";
  replicateMeshDevice("command", commandId, command);
  await persist();
  emitCommand(command);
  return command;
}

export async function completeCommand(
  deviceId: string,
  commandId: string,
  result: {
    status: "completed" | "failed" | "denied";
    result?: unknown;
    error?: string;
  },
): Promise<MeshDeviceCommand> {
  assertDeviceCanReply(deviceId);
  const command = state.commands[commandId];
  if (!command || command.deviceId !== deviceId) throw new Error("Command not found");
  expireCommand(command);
  if (["completed", "failed", "denied", "expired"].includes(command.status)) return command;
  Object.assign(command, {
    status: result.status,
    ...(result.result === undefined ? {} : { result: result.result }),
    ...(result.error === undefined ? {} : { error: result.error }),
    completedAt: Date.now(),
  });
  replicateMeshDevice("command", commandId, command);
  await persist();
  emitCommand(command);
  return command;
}

function assertDeviceCanReply(deviceId: string): void {
  if (!state.devices[deviceId] || state.devices[deviceId].device.revoked)
    throw new Error("Device not found or revoked");
}

export function pendingCommands(deviceId: string): MeshDeviceCommand[] {
  const now = Date.now();
  const pending = Object.values(state.commands).filter(
    (command) =>
      command.deviceId === deviceId &&
      ["queued", "dispatched", "acked"].includes(expireCommand(command, now).status),
  );
  void persist();
  return pending;
}

export async function markCommandDispatched(deviceId: string, commandId: string): Promise<void> {
  const command = state.commands[commandId];
  if (!command || command.deviceId !== deviceId || command.status !== "queued") return;
  expireCommand(command);
  if (command.status === "queued") command.status = "dispatched";
  replicateMeshDevice("command", commandId, command);
  await persist();
  emitCommand(command);
}

export function getCommand(commandId: string): MeshDeviceCommand | undefined {
  const command = state.commands[commandId];
  if (!command) return undefined;
  expireCommand(command);
  void persist();
  return command;
}

export function waitForCommand(
  commandId: string,
  waitMs: number,
): Promise<MeshDeviceCommand | undefined> {
  const current = getCommand(commandId);
  if (!current || ["completed", "failed", "denied", "expired"].includes(current.status))
    return Promise.resolve(current);
  return new Promise((resolve) => {
    let done = false;
    const settle = (command: MeshDeviceCommand | undefined) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      unsubscribe();
      resolve(command);
    };
    const unsubscribe = subscribeCommandResult(commandId, (command) => {
      if (["completed", "failed", "denied", "expired"].includes(command.status)) settle(command);
    });
    const timer = setTimeout(() => settle(getCommand(commandId)), Math.max(0, waitMs));
    if (typeof timer === "object" && "unref" in timer) timer.unref();
  });
}

export function subscribeCommands(
  deviceId: string,
  listener: (command: MeshDeviceCommand) => void,
): () => void {
  const deliver = (command: MeshDeviceCommand) => {
    if (
      command.deviceId === deviceId &&
      state.devices[deviceId]?.device.connectedGatewayId === gatewayId
    )
      listener(command);
  };
  // Subscribe before taking the snapshot so a concurrent enqueue cannot be lost.
  const existing = commandListeners.get("*") ?? new Set<(command: MeshDeviceCommand) => void>();
  existing.add(deliver);
  commandListeners.set("*", existing);
  const pending = pendingCommands(deviceId);
  for (const command of pending) deliver(command);
  return () => {
    existing.delete(deliver);
    if (existing.size === 0) commandListeners.delete("*");
  };
}

export function subscribeCommandResult(
  commandId: string,
  listener: (command: MeshDeviceCommand) => void,
): () => void {
  const listeners =
    commandListeners.get(commandId) ?? new Set<(command: MeshDeviceCommand) => void>();
  listeners.add(listener);
  commandListeners.set(commandId, listeners);
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) commandListeners.delete(commandId);
  };
}

export function subscribeWake(
  listener: (wake: {
    type: "t3_mesh_device_wake";
    deviceId: string;
    commandId: string;
    expiresAt: number;
  }) => void,
): () => void {
  wakeListeners.add(listener);
  return () => wakeListeners.delete(listener);
}

export function subscribeDeviceRevocation(deviceId: string, listener: () => void): () => void {
  const listeners = revocationListeners.get(deviceId) ?? new Set<() => void>();
  listeners.add(listener);
  revocationListeners.set(deviceId, listeners);
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) revocationListeners.delete(deviceId);
  };
}

export function subscribeDeviceDisconnect(deviceId: string, listener: () => void): () => void {
  const listeners = disconnectListeners.get(deviceId) ?? new Set<() => void>();
  listeners.add(listener);
  disconnectListeners.set(deviceId, listeners);
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) disconnectListeners.delete(deviceId);
  };
}

export function getBootstrapGateways(
  environmentId: string,
  label: string,
  baseUrl: string,
  onlineGatewayIds?: ReadonlySet<string>,
): MeshBootstrapGateway[] {
  let configured: MeshBootstrapGateway[] = [];
  try {
    const raw = process.env.T3_MESH_BOOTSTRAP_GATEWAYS;
    const path = statePath && NodePath.join(NodePath.dirname(statePath), "mesh-gateways.json");
    const loaded = raw
      ? JSON.parse(raw)
      : path && NodeFS.existsSync(path)
        ? JSON.parse(NodeFS.readFileSync(path, "utf8"))
        : [];
    const values = Array.isArray(loaded)
      ? loaded
      : loaded && typeof loaded === "object"
        ? (loaded as { gateways?: unknown }).gateways
        : [];
    if (Array.isArray(values))
      configured = values
        .filter(isBootstrapGateway)
        .map((gateway) =>
          onlineGatewayIds
            ? { ...gateway, online: onlineGatewayIds.has(gateway.environmentId) }
            : gateway,
        );
  } catch {
    configured = [];
  }
  const gateways = [{ environmentId, label, baseUrl, priority: 0, online: true }, ...configured];
  return [...new Map(gateways.map((gateway) => [gateway.environmentId, gateway])).values()].sort(
    (a, b) => a.priority - b.priority,
  );
}

function isBootstrapGateway(value: unknown): value is MeshBootstrapGateway {
  if (!value || typeof value !== "object") return false;
  const gateway = value as Partial<MeshBootstrapGateway>;
  if (
    typeof gateway.environmentId !== "string" ||
    typeof gateway.label !== "string" ||
    typeof gateway.baseUrl !== "string" ||
    !Number.isFinite(gateway.priority) ||
    typeof gateway.online !== "boolean"
  ) {
    return false;
  }
  try {
    return isAllowedSecureUrl(gateway.baseUrl);
  } catch {
    return false;
  }
}

export function applyReplicatedMeshDevice(kind: "device" | "command", value: unknown): void {
  if (!value || typeof value !== "object") return;
  if (kind === "device") {
    const record = value as DeviceRecord;
    if (record.device?.deviceId && typeof record.tokenHash === "string") {
      state.devices[record.device.deviceId] = record;
      if (record.device.connectedGatewayId !== gatewayId) {
        for (const listener of disconnectListeners.get(record.device.deviceId) ?? []) listener();
      }
    }
  } else {
    const command = value as MeshDeviceCommand;
    if (command.commandId && command.deviceId) {
      const existing = state.commands[command.commandId];
      if (existing && JSON.stringify(existing) === JSON.stringify(command)) return;
      state.commands[command.commandId] = command;
      emitCommand(command);
    }
  }
  void persist();
}
