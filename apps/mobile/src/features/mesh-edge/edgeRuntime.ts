import {
  executeWithGatewayFailover,
  mergeBootstrapGateways,
  normalizeBaseUrl,
  rankCandidateGateways,
  recordGatewayFailure,
  recordGatewaySuccess,
  resetGatewayCircuits,
  type GatewayHealthEntry,
} from "./gatewayFailover";
import type { MeshEdgeCapabilityExecutor } from "./capabilities";
import type { MeshEdgeStore } from "./storage";
import {
  ALL_MESH_DEVICE_CAPABILITIES,
  createDefaultMeshEdgeConfig,
  HIGH_SENSITIVITY_CAPABILITIES,
  type MeshBootstrapGateway,
  type MeshDeviceCapability,
  type MeshDeviceCommand,
  type MeshDevicePresence,
  type MeshDevicePushChannel,
  type MeshEdgePendingApproval,
  type MeshEdgePersistedConfig,
  type MeshEdgeRuntimeSnapshot,
} from "./types";

const DEFAULT_HEARTBEAT_INTERVAL_MS = 20_000;
const STREAM_RECONNECT_BASE_MS = 2_000;
const STREAM_RECONNECT_MAX_MS = 30_000;
const MAX_SEEN_COMMAND_IDS = 500;

export type FetchLike = (input: string, init?: RequestInit) => Promise<Response>;

export interface MeshEdgeStreamSubscription {
  readonly close: () => void;
}

export type MeshEdgeStreamConnector = (input: {
  readonly url: string;
  readonly deviceToken: string;
  readonly onOpen: () => void;
  readonly onCommand: (command: MeshDeviceCommand) => void;
  readonly onError: (error: Error) => void;
  readonly onClose: () => void;
}) => MeshEdgeStreamSubscription;

export interface MeshEdgeRuntimeOptions {
  readonly store: MeshEdgeStore;
  readonly executor: MeshEdgeCapabilityExecutor;
  readonly fetchImpl?: FetchLike;
  readonly streamConnector?: MeshEdgeStreamConnector;
  readonly platform?: "android" | "ios";
  readonly model?: string;
  readonly osVersion?: string;
  readonly appVersion?: string;
  readonly heartbeatIntervalMs?: number;
  readonly now?: () => number;
}

export function parseSseChunk(
  buffer: string,
  onEvent: (eventName: string, data: string) => void,
): string {
  const normalized = buffer.replace(/\r\n/g, "\n");
  const frames = normalized.split("\n\n");
  const remainder = frames.pop() ?? "";
  for (const frame of frames) {
    if (!frame.trim()) continue;
    let eventName = "message";
    const dataLines: Array<string> = [];
    for (const line of frame.split("\n")) {
      if (line.startsWith(":")) continue;
      if (line.startsWith("event:")) {
        eventName = line.slice("event:".length).trim();
      } else if (line.startsWith("data:")) {
        dataLines.push(line.slice("data:".length).trimStart());
      }
    }
    if (dataLines.length > 0) {
      onEvent(eventName, dataLines.join("\n"));
    }
  }
  return remainder;
}

/**
 * React Native / Hermes compatible outbound SSE connector using incremental XHR
 * (with fetch stream fallback when XHR is unavailable in Node/Vitest).
 */
export function createDefaultSseConnector(fetchImpl: FetchLike = fetch): MeshEdgeStreamConnector {
  return ({ url, deviceToken, onOpen, onCommand, onError, onClose }) => {
    let closed = false;
    const dispatchEvent = (eventName: string, rawData: string) => {
      if (closed) return;
      if (eventName !== "command" && eventName !== "message") return;
      try {
        const parsed = JSON.parse(rawData) as MeshDeviceCommand;
        if (parsed && typeof parsed.commandId === "string" && typeof parsed.action === "string") {
          onCommand(parsed);
        }
      } catch {
        // Ignore malformed frame
      }
    };

    if (typeof XMLHttpRequest !== "undefined") {
      const xhr = new XMLHttpRequest();
      let lastIndex = 0;
      let buffer = "";
      let opened = false;
      xhr.open("GET", url, true);
      xhr.setRequestHeader("Accept", "text/event-stream");
      xhr.setRequestHeader("X-T3-Device-Token", deviceToken);
      xhr.onreadystatechange = () => {
        if (closed) return;
        if (xhr.readyState >= 2 && !opened) {
          if (xhr.status >= 200 && xhr.status < 300) {
            opened = true;
            onOpen();
          } else if (xhr.status > 0) {
            closed = true;
            xhr.abort();
            onError(new Error(`SSE stream rejected with HTTP ${xhr.status}`));
          }
        }
        if (xhr.readyState === 3 || xhr.readyState === 4) {
          const text = xhr.responseText ?? "";
          if (text.length > lastIndex) {
            buffer += text.slice(lastIndex);
            lastIndex = text.length;
            buffer = parseSseChunk(buffer, dispatchEvent);
          }
        }
        if (xhr.readyState === 4 && !closed) {
          closed = true;
          onClose();
        }
      };
      xhr.onerror = () => {
        if (closed) return;
        closed = true;
        onError(new Error("SSE network error"));
      };
      xhr.send();
      return {
        close: () => {
          if (closed) return;
          closed = true;
          try {
            xhr.abort();
          } catch {
            // ignore
          }
        },
      };
    }

    const controller = new AbortController();
    void (async () => {
      try {
        const res = await fetchImpl(url, {
          method: "GET",
          headers: {
            Accept: "text/event-stream",
            "X-T3-Device-Token": deviceToken,
          },
          signal: controller.signal,
        });
        if (!res.ok || !res.body) {
          throw new Error(`SSE stream failed with HTTP ${res.status}`);
        }
        onOpen();
        const reader = res.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        while (!closed) {
          const { done, value } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          buffer = parseSseChunk(buffer, dispatchEvent);
        }
        if (!closed) {
          closed = true;
          onClose();
        }
      } catch (err) {
        if (!closed) {
          closed = true;
          onError(err instanceof Error ? err : new Error(String(err)));
        }
      }
    })();
    return {
      close: () => {
        if (closed) return;
        closed = true;
        controller.abort();
      },
    };
  };
}

export class MeshEdgeRuntime {
  private readonly store: MeshEdgeStore;
  private readonly executor: MeshEdgeCapabilityExecutor;
  private readonly fetchImpl: FetchLike;
  private readonly streamConnector: MeshEdgeStreamConnector;
  private readonly platform: "android" | "ios";
  private readonly model?: string;
  private readonly osVersion?: string;
  private readonly appVersion?: string;
  private readonly heartbeatIntervalMs: number;
  private readonly now: () => number;

  private config: MeshEdgePersistedConfig = createDefaultMeshEdgeConfig("android-uninitialized");
  private deviceToken: string | null = null;
  private activeGateway: MeshBootstrapGateway | null = null;
  private presence: MeshDevicePresence = "offline";
  private streamConnected = false;
  private lastHeartbeatAt: number | null = null;
  private lastError: string | null = null;
  private handledCommandCount = 0;
  private pendingApproval: MeshEdgePendingApproval | null = null;
  private readonly approvalQueue: Array<MeshEdgePendingApproval> = [];

  private readonly healthMap = new Map<string, GatewayHealthEntry>();
  private readonly seenCommandIds = new Set<string>();
  private readonly listeners = new Set<() => void>();

  private started = false;
  private inForeground = true;
  private activeStream: MeshEdgeStreamSubscription | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectAttempt = 0;
  private cachedSnapshot: MeshEdgeRuntimeSnapshot | null = null;

  constructor(options: MeshEdgeRuntimeOptions) {
    this.store = options.store;
    this.executor = options.executor;
    this.fetchImpl = options.fetchImpl ?? fetch;
    this.streamConnector = options.streamConnector ?? createDefaultSseConnector(this.fetchImpl);
    this.platform = options.platform ?? "android";
    this.model = options.model;
    this.osVersion = options.osVersion;
    this.appVersion = options.appVersion;
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS;
    this.now = options.now ?? Date.now;
  }

  subscribe(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  getSnapshot(): MeshEdgeRuntimeSnapshot {
    if (!this.cachedSnapshot) {
      this.cachedSnapshot = {
        enabled: this.config.enabled,
        deviceId: this.config.deviceId,
        label: this.config.label,
        registered: this.deviceToken !== null,
        presence: this.presence,
        activeGateway: this.activeGateway,
        activeClusterId: this.resolveActiveClusterId(),
        gateways: this.config.gateways,
        grantedScopes: this.config.grantedScopes,
        pushChannel: this.config.pushChannel,
        streamConnected: this.streamConnected,
        lastHeartbeatAt: this.lastHeartbeatAt,
        lastError: this.lastError,
        handledCommandCount: this.handledCommandCount,
        pendingApproval: this.pendingApproval,
      };
    }
    return this.cachedSnapshot;
  }

  private emit(): void {
    this.cachedSnapshot = null;
    for (const listener of this.listeners) {
      listener();
    }
  }

  async init(): Promise<void> {
    this.config = await this.store.loadConfig();
    this.deviceToken = await this.store.loadDeviceToken();
    this.emit();
    if (this.config.enabled && this.config.gateways.length > 0) {
      await this.start();
    }
  }

  private computeBackgroundPresence(): MeshDevicePresence {
    const ch = this.config.pushChannel;
    if (
      ch.kind === "unifiedpush" &&
      Boolean(ch.endpoint?.trim()) &&
      Boolean(normalizeBaseUrl(ch.endpoint!.trim()))
    ) {
      return "asleep-pushable";
    }
    return "offline";
  }

  async bootstrapFromGateway(
    baseUrl: string,
    authBearerToken?: string,
  ): Promise<ReadonlyArray<MeshBootstrapGateway>> {
    const cleanUrl = normalizeBaseUrl(baseUrl);
    if (!cleanUrl) {
      throw new Error("Gateway URL must use HTTPS (or loopback http://127.0.0.1 for local dev).");
    }
    const headers: Record<string, string> = { Accept: "application/json" };
    if (authBearerToken?.trim()) {
      headers.Authorization = `Bearer ${authBearerToken.trim()}`;
    } else if (this.deviceToken) {
      headers["X-T3-Device-Token"] = this.deviceToken;
    }
    const res = await this.fetchImpl(`${cleanUrl}/api/mesh/bootstrap`, {
      method: "GET",
      headers,
    });
    if (!res.ok) {
      throw new Error(`Bootstrap failed (${res.status})`);
    }
    const data = (await res.json()) as {
      readonly gateways?: ReadonlyArray<MeshBootstrapGateway>;
    };
    const seed: MeshBootstrapGateway = {
      environmentId: "seed-gateway",
      label: cleanUrl,
      baseUrl: cleanUrl,
      priority: 10,
      online: true,
    };
    const merged = mergeBootstrapGateways(
      this.config.gateways,
      data.gateways && data.gateways.length > 0 ? data.gateways : [seed],
    );
    this.config = { ...this.config, gateways: merged };
    await this.store.saveConfig(this.config);
    this.emit();
    return merged;
  }

  async registerDevice(options?: {
    readonly seedBaseUrl?: string;
    readonly authBearerToken?: string;
    readonly label?: string;
  }): Promise<void> {
    if (options?.label?.trim()) {
      this.config = { ...this.config, label: options.label.trim() };
    }
    if (options?.seedBaseUrl?.trim()) {
      const cleanSeed = normalizeBaseUrl(options.seedBaseUrl);
      if (!cleanSeed) {
        throw new Error("Gateway URL must use HTTPS (or loopback http://127.0.0.1 for local dev).");
      }
      const seedGw: MeshBootstrapGateway = {
        environmentId: "seed",
        label: cleanSeed,
        baseUrl: cleanSeed,
        priority: 1,
        online: true,
      };
      this.config = {
        ...this.config,
        gateways: mergeBootstrapGateways(this.config.gateways, [seedGw]),
      };
    }

    const { gateway, value } = await executeWithGatewayFailover({
      gateways: this.config.gateways,
      healthMap: this.healthMap,
      now: this.now,
      execute: async (gw) => {
        const headers: Record<string, string> = {
          "Content-Type": "application/json",
          Accept: "application/json",
        };
        if (options?.authBearerToken?.trim()) {
          headers.Authorization = `Bearer ${options.authBearerToken.trim()}`;
        } else if (this.deviceToken) {
          headers["X-T3-Device-Token"] = this.deviceToken;
        }
        const res = await this.fetchImpl(`${gw.baseUrl}/api/mesh/devices/register`, {
          method: "POST",
          headers,
          body: JSON.stringify({
            deviceId: this.config.deviceId,
            label: this.config.label,
            platform: this.platform,
            ...(this.model ? { model: this.model } : {}),
            ...(this.osVersion ? { osVersion: this.osVersion } : {}),
            ...(this.appVersion ? { appVersion: this.appVersion } : {}),
            capabilities: ALL_MESH_DEVICE_CAPABILITIES,
            grantedScopes: this.config.grantedScopes,
            pushChannel: this.config.pushChannel,
          }),
        });
        if (!res.ok) {
          const text = await res.text().catch(() => "");
          throw new Error(`Register failed (${res.status}): ${text.slice(0, 160)}`);
        }
        return (await res.json()) as {
          readonly ok: boolean;
          readonly deviceToken?: string;
          readonly gateways?: ReadonlyArray<MeshBootstrapGateway>;
        };
      },
    });

    this.activeGateway = gateway;
    if (typeof value.deviceToken === "string" && value.deviceToken.trim().length > 0) {
      this.deviceToken = value.deviceToken.trim();
      await this.store.saveDeviceToken(this.deviceToken);
    }
    if (Array.isArray(value.gateways) && value.gateways.length > 0) {
      this.config = {
        ...this.config,
        gateways: mergeBootstrapGateways(this.config.gateways, value.gateways),
      };
    }
    this.config = { ...this.config, enabled: true };
    this.lastError = null;
    await this.store.saveConfig(this.config);
    this.emit();
  }

  async updateConfig(patch: Partial<MeshEdgePersistedConfig>): Promise<void> {
    const next: MeshEdgePersistedConfig = {
      ...this.config,
      ...patch,
    };
    const enabledChanged = next.enabled !== this.config.enabled;
    this.config = next;
    await this.store.saveConfig(this.config);
    this.emit();
    if (enabledChanged) {
      if (next.enabled) {
        await this.start();
      } else {
        await this.stop();
      }
    } else if (this.started && this.deviceToken) {
      await this.sendHeartbeat(
        this.inForeground ? "online" : this.computeBackgroundPresence(),
      ).catch(() => {});
    }
  }

  async updatePushChannel(pushChannel: MeshDevicePushChannel): Promise<void> {
    await this.updateConfig({ pushChannel });
  }

  async toggleScope(scope: MeshDeviceCapability, enabled: boolean): Promise<void> {
    const current = new Set(this.config.grantedScopes);
    if (enabled) current.add(scope);
    else current.delete(scope);
    await this.updateConfig({ grantedScopes: [...current] });
  }

  async start(): Promise<void> {
    if (this.started) return;
    if (this.config.gateways.length === 0) {
      this.lastError = "No T3-Mesh gateway configured.";
      this.emit();
      return;
    }
    this.started = true;
    if (!this.deviceToken) {
      try {
        await this.registerDevice();
      } catch (err) {
        this.lastError = err instanceof Error ? err.message : String(err);
        this.emit();
      }
    }
    if (this.deviceToken && this.inForeground) {
      await this.sendHeartbeat("online").catch(() => {});
      this.openStream();
      this.startHeartbeatLoop();
    }
    this.emit();
  }

  async stop(): Promise<void> {
    this.started = false;
    this.closeStream();
    this.stopHeartbeatLoop();
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    this.presence = "offline";
    this.emit();
  }

  async resetCredentials(): Promise<void> {
    await this.stop();
    this.deviceToken = null;
    await this.store.saveDeviceToken(null);
    this.activeGateway = null;
    this.lastError = null;
    this.emit();
  }

  async handleAppStateChange(state: "active" | "background" | "inactive"): Promise<void> {
    const nextForeground = state === "active";
    if (nextForeground === this.inForeground) return;
    this.inForeground = nextForeground;
    if (!this.started || !this.deviceToken) return;

    if (nextForeground) {
      resetGatewayCircuits(this.healthMap);
      this.reconnectAttempt = 0;
      if (this.reconnectTimer) {
        clearTimeout(this.reconnectTimer);
        this.reconnectTimer = null;
      }
      await this.sendHeartbeat("online").catch(() => {});
      await this.pullPendingCommands().catch(() => {});
      this.openStream();
      this.startHeartbeatLoop();
    } else {
      this.stopHeartbeatLoop();
      this.closeStream();
      const bgPresence = this.computeBackgroundPresence();
      this.presence = bgPresence;
      await this.sendHeartbeat(bgPresence).catch(() => {});
      this.emit();
    }
  }

  async handleNetworkRecovery(): Promise<void> {
    resetGatewayCircuits(this.healthMap);
    this.reconnectAttempt = 0;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    this.emit();
    if (!this.started || !this.deviceToken || this.config.gateways.length === 0) return;
    if (this.inForeground) {
      await this.sendHeartbeat("online").catch(() => {});
      await this.pullPendingCommands().catch(() => {});
      this.openStream();
      this.startHeartbeatLoop();
    } else {
      const bgPresence = this.computeBackgroundPresence();
      await this.sendHeartbeat(bgPresence).catch(() => {});
    }
  }

  private resolveActiveClusterId(): string | null {
    return (
      this.activeGateway?.clusterId ??
      this.config.gateways.find((gw) => typeof gw.clusterId === "string" && gw.clusterId.length > 0)
        ?.clusterId ??
      null
    );
  }

  async handleWakeNotification(commandId?: string): Promise<void> {
    if (!this.deviceToken || this.config.gateways.length === 0) return;
    if (commandId && this.seenCommandIds.has(commandId)) return;
    await this.pullPendingCommands();
  }

  private startHeartbeatLoop(): void {
    this.stopHeartbeatLoop();
    this.heartbeatTimer = setInterval(() => {
      if (!this.started || !this.inForeground || !this.deviceToken) return;
      void this.sendHeartbeat("online").catch(() => {});
    }, this.heartbeatIntervalMs);
  }

  private stopHeartbeatLoop(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  async sendHeartbeat(requestedPresence: MeshDevicePresence): Promise<void> {
    if (!this.deviceToken) return;
    try {
      const { gateway, value } = await executeWithGatewayFailover({
        gateways: this.config.gateways,
        healthMap: this.healthMap,
        now: this.now,
        execute: async (gw) => {
          const res = await this.fetchImpl(
            `${gw.baseUrl}/api/mesh/devices/${encodeURIComponent(this.config.deviceId)}/heartbeat`,
            {
              method: "POST",
              headers: {
                "Content-Type": "application/json",
                "X-T3-Device-Token": this.deviceToken!,
              },
              body: JSON.stringify({
                presence: requestedPresence,
                capabilities: ALL_MESH_DEVICE_CAPABILITIES,
                grantedScopes: this.config.grantedScopes,
                pushChannel: this.config.pushChannel,
              }),
            },
          );
          if (res.status === 401 || res.status === 403) {
            throw new Error(`Device unauthorized or revoked (${res.status})`);
          }
          if (!res.ok) {
            throw new Error(`Heartbeat failed (${res.status})`);
          }
          return (await res.json()) as {
            readonly ok: boolean;
            readonly pendingCommands?: ReadonlyArray<MeshDeviceCommand>;
          };
        },
      });
      this.activeGateway = gateway;
      this.presence = requestedPresence;
      this.lastHeartbeatAt = this.now();
      this.lastError = null;
      this.emit();
      if (Array.isArray(value.pendingCommands)) {
        for (const cmd of value.pendingCommands) {
          void this.handleIncomingCommand(cmd);
        }
      }
    } catch (err) {
      this.lastError = err instanceof Error ? err.message : String(err);
      this.emit();
      throw err;
    }
  }

  async pullPendingCommands(): Promise<void> {
    if (!this.deviceToken) return;
    const { gateway, value } = await executeWithGatewayFailover({
      gateways: this.config.gateways,
      healthMap: this.healthMap,
      now: this.now,
      execute: async (gw) => {
        const res = await this.fetchImpl(
          `${gw.baseUrl}/api/mesh/devices/${encodeURIComponent(this.config.deviceId)}/commands/pending`,
          {
            method: "GET",
            headers: {
              Accept: "application/json",
              "X-T3-Device-Token": this.deviceToken!,
            },
          },
        );
        if (!res.ok) {
          throw new Error(`Pending pull failed (${res.status})`);
        }
        return (await res.json()) as {
          readonly commands?: ReadonlyArray<MeshDeviceCommand>;
        };
      },
    });
    this.activeGateway = gateway;
    if (Array.isArray(value.commands)) {
      for (const cmd of value.commands) {
        void this.handleIncomingCommand(cmd);
      }
    }
  }

  private openStream(): void {
    this.closeStream();
    if (!this.started || !this.inForeground || !this.deviceToken) return;
    const now = this.now();
    const candidates = rankCandidateGateways(this.config.gateways, this.healthMap, now);
    const activeCandidate = this.activeGateway
      ? candidates.find((gw) => {
          if (gw.baseUrl.toLowerCase() !== this.activeGateway?.baseUrl.toLowerCase()) return false;
          const health = this.healthMap.get(gw.baseUrl.toLowerCase());
          return (health?.consecutiveFailures ?? 0) === 0 && (health?.circuitOpenUntil ?? 0) <= now;
        })
      : undefined;
    const target = activeCandidate ?? candidates[0];
    if (!target) return;

    const startedAt = this.now();
    const url = `${target.baseUrl}/api/mesh/devices/${encodeURIComponent(this.config.deviceId)}/stream`;
    this.activeStream = this.streamConnector({
      url,
      deviceToken: this.deviceToken,
      onOpen: () => {
        this.reconnectAttempt = 0;
        this.streamConnected = true;
        this.activeGateway = target;
        this.presence = "online";
        this.lastError = null;
        recordGatewaySuccess(this.healthMap, target.baseUrl, Math.max(0, this.now() - startedAt));
        this.emit();
      },
      onCommand: (cmd) => {
        void this.handleIncomingCommand(cmd);
      },
      onError: (err) => {
        this.streamConnected = false;
        this.lastError = err.message;
        recordGatewayFailure(this.healthMap, target.baseUrl, err.message, this.now());
        this.emit();
        this.scheduleStreamReconnect();
      },
      onClose: () => {
        this.streamConnected = false;
        this.emit();
        this.scheduleStreamReconnect();
      },
    });
  }

  private closeStream(): void {
    if (this.activeStream) {
      this.activeStream.close();
      this.activeStream = null;
    }
    this.streamConnected = false;
  }

  private scheduleStreamReconnect(): void {
    if (!this.started || !this.inForeground || !this.deviceToken) return;
    if (this.reconnectTimer) return;
    const delay = Math.min(
      STREAM_RECONNECT_MAX_MS,
      STREAM_RECONNECT_BASE_MS * 2 ** Math.min(this.reconnectAttempt, 4),
    );
    this.reconnectAttempt += 1;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.openStream();
    }, delay);
  }

  private rememberCommandId(commandId: string): void {
    this.seenCommandIds.add(commandId);
    if (this.seenCommandIds.size > MAX_SEEN_COMMAND_IDS) {
      const oldest = this.seenCommandIds.values().next().value;
      if (oldest) this.seenCommandIds.delete(oldest);
    }
  }

  private requestUserApproval(
    command: MeshDeviceCommand,
  ): Promise<{ readonly approved: boolean; readonly note?: string }> {
    return new Promise((resolve) => {
      const entry: MeshEdgePendingApproval = {
        command,
        resolve: (decision) => {
          resolve(decision);
          this.pendingApproval = this.approvalQueue.shift() ?? null;
          this.emit();
        },
      };
      if (!this.pendingApproval) {
        this.pendingApproval = entry;
        this.emit();
      } else {
        this.approvalQueue.push(entry);
      }
    });
  }

  resolveCurrentApproval(approved: boolean, note?: string): void {
    const current = this.pendingApproval;
    if (!current) return;
    current.resolve({ approved, ...(note ? { note } : {}) });
  }

  async handleIncomingCommand(command: MeshDeviceCommand): Promise<void> {
    if (!this.deviceToken) return;
    if (this.seenCommandIds.has(command.commandId)) return;
    this.rememberCommandId(command.commandId);

    if (command.expiresAt <= this.now()) {
      return;
    }

    await this.postCommandAck(command.commandId).catch(() => {});

    if (!this.config.grantedScopes.includes(command.action)) {
      await this.postCommandResult(command.commandId, {
        status: "denied",
        error: `Capability "${command.action}" is not enabled on this Android device.`,
      }).catch(() => {});
      return;
    }

    const needsApproval =
      command.requiresUserApproval || HIGH_SENSITIVITY_CAPABILITIES.has(command.action);
    if (needsApproval) {
      const decision = await this.requestUserApproval(command);
      if (!decision.approved) {
        await this.postCommandResult(command.commandId, {
          status: "denied",
          error: decision.note ?? "User denied request on Android device.",
        }).catch(() => {});
        return;
      }
      if (command.expiresAt <= this.now()) {
        await this.postCommandResult(command.commandId, {
          status: "failed",
          error: "Command expired while awaiting user approval.",
        }).catch(() => {});
        return;
      }
    }

    try {
      const result = await this.executor(command);
      this.handledCommandCount += 1;
      this.emit();
      await this.postCommandResult(command.commandId, {
        status: "completed",
        result,
      });
    } catch (err) {
      await this.postCommandResult(command.commandId, {
        status: "failed",
        error: err instanceof Error ? err.message : String(err),
      }).catch(() => {});
    }
  }

  private async postCommandAck(commandId: string): Promise<void> {
    if (!this.deviceToken) return;
    await executeWithGatewayFailover({
      gateways: this.config.gateways,
      healthMap: this.healthMap,
      now: this.now,
      execute: async (gw) => {
        const res = await this.fetchImpl(
          `${gw.baseUrl}/api/mesh/devices/${encodeURIComponent(this.config.deviceId)}/commands/${encodeURIComponent(commandId)}/ack`,
          {
            method: "POST",
            headers: {
              "X-T3-Device-Token": this.deviceToken!,
            },
          },
        );
        if (!res.ok) throw new Error(`Ack failed (${res.status})`);
        return true;
      },
    });
  }

  private async postCommandResult(
    commandId: string,
    payload: {
      readonly status: "completed" | "failed" | "denied";
      readonly result?: unknown;
      readonly error?: string;
    },
  ): Promise<void> {
    if (!this.deviceToken) return;
    await executeWithGatewayFailover({
      gateways: this.config.gateways,
      healthMap: this.healthMap,
      now: this.now,
      execute: async (gw) => {
        const res = await this.fetchImpl(
          `${gw.baseUrl}/api/mesh/devices/${encodeURIComponent(this.config.deviceId)}/commands/${encodeURIComponent(commandId)}/result`,
          {
            method: "POST",
            headers: {
              "Content-Type": "application/json",
              "X-T3-Device-Token": this.deviceToken!,
            },
            body: JSON.stringify(payload),
          },
        );
        if (!res.ok) throw new Error(`Result report failed (${res.status})`);
        return true;
      },
    });
  }
}
