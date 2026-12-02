// @effect-diagnostics nodeBuiltinImport:off globalDate:off globalProcess:off globalTimers:off
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import {
  connect,
  RetentionPolicy,
  StorageType,
  StringCodec,
  type JetStreamClient,
  type JetStreamManager,
  type KV,
  type NatsConnection,
} from "nats";
import {
  applyReplicatedClusterFieldSync,
  setClusterConfigReplicationHook,
  type ClusterFieldSyncState,
} from "./ClusterConfigSync.ts";
import {
  applyReplicatedTurnBinding,
  applyReplicatedTurnUnbinding,
  setGeminiTurnBindingReplicationHooks,
  type GeminiTurnBinding,
} from "../mcp/GeminiTurnBindings.ts";
import {
  ingestRemoteMcpActivityEvent,
  setMcpActivityRemotePublisher,
  type McpActivityEventV1,
} from "../mcp/McpActivityIngress.ts";

/**
 * First-class integrated NATS JetStream control plane for T3-Mesh.
 *
 * Unifies all 5 nodes onto a single R=3 Raft substrate:
 * - Stream `T3_ACTIVITY` (`t3.activity.>`): replicated durable MCP tool activity
 * - KV `t3_turn_bindings`: replicated active Gemini turn bindings (TTL 4h)
 * - KV `t3_nodes`: live 5-node heartbeat roster (TTL 30s)
 * - KV `t3_config`: Raft-backed cluster field config sync
 */

export interface NatsMeshClientConfig {
  readonly servers: ReadonlyArray<string>;
  readonly token?: string;
  readonly nodeId?: string;
  readonly label?: string;
  readonly replicas?: number;
}

export interface NatsMeshNodeRecord {
  readonly nodeId: string;
  readonly label: string;
  readonly hostname: string;
  readonly pid: number;
  readonly startedAt: number;
  readonly updatedAt: number;
}

export interface NatsMeshStatusSnapshot {
  readonly enabled: boolean;
  readonly connected: boolean;
  readonly server: string | null;
  readonly nodeId: string | null;
  readonly label: string | null;
  readonly streamName: string | null;
  readonly kvBuckets: ReadonlyArray<string>;
  readonly onlineNodes: ReadonlyArray<NatsMeshNodeRecord>;
  readonly lastError: string | null;
}

const sc = StringCodec();
const ACTIVITY_STREAM = "T3_ACTIVITY";
const KV_TURN_BINDINGS = "t3_turn_bindings";
const KV_NODES = "t3_nodes";
const KV_CONFIG = "t3_config";
const KV_DEVICES = "t3_devices";
const KV_DEVICE_COMMANDS = "t3_device_commands";
const HEARTBEAT_INTERVAL_MS = 10_000;
const NODE_TTL_MS = 30_000;
const TURN_BINDING_TTL_MS = 4 * 60 * 60 * 1000;

let activeNc: NatsConnection | null = null;
let activeJs: JetStreamClient | null = null;
let kvTurnBindings: KV | null = null;
let kvNodes: KV | null = null;
let kvConfig: KV | null = null;
let kvDevices: KV | null = null;
let kvDeviceCommands: KV | null = null;
let deviceReplicationHandler: ((kind: "device" | "command", value: unknown) => void) | null = null;
let deviceReplicationSnapshot:
  | (() => ReadonlyArray<{ kind: "device" | "command"; id: string; value: unknown }>)
  | null = null;
let heartbeatTimer: ReturnType<typeof setInterval> | null = null;
let enabledFlag = false;
let selfNodeId: string | null = null;
let selfLabel: string | null = null;
let selfStartedAt = Date.now();
let lastErrorMessage: string | null = null;
let initializedStreamName: string | null = null;
let initializedBuckets: Array<string> = [];
const onlineNodesMap = new Map<string, NatsMeshNodeRecord>();

function loadNatsClientConfig(stateDir: string): NatsMeshClientConfig | null {
  const envServers = process.env.T3_NATS_SERVERS?.trim();
  if (envServers) {
    const servers = envServers
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    if (servers.length > 0) {
      return {
        servers,
        ...(process.env.T3_NATS_TOKEN?.trim() ? { token: process.env.T3_NATS_TOKEN.trim() } : {}),
        ...(process.env.T3_NATS_NODE_ID?.trim()
          ? { nodeId: process.env.T3_NATS_NODE_ID.trim() }
          : {}),
        ...(process.env.T3_NATS_LABEL?.trim() ? { label: process.env.T3_NATS_LABEL.trim() } : {}),
      };
    }
  }
  const configPath = NodePath.join(stateDir, "nats-client.json");
  if (!NodeFS.existsSync(configPath)) return null;
  try {
    const parsed = JSON.parse(
      NodeFS.readFileSync(configPath, "utf8"),
    ) as Partial<NatsMeshClientConfig>;
    if (Array.isArray(parsed.servers) && parsed.servers.length > 0) {
      return {
        servers: parsed.servers.filter(
          (s): s is string => typeof s === "string" && s.trim().length > 0,
        ),
        ...(typeof parsed.token === "string" && parsed.token.trim()
          ? { token: parsed.token.trim() }
          : {}),
        ...(typeof parsed.nodeId === "string" && parsed.nodeId.trim()
          ? { nodeId: parsed.nodeId.trim() }
          : {}),
        ...(typeof parsed.label === "string" && parsed.label.trim()
          ? { label: parsed.label.trim() }
          : {}),
        ...(typeof parsed.replicas === "number" && parsed.replicas >= 1
          ? { replicas: parsed.replicas }
          : {}),
      };
    }
  } catch (err) {
    lastErrorMessage = `Failed to read nats-client.json: ${String(err)}`;
  }
  return null;
}

function readEnvironmentIdFromStateDir(stateDir: string): string {
  try {
    const envPath = NodePath.join(stateDir, "environment-id");
    if (NodeFS.existsSync(envPath)) {
      const val = NodeFS.readFileSync(envPath, "utf8").trim();
      if (val) return val;
    }
  } catch {}
  return NodeOS.hostname();
}

async function ensureStream(jsm: JetStreamManager, replicas: number): Promise<void> {
  const cfg = {
    name: ACTIVITY_STREAM,
    subjects: ["t3.activity.>"],
    retention: RetentionPolicy.Limits,
    storage: StorageType.File,
    num_replicas: replicas,
    max_msgs: 50_000,
    max_age: 7 * 24 * 60 * 60 * 1_000_000_000, // 7 days in ns
  };
  try {
    await jsm.streams.info(ACTIVITY_STREAM);
  } catch {
    try {
      await jsm.streams.add(cfg);
    } catch {
      // Fallback to 1 replica if running against a single-node test broker
      if (replicas > 1) {
        await jsm.streams.add({ ...cfg, num_replicas: 1 });
      } else {
        throw new Error(`Unable to provision stream ${ACTIVITY_STREAM}`);
      }
    }
  }
  initializedStreamName = ACTIVITY_STREAM;
}

async function ensureKv(
  js: JetStreamClient,
  bucket: string,
  ttlMs: number,
  replicas: number,
): Promise<KV> {
  try {
    return await js.views.kv(bucket, {
      history: 1,
      ttl: ttlMs,
      replicas,
      storage: StorageType.File,
    });
  } catch {
    return await js.views.kv(bucket, {
      history: 1,
      ttl: ttlMs,
      replicas: 1,
      storage: StorageType.File,
    });
  }
}

function sanitizeKvKey(raw: string): string {
  return raw.replace(/[^a-zA-Z0-9._-]/g, "_");
}

async function publishHeartbeat(): Promise<void> {
  if (!kvNodes || !selfNodeId) return;
  const rec: NatsMeshNodeRecord = {
    nodeId: selfNodeId,
    label: selfLabel ?? NodeOS.hostname(),
    hostname: NodeOS.hostname(),
    pid: process.pid,
    startedAt: selfStartedAt,
    updatedAt: Date.now(),
  };
  onlineNodesMap.set(selfNodeId, rec);
  try {
    await kvNodes.put(sanitizeKvKey(selfNodeId), sc.encode(JSON.stringify(rec)));
  } catch {}
}

function startKvWatchers(nc: NatsConnection): void {
  // 1. Watch live nodes
  if (kvNodes) {
    const bucket = kvNodes;
    void (async () => {
      try {
        const iter = await bucket.watch();
        for await (const entry of iter) {
          if (nc.isClosed()) break;
          if (entry.operation === "DEL" || entry.operation === "PURGE") {
            onlineNodesMap.delete(entry.key);
            continue;
          }
          try {
            const rec = JSON.parse(sc.decode(entry.value)) as NatsMeshNodeRecord;
            if (rec && typeof rec.nodeId === "string") {
              onlineNodesMap.set(rec.nodeId, rec);
            }
          } catch {}
        }
      } catch {}
    })();
  }

  // 2. Watch replicated turn bindings
  if (kvTurnBindings) {
    const bucket = kvTurnBindings;
    void (async () => {
      try {
        const iter = await bucket.watch();
        for await (const entry of iter) {
          if (nc.isClosed()) break;
          if (entry.operation === "DEL" || entry.operation === "PURGE") {
            applyReplicatedTurnUnbinding(entry.key);
            continue;
          }
          try {
            const payload = JSON.parse(sc.decode(entry.value)) as {
              readonly originNodeId?: string;
              readonly binding?: GeminiTurnBinding;
            };
            if (payload.originNodeId === selfNodeId) continue;
            if (payload.binding) {
              applyReplicatedTurnBinding(payload.binding);
            }
          } catch {}
        }
      } catch {}
    })();
  }

  // 3. Watch replicated cluster config
  if (kvConfig) {
    const bucket = kvConfig;
    void (async () => {
      try {
        const iter = await bucket.watch();
        for await (const entry of iter) {
          if (nc.isClosed()) break;
          if (entry.operation === "DEL" || entry.operation === "PURGE") continue;
          try {
            const payload = JSON.parse(sc.decode(entry.value)) as {
              readonly originNodeId?: string;
              readonly state?: ClusterFieldSyncState;
            };
            if (payload.originNodeId === selfNodeId) continue;
            if (payload.state) {
              applyReplicatedClusterFieldSync(payload.state);
            }
          } catch {}
        }
      } catch {}
    })();
  }

  for (const [bucket, kind] of [
    [kvDevices, "device"],
    [kvDeviceCommands, "command"],
  ] as const) {
    if (!bucket) continue;
    void (async () => {
      try {
        const iter = await bucket.watch();
        for await (const entry of iter) {
          if (nc.isClosed() || entry.operation === "DEL" || entry.operation === "PURGE") continue;
          try {
            const payload = JSON.parse(sc.decode(entry.value)) as {
              originNodeId?: string;
              value?: unknown;
            };
            if (payload.originNodeId !== selfNodeId && payload.value !== undefined)
              deviceReplicationHandler?.(kind, payload.value);
          } catch {}
        }
      } catch {}
    })();
  }

  const deviceSub = nc.subscribe("t3.device.cmd.>");
  void (async () => {
    try {
      for await (const message of deviceSub) {
        if (nc.isClosed()) break;
        try {
          const payload = JSON.parse(sc.decode(message.data)) as {
            originNodeId?: string;
            value?: unknown;
          };
          if (payload.originNodeId !== selfNodeId && payload.value !== undefined)
            deviceReplicationHandler?.("command", payload.value);
        } catch {}
      }
    } catch {}
  })();
  const deviceResultSub = nc.subscribe("t3.device.result.>");
  void (async () => {
    try {
      for await (const message of deviceResultSub) {
        if (nc.isClosed()) break;
        try {
          const payload = JSON.parse(sc.decode(message.data)) as {
            originNodeId?: string;
            value?: unknown;
          };
          if (payload.originNodeId !== selfNodeId && payload.value !== undefined)
            deviceReplicationHandler?.("command", payload.value);
        } catch {}
      }
    } catch {}
  })();

  // 4. Subscribe to live cross-node MCP activity fanout (core NATS subject mirrored by JetStream T3_ACTIVITY)
  const sub = nc.subscribe("t3.activity.>");
  void (async () => {
    try {
      for await (const msg of sub) {
        if (nc.isClosed()) break;
        try {
          const payload = JSON.parse(sc.decode(msg.data)) as {
            readonly originNodeId?: string;
            readonly event?: McpActivityEventV1;
          };
          if (payload.originNodeId === selfNodeId) continue;
          if (payload.event) {
            ingestRemoteMcpActivityEvent(payload.event);
          }
        } catch {}
      }
    } catch {}
  })();
}

export function configureNatsMeshPlane(stateDir: string): void {
  const cfg = loadNatsClientConfig(stateDir);
  if (!cfg || cfg.servers.length === 0) {
    enabledFlag = false;
    return;
  }
  if (activeNc && !activeNc.isClosed()) {
    return;
  }
  enabledFlag = true;
  selfNodeId = cfg.nodeId ?? readEnvironmentIdFromStateDir(stateDir);
  selfLabel = cfg.label ?? NodeOS.hostname();
  selfStartedAt = Date.now();
  const replicas = cfg.replicas ?? Math.min(3, cfg.servers.length);

  void (async () => {
    try {
      const nc = await connect({
        servers: [...cfg.servers],
        ...(cfg.token ? { token: cfg.token } : {}),
        name: `t3-mesh-${selfLabel}`,
        maxReconnectAttempts: -1,
        reconnectTimeWait: 2_000,
      });
      activeNc = nc;
      lastErrorMessage = null;
      const jsm = await nc.jetstreamManager();
      const js = nc.jetstream();
      activeJs = js;

      await ensureStream(jsm, replicas);
      kvTurnBindings = await ensureKv(js, KV_TURN_BINDINGS, TURN_BINDING_TTL_MS, replicas);
      kvNodes = await ensureKv(js, KV_NODES, NODE_TTL_MS, replicas);
      kvConfig = await ensureKv(js, KV_CONFIG, 0, replicas);
      kvDevices = await ensureKv(js, KV_DEVICES, 0, replicas);
      kvDeviceCommands = await ensureKv(js, KV_DEVICE_COMMANDS, 24 * 60 * 60 * 1000, replicas);
      initializedBuckets = [KV_TURN_BINDINGS, KV_NODES, KV_CONFIG, KV_DEVICES, KV_DEVICE_COMMANDS];
      for (const item of deviceReplicationSnapshot?.() ?? []) {
        const bucket = item.kind === "device" ? kvDevices : kvDeviceCommands;
        if (bucket)
          await bucket
            .put(
              sanitizeKvKey(item.id),
              sc.encode(JSON.stringify({ originNodeId: selfNodeId, value: item.value })),
            )
            .catch(() => {});
      }

      // Wire local modules into NATS replication hooks
      setMcpActivityRemotePublisher((event) => {
        if (!activeJs || !activeNc || activeNc.isClosed()) return;
        const subjSuffix = sanitizeKvKey(event.taskId ?? "unassigned");
        const body = sc.encode(JSON.stringify({ originNodeId: selfNodeId, event }));
        void activeJs
          .publish(`t3.activity.${subjSuffix}`, body, { msgID: event.eventId })
          .catch(() => {});
      });

      setGeminiTurnBindingReplicationHooks({
        onUpsert: (binding) => {
          if (!kvTurnBindings) return;
          const body = sc.encode(JSON.stringify({ originNodeId: selfNodeId, binding }));
          void kvTurnBindings.put(sanitizeKvKey(binding.turnRefId), body).catch(() => {});
        },
        onDelete: (turnRefId) => {
          if (!kvTurnBindings) return;
          void kvTurnBindings.delete(sanitizeKvKey(turnRefId)).catch(() => {});
        },
      });

      setClusterConfigReplicationHook((state) => {
        if (!kvConfig) return;
        const body = sc.encode(JSON.stringify({ originNodeId: selfNodeId, state }));
        void kvConfig.put("cluster_fields", body).catch(() => {});
      });

      startKvWatchers(nc);
      await publishHeartbeat();
      heartbeatTimer = setInterval(() => {
        void publishHeartbeat();
      }, HEARTBEAT_INTERVAL_MS);
      if (heartbeatTimer.unref) heartbeatTimer.unref();
    } catch (err) {
      lastErrorMessage = err instanceof Error ? err.message : String(err);
    }
  })();
}

export function setMeshDeviceReplicationHandler(
  handler: ((kind: "device" | "command", value: unknown) => void) | null,
): void {
  deviceReplicationHandler = handler;
}

export function setMeshDeviceReplicationSnapshot(
  provider:
    | (() => ReadonlyArray<{ kind: "device" | "command"; id: string; value: unknown }>)
    | null,
): void {
  deviceReplicationSnapshot = provider;
}

export function replicateMeshDevice(kind: "device" | "command", id: string, value: unknown): void {
  const bucket = kind === "device" ? kvDevices : kvDeviceCommands;
  if (!bucket || !activeNc || activeNc.isClosed()) return;
  const body = sc.encode(JSON.stringify({ originNodeId: selfNodeId, value }));
  void bucket.put(sanitizeKvKey(id), body).catch(() => {});
  if (kind === "command" && activeNc) {
    const status =
      value && typeof value === "object" ? (value as { status?: string }).status : undefined;
    const subject =
      status && ["completed", "failed", "denied", "expired"].includes(status)
        ? `t3.device.result.${sanitizeKvKey(id)}`
        : `t3.device.cmd.${sanitizeKvKey(id)}`;
    activeNc.publish(subject, body);
  }
}

export function getNatsMeshStatus(): NatsMeshStatusSnapshot {
  const now = Date.now();
  const freshNodes = [...onlineNodesMap.values()].filter(
    (n) => now - n.updatedAt <= NODE_TTL_MS * 2,
  );
  return {
    enabled: enabledFlag,
    connected: Boolean(activeNc && !activeNc.isClosed()),
    server: activeNc && !activeNc.isClosed() ? activeNc.getServer() : null,
    nodeId: selfNodeId,
    label: selfLabel,
    streamName: initializedStreamName,
    kvBuckets: initializedBuckets,
    onlineNodes: freshNodes,
    lastError: lastErrorMessage,
  };
}

export async function shutdownNatsMeshPlane(): Promise<void> {
  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }
  setMcpActivityRemotePublisher(null);
  setGeminiTurnBindingReplicationHooks(null);
  setClusterConfigReplicationHook(null);
  if (activeNc && !activeNc.isClosed()) {
    await activeNc.drain().catch(() => {});
  }
  activeNc = null;
  activeJs = null;
  kvTurnBindings = null;
  kvNodes = null;
  kvConfig = null;
  kvDevices = null;
  kvDeviceCommands = null;
  onlineNodesMap.clear();
}
