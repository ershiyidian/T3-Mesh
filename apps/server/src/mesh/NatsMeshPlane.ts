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
  isValidFieldSyncState,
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
 * Integrated NATS JetStream control plane (R=3 Raft) for T3-Mesh:
 * T3_ACTIVITY stream + t3_turn_bindings, t3_nodes, and t3_config KV buckets.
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
  readonly meshRelease: string;
}

export const MESH_RELEASE_VERSION = "0.1.14-mesh.15";

const sc = StringCodec();
const ACTIVITY_STREAM = "T3_ACTIVITY";
const KV_TURN_BINDINGS = "t3_turn_bindings";
const KV_NODES = "t3_nodes";
const KV_CONFIG = "t3_config";
const KV_DEVICES = "t3_devices";
const KV_DEVICE_COMMANDS = "t3_device_commands";
const KV_TRUST = "t3_trust";
const KV_THREAD_LEASES = "t3_thread_leases";
const KV_SCHEDULE_LEASES = "t3_schedule_leases";
const HEARTBEAT_INTERVAL_MS = 10_000;
const NODE_TTL_MS = 30_000;
const TURN_BINDING_TTL_MS = 4 * 60 * 60 * 1000;

let activeNc: NatsConnection | null = null;
let activeJs: JetStreamClient | null = null;
let activeJsm: JetStreamManager | null = null;
let activeReplicas = 1;
let kvTurnBindings: KV | null = null;
let kvNodes: KV | null = null;
let kvConfig: KV | null = null;
let kvDevices: KV | null = null;
let kvDeviceCommands: KV | null = null;
let kvTrust: KV | null = null;
let kvThreadLeases: KV | null = null;
let kvScheduleLeases: KV | null = null;
const codexRecipientsMap = new Map<string, { readonly environmentId: string; readonly publicKey: string; readonly updatedAt: number }>();
let codexEnvelopeInstallHandler: ((sealed: string | null) => void) | null = null;
let lastAppliedCodexEnvelopeRev = 0;

const connectionReadyListeners = new Set<(ctx: {
  readonly nc: NatsConnection;
  readonly js: JetStreamClient;
  readonly jsm: JetStreamManager;
  readonly nodeId: string;
  readonly replicas: number;
}) => void>();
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
  const maxMsgs = 500;
  const maxBytes = 2 * 1024 * 1024;
  const maxAgeNs = 24 * 60 * 60 * 1_000_000_000; // 24 hours in ns
  const cfg = {
    name: ACTIVITY_STREAM,
    subjects: ["t3.activity.>"],
    retention: RetentionPolicy.Limits,
    storage: StorageType.File,
    num_replicas: replicas,
    max_msgs: maxMsgs,
    max_bytes: maxBytes,
    max_age: maxAgeNs,
  };
  try {
    const existing = await jsm.streams.info(ACTIVITY_STREAM);
    if (
      existing.config.max_msgs !== maxMsgs ||
      existing.config.max_bytes !== maxBytes ||
      existing.config.max_age !== maxAgeNs
    ) {
      await jsm.streams.update(ACTIVITY_STREAM, {
        ...existing.config,
        max_msgs: maxMsgs,
        max_bytes: maxBytes,
        max_age: maxAgeNs,
      }).catch(() => {});
    }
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
            const rawKey = entry.key;
            if (rawKey.startsWith("codex_recipient.")) {
              const rec = JSON.parse(sc.decode(entry.value)) as {
                readonly environmentId?: string;
                readonly publicKey?: string;
                readonly updatedAt?: number;
              };
              if (typeof rec.environmentId === "string" && typeof rec.publicKey === "string") {
                codexRecipientsMap.set(rec.environmentId, {
                  environmentId: rec.environmentId,
                  publicKey: rec.publicKey,
                  updatedAt: typeof rec.updatedAt === "number" ? rec.updatedAt : Date.now(),
                });
              }
              continue;
            }
            if (rawKey === "codex_envelopes") {
              const envPayload = JSON.parse(sc.decode(entry.value)) as {
                readonly originNodeId?: string;
                readonly rev?: number;
                readonly envelopes?: Readonly<Record<string, string>> | null;
              };
              const rev = typeof envPayload.rev === "number" ? envPayload.rev : 0;
              if (envPayload.originNodeId === selfNodeId || rev <= lastAppliedCodexEnvelopeRev) continue;
              lastAppliedCodexEnvelopeRev = rev;
              if (codexEnvelopeInstallHandler) {
                if (envPayload.envelopes === null) {
                  codexEnvelopeInstallHandler(null);
                } else if (selfNodeId && envPayload.envelopes && typeof envPayload.envelopes[selfNodeId] === "string") {
                  codexEnvelopeInstallHandler(envPayload.envelopes[selfNodeId]!);
                }
              }
              continue;
            }
            const payload = JSON.parse(sc.decode(entry.value)) as {
              readonly originNodeId?: string;
              readonly state?: ClusterFieldSyncState;
            };
            if (payload.originNodeId === selfNodeId) continue;
            if (payload.state) {
              if (isValidFieldSyncState(payload.state)) {
                if (configReceiver) configReceiver(payload.state);
                else startupConfig.set(rawKey, payload.state);
              }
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
      activeJsm = jsm;
      activeReplicas = replicas;

      await ensureStream(jsm, replicas);
      kvTurnBindings = await ensureKv(js, KV_TURN_BINDINGS, TURN_BINDING_TTL_MS, replicas);
      kvNodes = await ensureKv(js, KV_NODES, NODE_TTL_MS, replicas);
      kvConfig = await ensureKv(js, KV_CONFIG, 0, replicas);
      kvDevices = await ensureKv(js, KV_DEVICES, 0, replicas);
      kvDeviceCommands = await ensureKv(js, KV_DEVICE_COMMANDS, 24 * 60 * 60 * 1000, replicas);
      kvTrust = await ensureKv(js, KV_TRUST, 0, replicas);
      kvThreadLeases = await ensureKv(js, KV_THREAD_LEASES, 0, replicas);
      kvScheduleLeases = await ensureKv(js, KV_SCHEDULE_LEASES, 10 * 60 * 1000, replicas);
      initializedBuckets = [
        KV_TURN_BINDINGS,
        KV_NODES,
        KV_CONFIG,
        KV_DEVICES,
        KV_DEVICE_COMMANDS,
        KV_TRUST,
        KV_THREAD_LEASES,
        KV_SCHEDULE_LEASES,
      ];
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

      startKvWatchers(nc);
      if (selfNodeId) {
        for (const listener of connectionReadyListeners) {
          try {
            listener({ nc, js, jsm, nodeId: selfNodeId, replicas });
          } catch {}
        }
      }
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
    meshRelease: MESH_RELEASE_VERSION,
  };
}

export function getActiveNatsRuntime(): {
  readonly nc: NatsConnection;
  readonly js: JetStreamClient;
  readonly jsm: JetStreamManager;
  readonly nodeId: string;
  readonly replicas: number;
  readonly kvTrust: KV | null;
  readonly kvThreadLeases: KV | null;
  readonly kvScheduleLeases: KV | null;
} | null {
  if (!activeNc || activeNc.isClosed() || !activeJs || !activeJsm || !selfNodeId) {
    return null;
  }
  return {
    nc: activeNc,
    js: activeJs,
    jsm: activeJsm,
    nodeId: selfNodeId,
    replicas: activeReplicas,
    kvTrust,
    kvThreadLeases,
    kvScheduleLeases,
  };
}

const startupConfig = new Map<string, ClusterFieldSyncState>();
let configReceiver: ((state:ClusterFieldSyncState)=>void) | undefined;
export function receiveClusterConfig(listener:(state:ClusterFieldSyncState)=>void) {
  configReceiver = listener;
  for (const state of startupConfig.values()) listener(state);
  startupConfig.clear();
  return ()=>{if(configReceiver===listener) configReceiver=undefined;};
}

export async function publishClusterConfig(state:ClusterFieldSyncState) {
  const bucket=kvConfig;
  if(!bucket || !selfNodeId || !activeNc || activeNc.isClosed()) throw new Error("Mesh unavailable");
  await bucket.put("cluster_fields."+sanitizeKvKey(selfNodeId),sc.encode(JSON.stringify({originNodeId:selfNodeId,state})));
}

export function onNatsMeshReady(
  listener: (ctx: {
    readonly nc: NatsConnection;
    readonly js: JetStreamClient;
    readonly jsm: JetStreamManager;
    readonly nodeId: string;
    readonly replicas: number;
  }) => void,
): () => void {
  connectionReadyListeners.add(listener);
  const current = getActiveNatsRuntime();
  if (current) {
    try {
      listener(current);
    } catch {}
  }
  return () => {
    connectionReadyListeners.delete(listener);
  };
}

export async function shutdownNatsMeshPlane(): Promise<void> {
  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }
  setMcpActivityRemotePublisher(null);
  setGeminiTurnBindingReplicationHooks(null);
  if (kvNodes && selfNodeId && activeNc && !activeNc.isClosed()) {
    await kvNodes.delete(sanitizeKvKey(selfNodeId)).catch(() => {});
  }
  if (activeNc && !activeNc.isClosed()) {
    await activeNc.drain().catch(() => {});
  }
  activeNc = null;
  activeJs = null;
  activeJsm = null;
  kvTurnBindings = null;
  kvNodes = null;
  startupConfig.clear();
  kvConfig = null;
  kvDevices = null;
  kvDeviceCommands = null;
  kvTrust = null;
  kvThreadLeases = null;
  kvScheduleLeases = null;
  onlineNodesMap.clear();
}

export function publishMeshCodexRecipient(environmentId: string, publicKey: string): void {
  codexRecipientsMap.set(environmentId, { environmentId, publicKey, updatedAt: Date.now() });
  if (!kvConfig) return;
  const body = sc.encode(JSON.stringify({ environmentId, publicKey, updatedAt: Date.now() }));
  void kvConfig.put(`codex_recipient.${sanitizeKvKey(environmentId)}`, body).catch(() => {});
}

export function listKnownMeshCodexRecipients(): ReadonlyArray<{
  readonly environmentId: string;
  readonly publicKey: string;
}> {
  return [...codexRecipientsMap.values()].map(({ environmentId, publicKey }) => ({
    environmentId,
    publicKey,
  }));
}

export function publishSealedCodexEnvelopes(
  originNodeId: string,
  envelopes: Readonly<Record<string, string>> | null,
): void {
  if (!kvConfig) return;
  const rev = Math.max(Date.now(), lastAppliedCodexEnvelopeRev + 1);
  lastAppliedCodexEnvelopeRev = rev;
  const body = sc.encode(JSON.stringify({ originNodeId, rev, envelopes }));
  void kvConfig.put("codex_envelopes", body).catch(() => {});
}

export function setMeshCodexEnvelopeInstallHandler(
  handler: ((sealed: string | null) => void) | null,
): void {
  codexEnvelopeInstallHandler = handler;
}
