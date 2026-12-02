import * as SecureStore from "expo-secure-store";

import { uuidv4 } from "../../lib/uuid";
import {
  ALL_MESH_DEVICE_CAPABILITIES,
  createDefaultMeshEdgeConfig,
  DEFAULT_GRANTED_SCOPES,
  type MeshBootstrapGateway,
  type MeshDeviceCapability,
  type MeshEdgePersistedConfig,
} from "./types";

const CONFIG_KEY = "t3_mesh_edge_config_v1";
const TOKEN_KEY = "t3_mesh_edge_device_token_v1";
const BOOTSTRAP_FILE_NAME = "mesh-edge-bootstrap.json";
const CONTROL_PAIRING_FILE_NAME = "mesh-control-pairing.json";

export async function readOneTimeControlPairingFile(): Promise<{
  readonly pairingUrl: string;
  readonly cleanup: () => void;
} | null> {
  try {
    const { File, Paths } = await import("expo-file-system");
    const file = new File(Paths.document, CONTROL_PAIRING_FILE_NAME);
    if (!file.exists) return null;
    const raw = await file.text();
    const parsed = JSON.parse(raw.replace(/^\uFEFF/, "")) as { readonly pairingUrl?: unknown };
    const pairingUrl = typeof parsed?.pairingUrl === "string" ? parsed.pairingUrl.trim() : "";
    if (!pairingUrl) return null;
    return {
      pairingUrl,
      cleanup: () => {
        try {
          file.delete();
        } catch {
          // Best-effort cleanup after pairing succeeds.
        }
      },
    };
  } catch {
    return null;
  }
}

export interface MeshEdgeStore {
  readonly loadConfig: () => Promise<MeshEdgePersistedConfig>;
  readonly saveConfig: (config: MeshEdgePersistedConfig) => Promise<void>;
  readonly loadDeviceToken: () => Promise<string | null>;
  readonly saveDeviceToken: (token: string | null) => Promise<void>;
}

const validCapabilities = new Set<string>(ALL_MESH_DEVICE_CAPABILITIES);

export function createNewMeshEdgeConfig(label = "Android Device"): MeshEdgePersistedConfig {
  return createDefaultMeshEdgeConfig(`android-${uuidv4()}`, label);
}

function parseGateways(raw: unknown): ReadonlyArray<MeshBootstrapGateway> {
  if (!Array.isArray(raw)) return [];
  const out: Array<MeshBootstrapGateway> = [];
  for (const item of raw) {
    if (!item || typeof item !== "object") continue;
    const r = item as Record<string, unknown>;
    if (typeof r.baseUrl !== "string" || r.baseUrl.trim().length === 0) continue;
    out.push({
      environmentId: typeof r.environmentId === "string" ? r.environmentId : "gateway",
      label: typeof r.label === "string" && r.label.trim() ? r.label.trim() : r.baseUrl.trim(),
      baseUrl: r.baseUrl.trim().replace(/\/+$/, ""),
      priority: typeof r.priority === "number" && Number.isFinite(r.priority) ? r.priority : 10,
      online: r.online !== false,
    });
  }
  return out;
}

function parseScopes(raw: unknown): ReadonlyArray<MeshDeviceCapability> {
  if (!Array.isArray(raw)) return [...DEFAULT_GRANTED_SCOPES];
  return raw.filter((v): v is MeshDeviceCapability => typeof v === "string" && validCapabilities.has(v));
}

async function readOneTimeBootstrapFile(): Promise<
  | {
      readonly config?: Partial<MeshEdgePersistedConfig>;
      readonly deviceToken?: string;
      readonly cleanup: () => void;
    }
  | null
> {
  try {
    const { File, Paths } = await import("expo-file-system");
    const bootstrapFile = new File(Paths.document, BOOTSTRAP_FILE_NAME);
    if (!bootstrapFile.exists) return null;
    const raw = await bootstrapFile.text();
    const parsed = JSON.parse(raw.replace(/^\uFEFF/, "")) as {
      readonly config?: Partial<MeshEdgePersistedConfig>;
      readonly deviceToken?: string;
    };
    if (!parsed || typeof parsed !== "object") return null;
    return {
      ...parsed,
      cleanup: () => {
        try {
          bootstrapFile.delete();
        } catch {
          // Best-effort cleanup after SecureStore persistence succeeds.
        }
      },
    };
  } catch {
    return null;
  }
}

export function createSecureMeshEdgeStore(defaultLabel = "Android Device"): MeshEdgeStore {
  return {
    loadConfig: async () => {
      const fallback = createNewMeshEdgeConfig(defaultLabel);
      try {
        const bootstrap = await readOneTimeBootstrapFile();
        if (bootstrap) {
          if (typeof bootstrap.deviceToken === "string" && bootstrap.deviceToken.trim().length > 0) {
            await SecureStore.setItemAsync(TOKEN_KEY, bootstrap.deviceToken.trim());
          }
          if (bootstrap.config && typeof bootstrap.config === "object") {
            const merged: MeshEdgePersistedConfig = {
              enabled: bootstrap.config.enabled === true,
              deviceId:
                typeof bootstrap.config.deviceId === "string" &&
                bootstrap.config.deviceId.trim().length > 0
                  ? bootstrap.config.deviceId.trim()
                  : fallback.deviceId,
              label:
                typeof bootstrap.config.label === "string" &&
                bootstrap.config.label.trim().length > 0
                  ? bootstrap.config.label.trim()
                  : fallback.label,
              gateways: parseGateways(bootstrap.config.gateways),
              grantedScopes: parseScopes(bootstrap.config.grantedScopes),
              pushChannel:
                bootstrap.config.pushChannel &&
                (bootstrap.config.pushChannel.kind === "fcm" ||
                  bootstrap.config.pushChannel.kind === "unifiedpush" ||
                  bootstrap.config.pushChannel.kind === "poll-only")
                  ? bootstrap.config.pushChannel
                  : fallback.pushChannel,
              keepForegroundNotification: bootstrap.config.keepForegroundNotification === true,
            };
            await SecureStore.setItemAsync(CONFIG_KEY, JSON.stringify(merged));
            bootstrap.cleanup();
            return merged;
          }
          bootstrap.cleanup();
        }
        const raw = await SecureStore.getItemAsync(CONFIG_KEY);
        if (!raw) {
          await SecureStore.setItemAsync(CONFIG_KEY, JSON.stringify(fallback)).catch(() => {});
          return fallback;
        }
        const parsed = JSON.parse(raw) as Partial<MeshEdgePersistedConfig>;
        const pushRaw = parsed.pushChannel;
        const pushKind =
          pushRaw &&
          (pushRaw.kind === "fcm" || pushRaw.kind === "unifiedpush" || pushRaw.kind === "poll-only")
            ? pushRaw.kind
            : "poll-only";
        return {
          enabled: parsed.enabled === true,
          deviceId:
            typeof parsed.deviceId === "string" && parsed.deviceId.trim().length > 0
              ? parsed.deviceId.trim()
              : fallback.deviceId,
          label:
            typeof parsed.label === "string" && parsed.label.trim().length > 0
              ? parsed.label.trim()
              : fallback.label,
          gateways: parseGateways(parsed.gateways),
          grantedScopes: parseScopes(parsed.grantedScopes),
          pushChannel: {
            kind: pushKind,
            ...(typeof pushRaw?.token === "string" && pushRaw.token.trim()
              ? { token: pushRaw.token.trim() }
              : {}),
            ...(typeof pushRaw?.endpoint === "string" && pushRaw.endpoint.trim()
              ? { endpoint: pushRaw.endpoint.trim() }
              : {}),
            updatedAt: typeof pushRaw?.updatedAt === "number" ? pushRaw.updatedAt : Date.now(),
          },
          keepForegroundNotification: parsed.keepForegroundNotification === true,
        };
      } catch {
        return fallback;
      }
    },
    saveConfig: async (config) => {
      await SecureStore.setItemAsync(CONFIG_KEY, JSON.stringify(config));
    },
    loadDeviceToken: async () => {
      try {
        const value = await SecureStore.getItemAsync(TOKEN_KEY);
        return value && value.trim().length > 0 ? value.trim() : null;
      } catch {
        return null;
      }
    },
    saveDeviceToken: async (token) => {
      if (!token) {
        await SecureStore.deleteItemAsync(TOKEN_KEY).catch(() => {});
        return;
      }
      await SecureStore.setItemAsync(TOKEN_KEY, token);
    },
  };
}
