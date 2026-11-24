import {
  ProviderDriverKind,
  ProviderInstanceId,
  type ProviderInstanceConfig,
  type ProviderInstanceConfigMap,
} from "./providerInstance.ts";

export const MESH_CODEX = {
  instanceId: ProviderInstanceId.make("codex"),
  driver: ProviderDriverKind.make("codex"),
  displayName: "Codex",
  config: { setupMode: "managed" },
} as const;

export const MESH_GEMINI_WEB = {
  instanceId: ProviderInstanceId.make("gemini-web"),
  driver: ProviderDriverKind.make("acpRegistry"),
  displayName: "Gemini Web",
  taskUrl: "https://gemini.google.com/app",
  connectorsUrl: "https://gemini.google.com/customize/connectors",
  config: { source: "local" },
} as const;

export const MESH_SOURCES = [MESH_CODEX, MESH_GEMINI_WEB] as const;

export function resolveMeshSourceInstance(
  source: (typeof MESH_SOURCES)[number],
  instances: ProviderInstanceConfigMap,
): ProviderInstanceConfig {
  const saved = instances[source.instanceId];
  const instance = saved?.driver === source.driver ? saved : undefined;
  const config = instance?.config;
  return {
    ...instance,
    driver: source.driver,
    displayName: source.displayName,
    config: {
      ...(typeof config === "object" && config !== null && !Array.isArray(config) ? config : {}),
      ...source.config,
    },
  };
}
