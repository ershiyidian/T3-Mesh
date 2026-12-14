import {
  type AuthMcpClientAccess,
  EnvironmentId,
  ProjectId,
  ProviderInteractionMode,
  RuntimeMode,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";

export const MESH_EXECUTION_RESOLVE_PATH = "/api/mesh/execution/resolve";
export const MESH_EXECUTION_WS_PATH = "/api/mesh/execution/ws";
export const MESH_EXECUTION_DEFAULT_TICKET_TTL_MS = 5 * 60 * 1000;
export const MESH_EXECUTION_TICKET_REUSE_MARGIN_MS = 60 * 1000;
export const MESH_EXECUTION_DEFAULT_RESOLVE_TIMEOUT_MS = 10_000;

export const MeshExecutionResolveRequest = Schema.Struct({
  expectedEnvironmentId: EnvironmentId,
  projectId: ProjectId,
  requestedRuntimeMode: Schema.optional(RuntimeMode),
});
export type MeshExecutionResolveRequest = typeof MeshExecutionResolveRequest.Type;

export const MeshExecutionResolveResponse = Schema.Struct({
  environmentId: EnvironmentId,
  projectId: ProjectId,
  cwd: Schema.String,
  wsPath: Schema.String,
  ticket: Schema.String,
  expiresAtMillis: Schema.Number,
  grantedAccess: RuntimeMode,
  execServerGeneration: Schema.Number,
});
export type MeshExecutionResolveResponse = typeof MeshExecutionResolveResponse.Type;

export const RUNTIME_MODE_RANK: Readonly<Record<RuntimeMode, number>> = {
  "approval-required": 0,
  "auto-accept-edits": 1,
  auto: 2,
  "full-access": 3,
};

const isRuntimeMode = Schema.is(RuntimeMode);
const isProviderInteractionMode = Schema.is(ProviderInteractionMode);

export function minRuntimeMode(a: RuntimeMode, b: RuntimeMode): RuntimeMode {
  return RUNTIME_MODE_RANK[a] <= RUNTIME_MODE_RANK[b] ? a : b;
}

export function parseModeLimitHeader(
  raw: string | undefined,
):
  | {
      readonly runtimeMode: RuntimeMode;
      readonly interactionMode: ProviderInteractionMode;
    }
  | null
  | undefined {
  if (raw === undefined) {
    return undefined;
  }
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    return undefined;
  }
  const slashIndex = trimmed.indexOf("/");
  if (slashIndex === -1) {
    return null;
  }
  const runtimeMode = trimmed.slice(0, slashIndex).trim();
  const interactionMode = trimmed.slice(slashIndex + 1).trim();
  if (!isRuntimeMode(runtimeMode) || !isProviderInteractionMode(interactionMode)) {
    return null;
  }
  return { runtimeMode, interactionMode };
}

export type ExecutionAccessDecision =
  | { readonly ok: true; readonly grantedAccess: RuntimeMode }
  | { readonly ok: false; readonly status: 400 | 403; readonly reason: string };

export function resolveEffectiveExecutionAccess(input: {
  readonly linkAccess: AuthMcpClientAccess;
  readonly modeLimitHeader?: string;
  readonly managedCeiling?: RuntimeMode;
  readonly requestedRuntimeMode?: RuntimeMode;
}): ExecutionAccessDecision {
  if (input.linkAccess === "read-only") {
    return {
      ok: false,
      status: 403,
      reason: "Peer link is read-only and cannot open an execution channel.",
    };
  }
  const parsedModeLimit = parseModeLimitHeader(input.modeLimitHeader);
  if (parsedModeLimit === null) {
    return {
      ok: false,
      status: 400,
      reason: "Invalid T3-Mode-Limit header.",
    };
  }
  let ceiling: RuntimeMode = input.linkAccess;
  if (parsedModeLimit !== undefined) {
    ceiling = minRuntimeMode(ceiling, parsedModeLimit.runtimeMode);
  }
  if (input.managedCeiling !== undefined) {
    ceiling = minRuntimeMode(ceiling, input.managedCeiling);
  }
  if (
    input.requestedRuntimeMode !== undefined &&
    RUNTIME_MODE_RANK[input.requestedRuntimeMode] > RUNTIME_MODE_RANK[ceiling]
  ) {
    return {
      ok: false,
      status: 403,
      reason: `Requested runtime mode ${input.requestedRuntimeMode} exceeds allowed execution ceiling ${ceiling}.`,
    };
  }
  const grantedAccess =
    input.requestedRuntimeMode === undefined
      ? ceiling
      : minRuntimeMode(ceiling, input.requestedRuntimeMode);
  return { ok: true, grantedAccess };
}

export function buildRemoteExecWsUrl(
  peerBaseUrl: string,
  wsPath: string,
  expectedEnvironmentId: EnvironmentId,
): string | null {
  const normalizedPath = wsPath.trim();
  if (!normalizedPath.startsWith("/") || normalizedPath.startsWith("//")) {
    return null;
  }
  let parsed: URL;
  try {
    parsed = new URL(peerBaseUrl);
  } catch {
    return null;
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    return null;
  }
  if (parsed.username.length > 0 || parsed.password.length > 0) {
    return null;
  }
  const basePath = parsed.pathname.replace(/\/+$/u, "");
  const combinedPath =
    basePath.length > 0 && !normalizedPath.startsWith(`${basePath}/`) && normalizedPath !== basePath
      ? `${basePath}${normalizedPath}`
      : normalizedPath;
  const wsUrl = new URL(combinedPath, parsed.origin);
  wsUrl.protocol = parsed.protocol === "https:" ? "wss:" : "ws:";
  wsUrl.searchParams.set("environmentId", expectedEnvironmentId);
  return wsUrl.toString();
}

export function scrubCredential(text: string, secret: string | undefined): string {
  if (secret === undefined || secret.length === 0) {
    return text;
  }
  return text.split(secret).join("[REDACTED]");
}