import { ProviderDriverKind } from "@t3tools/contracts";

import type * as CodexClient from "effect-codex-app-server/client";
import type * as CodexSchema from "effect-codex-app-server/schema";
import * as Effect from "effect/Effect";
import * as Semaphore from "effect/Semaphore";

import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

const CODEX_PROVIDER = ProviderDriverKind.make("codex");

export interface CodexMeshEnvironmentTarget {
  readonly environmentId: string;
  readonly cwd: string;
  readonly execServerUrl?: string;
  readonly authBearerToken?: string;
}

export interface CodexMeshEnvironmentsCarrier {
  readonly meshEnvironments?: ReadonlyArray<CodexMeshEnvironmentTarget>;
}

export interface CodexCompiledTurnEnvironment {
  readonly environmentId: string;
  readonly cwd: string;
  readonly runtimeWorkspaceRoots?: ReadonlyArray<string>;
}

export interface CodexMeshEnvironmentRegistration {
  readonly environmentId: string;
  readonly execServerUrl: string;
  readonly authBearerToken?: string;
}

export interface CompiledCodexMeshEnvironments {
  readonly turnEnvironments: ReadonlyArray<CodexCompiledTurnEnvironment>;
  readonly registrations: ReadonlyArray<CodexMeshEnvironmentRegistration>;
  readonly localEnvironmentIds: ReadonlySet<string>;
  readonly remoteEnvironmentIds: ReadonlySet<string>;
  readonly environmentIds: ReadonlySet<string>;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function nonEmptyString(value: unknown): string | undefined {
  if (typeof value !== "string") {
    return undefined;
  }
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

export function readMeshEnvironments(
  input: unknown,
): ReadonlyArray<CodexMeshEnvironmentTarget> | undefined {
  if (!isRecord(input) || !("meshEnvironments" in input)) {
    return undefined;
  }
  const raw = input.meshEnvironments;
  if (raw === undefined) {
    return undefined;
  }
  if (!Array.isArray(raw)) {
    return undefined;
  }
  const targets: Array<CodexMeshEnvironmentTarget> = [];
  for (const entry of raw) {
    if (!isRecord(entry) || typeof entry.environmentId !== "string" || typeof entry.cwd !== "string") {
      continue;
    }
    targets.push({
      environmentId: entry.environmentId,
      cwd: entry.cwd,
      ...(typeof entry.execServerUrl === "string" ? { execServerUrl: entry.execServerUrl } : {}),
      ...(typeof entry.authBearerToken === "string"
        ? { authBearerToken: entry.authBearerToken }
        : {}),
    });
  }
  return targets;
}

export function sanitizeExecServerUrl(rawUrl: string): string {
  try {
    const parsed = new URL(rawUrl);
    return `${parsed.protocol}//${parsed.host}${parsed.pathname}`;
  } catch {
    return "<redacted-url>";
  }
}

export function scrubBearerToken(text: string, token: string | undefined): string {
  if (token === undefined || token.length === 0) {
    return text;
  }
  return text.split(token).join("[REDACTED]");
}

const registrationFingerprint = (
  execServerUrl: string,
  authBearerToken: string | undefined,
): Effect.Effect<string> =>
  Effect.promise(async () => {
    const encoded = new TextEncoder().encode(`${execServerUrl}\0${authBearerToken ?? ""}`);
    const digest = await globalThis.crypto.subtle.digest("SHA-256", encoded);
    return Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join("");
  });

export const compileCodexMeshEnvironments = Effect.fn(
  "CodexAdapterV2.compileCodexMeshEnvironments",
)(function* (
  targets: ReadonlyArray<CodexMeshEnvironmentTarget> | undefined,
): Effect.fn.Return<
  CompiledCodexMeshEnvironments | undefined,
  ProviderAdapter.ProviderAdapterProtocolError
> {
  if (targets === undefined || targets.length === 0) {
    return undefined;
  }

  const grouped = new Map<
    string,
    {
      readonly environmentId: string;
      readonly cwd: string;
      readonly roots: Array<string>;
      readonly execServerUrl?: string;
      readonly authBearerToken?: string;
    }
  >();

  for (const target of targets) {
    const environmentId = nonEmptyString(target.environmentId);
    if (environmentId === undefined) {
      return yield* new ProviderAdapter.ProviderAdapterProtocolError({
        driver: CODEX_PROVIDER,
        detail: "Codex mesh environment target is missing environmentId.",
      });
    }
    const cwd = nonEmptyString(target.cwd);
    if (cwd === undefined) {
      return yield* new ProviderAdapter.ProviderAdapterProtocolError({
        driver: CODEX_PROVIDER,
        detail: `Codex mesh environment ${environmentId} is missing cwd.`,
      });
    }
    const execServerUrl =
      target.execServerUrl === undefined ? undefined : nonEmptyString(target.execServerUrl);
    if (target.execServerUrl !== undefined && execServerUrl === undefined) {
      return yield* new ProviderAdapter.ProviderAdapterProtocolError({
        driver: CODEX_PROVIDER,
        detail: `Codex mesh environment ${environmentId} has an empty execServerUrl.`,
      });
    }
    const authBearerToken =
      target.authBearerToken === undefined ? undefined : nonEmptyString(target.authBearerToken);

    const existing = grouped.get(environmentId);
    if (existing === undefined) {
      grouped.set(environmentId, {
        environmentId,
        cwd,
        roots: [cwd],
        ...(execServerUrl === undefined ? {} : { execServerUrl }),
        ...(authBearerToken === undefined ? {} : { authBearerToken }),
      });
      continue;
    }

    if (existing.execServerUrl !== execServerUrl) {
      return yield* new ProviderAdapter.ProviderAdapterProtocolError({
        driver: CODEX_PROVIDER,
        detail: `Codex mesh environment ${environmentId} has conflicting execServerUrl bindings.`,
      });
    }
    if (existing.authBearerToken !== authBearerToken) {
      return yield* new ProviderAdapter.ProviderAdapterProtocolError({
        driver: CODEX_PROVIDER,
        detail: `Codex mesh environment ${environmentId} has conflicting authentication bindings.`,
      });
    }
    if (!existing.roots.includes(cwd)) {
      existing.roots.push(cwd);
    }
  }

  const turnEnvironments: Array<CodexCompiledTurnEnvironment> = [];
  const registrations: Array<CodexMeshEnvironmentRegistration> = [];
  const localEnvironmentIds = new Set<string>();
  const remoteEnvironmentIds = new Set<string>();
  const environmentIds = new Set<string>();

  for (const entry of grouped.values()) {
    environmentIds.add(entry.environmentId);
    turnEnvironments.push({
      environmentId: entry.environmentId,
      cwd: entry.cwd,
      ...(entry.roots.length > 1 ? { runtimeWorkspaceRoots: entry.roots } : {}),
    });
    if (entry.execServerUrl === undefined) {
      localEnvironmentIds.add(entry.environmentId);
    } else {
      remoteEnvironmentIds.add(entry.environmentId);
      registrations.push({
        environmentId: entry.environmentId,
        execServerUrl: entry.execServerUrl,
        ...(entry.authBearerToken === undefined ? {} : { authBearerToken: entry.authBearerToken }),
      });
    }
  }

  return {
    turnEnvironments,
    registrations,
    localEnvironmentIds,
    remoteEnvironmentIds,
    environmentIds,
  };
});

export const makeCodexMeshEnvironmentRegistry = Effect.fn(
  "CodexAdapterV2.makeCodexMeshEnvironmentRegistry",
)(function* (client: CodexClient.CodexAppServerClient["Service"]) {
  const permit = yield* Semaphore.make(1);
  const registeredFingerprints = new Map<string, string>();

  const ensureRegistered = Effect.fn("CodexAdapterV2.ensureMeshEnvironmentsRegistered")(function* (
    compiled: CompiledCodexMeshEnvironments,
  ): Effect.fn.Return<void, ProviderAdapter.ProviderAdapterProtocolError> {
    if (compiled.registrations.length === 0) {
      return;
    }
    yield* permit.withPermit(
      Effect.forEach(
        compiled.registrations,
        (registration) =>
          Effect.gen(function* () {
            const fingerprint = yield* registrationFingerprint(
              registration.execServerUrl,
              registration.authBearerToken,
            );
            if (registeredFingerprints.get(registration.environmentId) === fingerprint) {
              return;
            }
            yield* client
              .request("environment/add", {
                environmentId: registration.environmentId,
                execServerUrl: registration.execServerUrl,
                ...(registration.authBearerToken === undefined
                  ? {}
                  : { authBearerToken: registration.authBearerToken }),
              })
              .pipe(
                Effect.mapError((cause) => {
                  const safeUrl = sanitizeExecServerUrl(registration.execServerUrl);
                  const rawDetail = cause instanceof Error ? cause.message : String(cause);
                  const safeDetail = scrubBearerToken(
                    rawDetail.split(registration.execServerUrl).join(safeUrl),
                    registration.authBearerToken,
                  );
                  return new ProviderAdapter.ProviderAdapterProtocolError({
                    driver: CODEX_PROVIDER,
                    detail: `Failed to register Codex environment ${registration.environmentId} (${safeUrl}): ${safeDetail}`,
                  });
                }),
              );
            registeredFingerprints.set(registration.environmentId, fingerprint);
          }),
        { discard: true },
      ),
    );
  });

  const invalidate = (environmentId: string) =>
    permit.withPermit(
      Effect.sync(() => {
        registeredFingerprints.delete(environmentId);
      }),
    );

  return { ensureRegistered, invalidate } as const;
});

function parseEnvironmentIdFromJsonText(text: string): string | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return undefined;
  }
  if (!isRecord(parsed)) {
    return undefined;
  }
  return nonEmptyString(parsed.environment_id) ?? nonEmptyString(parsed.environmentId);
}

export function extractRawToolEnvironmentAttribution(
  item: CodexSchema.V2RawResponseItemCompletedNotification__ResponseItem,
): { readonly callId: string; readonly environmentId: string } | undefined {
  if (item.type === "function_call") {
    const callId = nonEmptyString(item.call_id);
    const environmentId = parseEnvironmentIdFromJsonText(item.arguments);
    if (callId === undefined || environmentId === undefined) {
      return undefined;
    }
    return { callId, environmentId };
  }
  if (item.type === "custom_tool_call") {
    const callId = nonEmptyString(item.call_id);
    const environmentId = parseEnvironmentIdFromJsonText(item.input);
    if (callId === undefined || environmentId === undefined) {
      return undefined;
    }
    return { callId, environmentId };
  }
  return undefined;
}

export interface CodexToolEnvironmentAttributionTracker {
  readonly recordFromRawResponseItem: (
    payload: CodexSchema.V2RawResponseItemCompletedNotification,
  ) => void;
  readonly recordExplicit: (
    turnId: string,
    itemId: string,
    environmentId: string | null | undefined,
  ) => void;
  readonly resolve: (
    turnId: string,
    itemId: string,
    allowedEnvironmentIds?: ReadonlySet<string>,
  ) => string | undefined;
  readonly clearTurn: (turnId: string) => void;
}

export function makeCodexToolEnvironmentAttributionTracker(): CodexToolEnvironmentAttributionTracker {
  const byTurnId = new Map<string, Map<string, string>>();

  const record = (turnId: string, itemId: string, environmentId: string) => {
    let byItem = byTurnId.get(turnId);
    if (byItem === undefined) {
      byItem = new Map<string, string>();
      byTurnId.set(turnId, byItem);
    }
    byItem.set(itemId, environmentId);
  };

  return {
    recordFromRawResponseItem: (payload) => {
      const extracted = extractRawToolEnvironmentAttribution(payload.item);
      if (extracted === undefined) {
        return;
      }
      record(payload.turnId, extracted.callId, extracted.environmentId);
    },
    recordExplicit: (turnId, itemId, environmentId) => {
      const normalizedItemId = nonEmptyString(itemId);
      const normalizedEnvironmentId = nonEmptyString(environmentId);
      if (normalizedItemId === undefined || normalizedEnvironmentId === undefined) {
        return;
      }
      record(turnId, normalizedItemId, normalizedEnvironmentId);
    },
    resolve: (turnId, itemId, allowedEnvironmentIds) => {
      const attributed = byTurnId.get(turnId)?.get(itemId);
      if (attributed === undefined) {
        return undefined;
      }
      if (allowedEnvironmentIds !== undefined && !allowedEnvironmentIds.has(attributed)) {
        return undefined;
      }
      return attributed;
    },
    clearTurn: (turnId) => {
      byTurnId.delete(turnId);
    },
  };
}