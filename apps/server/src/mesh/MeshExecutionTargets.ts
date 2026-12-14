import type {
  EnvironmentId,
  OrchestrationV2AppThread,
  RuntimeMode,
  ScopedProjectRef,
} from "@t3tools/contracts";
import type { ProviderExecutionEnvironment } from "@t3tools/provider-core/server/ProviderAdapter";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { LINK_EXPIRES_AT_HEADER, MODE_LIMIT_HEADER } from "../mcp/McpInvocationContext.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  MESH_EXECUTION_DEFAULT_RESOLVE_TIMEOUT_MS,
  MESH_EXECUTION_RESOLVE_PATH,
  MeshExecutionResolveResponse,
  RUNTIME_MODE_RANK,
  buildRemoteExecWsUrl,
  resolveEffectiveExecutionAccess,
  scrubCredential,
} from "./MeshExecutionProtocol.ts";

export class WorkspaceUnavailable extends Schema.TaggedError<WorkspaceUnavailable>()(
  "WorkspaceUnavailable",
  { message: Schema.String },
) {}

export interface MeshExecutionResolveOptions {
  readonly requestedRuntimeMode?: RuntimeMode;
}

export interface MeshExecutionTargetsOptions {
  readonly resolveTimeout?: Duration.Input;
}

export class MeshExecutionTargets extends Context.Service<
  MeshExecutionTargets,
  {
    readonly resolve: (
      ref: ScopedProjectRef,
      options?: MeshExecutionResolveOptions,
    ) => Effect.Effect<ProviderExecutionEnvironment, WorkspaceUnavailable>;
    readonly owner: EnvironmentId;
  }
>()("t3/mesh/MeshExecutionTargets") {}

const decodeResolveResponse = Schema.decodeUnknownEffect(MeshExecutionResolveResponse);
const decodeErrorBody = Schema.decodeUnknownOption(Schema.Struct({ error: Schema.String }));

export const makeMeshExecutionTargets = Effect.fn("MeshExecutionTargets.make")(function* (
  options: MeshExecutionTargetsOptions = {},
) {
  const serverEnvironment = yield* ServerEnvironment.ServerEnvironment;
  const projects = yield* ProjectService.ProjectService;
  const peerLinks = yield* PeerLinks.PeerLinks;
  const httpClient = yield* HttpClient.HttpClient;
  const serverSettingsOpt = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const owner = yield* serverEnvironment.getEnvironmentId;

  const resolveTimeout = Duration.fromInputUnsafe(
    options.resolveTimeout ?? MESH_EXECUTION_DEFAULT_RESOLVE_TIMEOUT_MS,
  );
  const managedCeiling = Option.isSome(serverSettingsOpt)
    ? serverSettingsOpt.value.managedPolicy?.limits?.maxRuntimeMode
    : undefined;
  const peerHttpClient = HttpClient.transform(httpClient, (response) =>
    Effect.provideService(response, FetchHttpClient.RequestInit, { redirect: "manual" }),
  );

  const lockMapGate = yield* Semaphore.make(1);
  const envLocksRef = yield* Ref.make(new Map<EnvironmentId, Semaphore.Semaphore>());

  const withEnvironmentLock = <A, E>(
    environmentId: EnvironmentId,
    effect: Effect.Effect<A, E>,
  ): Effect.Effect<A, E> =>
    Effect.gen(function* () {
      const lock = yield* lockMapGate.withPermits(1)(
        Effect.gen(function* () {
          const current = yield* Ref.get(envLocksRef);
          const existing = current.get(environmentId);
          if (existing !== undefined) {
            return existing;
          }
          const created = yield* Semaphore.make(1);
          const next = new Map(current);
          next.set(environmentId, created);
          yield* Ref.set(envLocksRef, next);
          return created;
        }),
      );
      return yield* lock.withPermits(1)(effect);
    });

  const resolveLocal = Effect.fn("MeshExecutionTargets.resolveLocal")(function* (
    ref: ScopedProjectRef,
  ) {
    const project = yield* projects.getById(ref.projectId).pipe(
      Effect.mapError(
        (cause) =>
          new WorkspaceUnavailable({
            message: `Could not query local project ${ref.projectId}: ${cause.message}`,
          }),
      ),
    );
    if (Option.isNone(project) || project.value.workspaceRoot.trim().length === 0) {
      return yield* new WorkspaceUnavailable({
        message: `Local project ${ref.projectId} is unavailable.`,
      });
    }
    return {
      environmentId: owner,
      cwd: project.value.workspaceRoot,
    } satisfies ProviderExecutionEnvironment;
  });

  const resolveRemote = Effect.fn("MeshExecutionTargets.resolveRemote")(function* (
    ref: ScopedProjectRef,
    resolveOptions?: MeshExecutionResolveOptions,
  ) {
    if (!(yield* peerLinks.enabled)) {
      return yield* new WorkspaceUnavailable({
        message: "Linked environments is disabled on this node.",
      });
    }

    const resolvedPeer = yield* peerLinks.resolve(ref.environmentId).pipe(
      Effect.mapError(
        (cause) =>
          new WorkspaceUnavailable({
            message: cause.message,
          }),
      ),
    );

    const accessDecision = resolveEffectiveExecutionAccess({
      linkAccess: resolvedPeer.link.access,
      ...(managedCeiling === undefined ? {} : { managedCeiling }),
      ...(resolveOptions?.requestedRuntimeMode === undefined
        ? {}
        : { requestedRuntimeMode: resolveOptions.requestedRuntimeMode }),
    });
    if (!accessDecision.ok) {
      return yield* new WorkspaceUnavailable({
        message: accessDecision.reason,
      });
    }

    const baseUrl = resolvedPeer.url.replace(/\/+$/u, "");
    const requestUrl = `${baseUrl}${MESH_EXECUTION_RESOLVE_PATH}`;
    const request = HttpClientRequest.post(requestUrl).pipe(
      HttpClientRequest.setHeader("authorization", `Bearer ${resolvedPeer.token}`),
      HttpClientRequest.setHeader(MODE_LIMIT_HEADER, `${accessDecision.grantedAccess}/default`),
      HttpClientRequest.bodyJsonUnsafe({
        expectedEnvironmentId: ref.environmentId,
        projectId: ref.projectId,
        requestedRuntimeMode: accessDecision.grantedAccess,
      }),
    );

    const response = yield* peerHttpClient.execute(request).pipe(
      Effect.timeout(resolveTimeout),
      Effect.catch((cause) =>
        Effect.gen(function* () {
          const safeMessage = scrubCredential(
            cause instanceof Error ? cause.message : String(cause),
            resolvedPeer.token,
          );
          yield* peerLinks.recordOutcome(ref.environmentId, { error: safeMessage });
          return yield* new WorkspaceUnavailable({
            message: `Failed to reach execution target on ${resolvedPeer.link.label}: ${safeMessage}`,
          });
        }),
      ),
    );

    const linkExpiresHeader = response.headers[LINK_EXPIRES_AT_HEADER];
    if (typeof linkExpiresHeader === "string" && linkExpiresHeader.trim().length > 0) {
      const parsedExpiry = DateTime.make(linkExpiresHeader);
      if (Option.isSome(parsedExpiry)) {
        yield* peerLinks.recordExpiry(ref.environmentId, parsedExpiry.value);
      }
    }

    if (response.status < 200 || response.status >= 300) {
      const rawErrorBody = yield* response.json.pipe(Effect.option);
      const parsedError = Option.flatMap(rawErrorBody, decodeErrorBody);
      const detail = Option.isSome(parsedError)
        ? scrubCredential(parsedError.value.error, resolvedPeer.token)
        : `HTTP ${response.status}`;
      if (response.status >= 500) {
        yield* peerLinks.recordOutcome(ref.environmentId, { error: detail });
      }
      return yield* new WorkspaceUnavailable({
        message: `Execution target ${resolvedPeer.link.label} rejected resolution: ${detail}`,
      });
    }

    const rawBody = yield* response.json.pipe(
      Effect.mapError(
        () =>
          new WorkspaceUnavailable({
            message: `Execution target ${resolvedPeer.link.label} returned unreadable JSON.`,
          }),
      ),
    );
    const decoded = yield* decodeResolveResponse(rawBody).pipe(
      Effect.mapError(
        () =>
          new WorkspaceUnavailable({
            message: `Execution target ${resolvedPeer.link.label} returned an invalid execution descriptor.`,
          }),
      ),
    );

    if (decoded.environmentId !== ref.environmentId) {
      return yield* new WorkspaceUnavailable({
        message: `Execution target identity mismatch: expected ${ref.environmentId}, got ${decoded.environmentId}.`,
      });
    }
    if (decoded.projectId !== ref.projectId) {
      return yield* new WorkspaceUnavailable({
        message: `Execution target project mismatch: expected ${ref.projectId}, got ${decoded.projectId}.`,
      });
    }
    if (decoded.cwd.trim().length === 0) {
      return yield* new WorkspaceUnavailable({
        message: `Execution target ${resolvedPeer.link.label} returned an empty workspace path.`,
      });
    }
    if (decoded.ticket.trim().length === 0 || decoded.ticket === resolvedPeer.token) {
      return yield* new WorkspaceUnavailable({
        message: `Execution target ${resolvedPeer.link.label} returned an invalid execution ticket.`,
      });
    }
    if (RUNTIME_MODE_RANK[decoded.grantedAccess] > RUNTIME_MODE_RANK[accessDecision.grantedAccess]) {
      return yield* new WorkspaceUnavailable({
        message: `Execution target ${resolvedPeer.link.label} exceeded permitted runtime mode.`,
      });
    }
    if (
      resolveOptions?.requestedRuntimeMode !== undefined &&
      RUNTIME_MODE_RANK[decoded.grantedAccess] <
        RUNTIME_MODE_RANK[resolveOptions.requestedRuntimeMode]
    ) {
      return yield* new WorkspaceUnavailable({
        message: `Execution target ${resolvedPeer.link.label} granted ${decoded.grantedAccess}, below requested ${resolveOptions.requestedRuntimeMode}.`,
      });
    }

    const execServerUrl = buildRemoteExecWsUrl(
      resolvedPeer.url,
      decoded.wsPath,
      ref.environmentId,
    );
    if (execServerUrl === null) {
      return yield* new WorkspaceUnavailable({
        message: `Execution target ${resolvedPeer.link.label} returned an invalid WebSocket path.`,
      });
    }

    yield* peerLinks.recordOutcome(ref.environmentId, { error: null });

    return {
      environmentId: ref.environmentId,
      cwd: decoded.cwd,
      execServerUrl,
      authBearerToken: decoded.ticket,
    } satisfies ProviderExecutionEnvironment;
  });

  return MeshExecutionTargets.of({
    owner,
    resolve: Effect.fn("MeshExecutionTargets.resolve")(function* (ref, resolveOptions) {
      return yield* ref.environmentId === owner
        ? resolveLocal(ref)
        : withEnvironmentLock(ref.environmentId, resolveRemote(ref, resolveOptions));
    }),
  });
});

export const layerWithOptions = (options: MeshExecutionTargetsOptions = {}) =>
  Layer.effect(MeshExecutionTargets, makeMeshExecutionTargets(options));

export const layer = layerWithOptions();

export const resolveExecutionTargets = Effect.fn("MeshExecutionTargets.resolveSelection")(
  function* (
    directory: MeshExecutionTargets["Service"],
    thread: Pick<
      OrchestrationV2AppThread,
      "projectId" | "primaryWorkspace" | "additionalWorkspaces"
    >,
    cwd: string,
    options?: MeshExecutionResolveOptions,
  ) {
    const home = { environmentId: directory.owner, projectId: thread.projectId };
    const primary = thread.primaryWorkspace ?? home;
    const selected = thread.additionalWorkspaces ?? [];
    const matches = (a: ScopedProjectRef, b: ScopedProjectRef) =>
      a.environmentId === b.environmentId && a.projectId === b.projectId;
    if (thread.primaryWorkspace && !selected.some((ref) => matches(ref, primary))) {
      return yield* new WorkspaceUnavailable({
        message: "The primary workspace is no longer selected.",
      });
    }
    const ordered = [primary, home, ...selected].filter(
      (ref, index, refs) => refs.findIndex((other) => matches(other, ref)) === index,
    );
    const resolved = yield* Effect.forEach(
      ordered,
      (ref, index) => {
        if (matches(ref, home))
          return Effect.succeed<ProviderExecutionEnvironment>({
            environmentId: directory.owner,
            cwd,
          });
        const target = directory.resolve(ref, options);
        return index === 0
          ? target
          : target.pipe(
              Effect.catch(() =>
                Effect.logWarning("Additional workspace unavailable", ref).pipe(
                  Effect.as(undefined),
                ),
              ),
            );
      },
      { concurrency: 4 },
    );
    return resolved.filter((target) => target !== undefined);
  },
);