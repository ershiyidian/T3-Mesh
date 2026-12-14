import { ServerSettingsPatch } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { ServerConfig } from "../config.ts";
import { ServerEnvironment } from "../environment/ServerEnvironment.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { ServerSecretStore } from "../auth/ServerSecretStore.ts";
import { CodexInstallation } from "../provider/CodexInstallation.ts";
import { reconcileClusterCodexEnvelopes } from "../provider/MeshCodexApi.ts";
import { readKnownNodeTrustGuard } from "./MeshKnownNodeStore.ts";
import { DEFAULT_CLUSTER_ID } from "./ClusterTrust.ts";
import { makeClusterConfigReconciler } from "./ClusterConfigReconciler.ts";
import { publishConfigToHub, type ClusterFieldSyncState } from "./ClusterConfigSync.ts";
import { onNatsMeshReady, publishClusterConfig, receiveClusterConfig } from "./NatsMeshPlane.ts";

const decodeSettingsPatch = Schema.decodeUnknownEffect(ServerSettingsPatch);

const make = Effect.gen(function* () {
  const config = yield* ServerConfig;
  const settings = yield* ServerSettingsService;
  const environmentId = yield* (yield* ServerEnvironment).getEnvironmentId;
  const clusterId = readKnownNodeTrustGuard(config.stateDir).clusterId ?? DEFAULT_CLUSTER_ID;
  const services = yield* Effect.context<ServerSecretStore | ServerSettingsService>();
  const scope = yield* Effect.scope;
  const reconciler = yield* makeClusterConfigReconciler({
    baseDir: config.baseDir,
    environmentId,
    codexInstallation: yield* CodexInstallation,
    applyCodexEnvelopes: (envelopes) =>
      reconcileClusterCodexEnvelopes(environmentId, envelopes).pipe(
        Effect.provideContext(services),
      ),
    applySettingsFields: (fields) =>
      decodeSettingsPatch({
        ...(fields.globalSystemPrompt && { systemPrompt: fields.globalSystemPrompt.value }),
        ...(fields.providerSystemPrompts && {
          providerSystemPrompts: fields.providerSystemPrompts.value,
        }),
      }).pipe(
        Effect.flatMap((patch) => settings.updateSettings(patch, "cluster")),
        Effect.asVoid,
      ),
  });
  const flush = () =>
    reconciler.flushPendingPublish((state) =>
      Effect.tryPromise({
        try: () => publishClusterConfig(state),
        catch: () => "mesh unavailable",
      }).pipe(
        Effect.catch(() =>
          Effect.tryPromise({
            try: () => publishConfigToHub(state),
            catch: () => "hub unavailable",
          }),
        ),
      ),
    );
  const background = (task: Effect.Effect<unknown>) => {
    Effect.runForkWith(services)(Effect.forkIn(task, scope));
  };
  const initial = yield* reconciler.load();
  const matches = initial.desired == null || initial.desired.clusterId === clusterId;
  if (matches) {
    const offEdit = settings.onLocalPromptEdit?.((patch) =>
      reconciler
        .stageLocalEdit({
          clusterId,
          ...(patch.systemPrompt !== undefined && { globalSystemPrompt: patch.systemPrompt }),
          ...(patch.providerSystemPrompts !== undefined && {
            providerSystemPrompts: patch.providerSystemPrompts,
          }),
        })
        .pipe(
          Effect.tap(() => Effect.forkIn(flush(), scope)),
          Effect.asVoid,
        ),
    );
    const offIncoming = receiveClusterConfig((state) => {
      if (state.clusterId === clusterId) background(reconciler.reconcileIncoming(state));
    });
    const offReady = onNatsMeshReady(() => background(flush()));
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        offIncoming();
        offReady();
        offEdit?.();
      }),
    );
    yield* Effect.forkScoped(
      settings.ready.pipe(
        Effect.flatMap(() => reconciler.reconcilePending()),
        Effect.andThen(flush()),
        Effect.ignore,
      ),
    );
  }
  return {
    clusterId,
    matches,
    snapshot: reconciler.snapshot,
    accept: (state: ClusterFieldSyncState) =>
      reconciler
        .reconcileIncoming(state, true)
        .pipe(Effect.tap(() => Effect.forkIn(flush(), scope))),
  };
});

export class ClusterConfigRuntime extends Context.Service<
  ClusterConfigRuntime,
  Effect.Success<typeof make>
>()("t3/mesh/ClusterConfigRuntime") {}
export const layer = Layer.effect(ClusterConfigRuntime, make);
