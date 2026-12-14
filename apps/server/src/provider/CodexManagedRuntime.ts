import { resolveManagedCodexHomeLayout } from "./CodexManagedHome.ts";
import {
  CodexSettings,
  ProviderSetupError,
  type ProviderInstanceId,
  type ResolvedProviderInstanceEnvironment,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as ServerConfig from "../config.ts";
import * as CodexManagedTokenBroker from "./CodexManagedTokenBroker.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { resolveSelfInvocation, selfInvocationArgs } from "@t3tools/shared/nodeRuntime";
import * as CodexInstallation from "./CodexInstallation.ts";
import { makeCodexChatGptAuth } from "./CodexChatGptAuth.ts";
import { COMMAND_TIMEOUT_MS } from "./CodexManagedTokenProtocol.ts";
import { materializeCodexShadowHome } from "./Drivers/CodexHomeLayout.ts";
import { makeCodexApiEgress } from "./CodexApiEgress.ts";
import * as Scope from "effect/Scope";
import * as MeshCodexApi from "./MeshCodexApi.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";

export interface CodexEffectiveRuntime {
  readonly config: CodexSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly revision: string;
  readonly supportsServiceTier: boolean;
}
const decodeSettings = Schema.decodeSync(CodexSettings);
const API_PROVIDER = "t3_mesh_api";
const API_KEY_ENV = "T3_MESH_CODEX_API_KEY";
const launchArgs = (settings: ReadonlyArray<string>) =>
  settings.map((value) => `-c ${JSON.stringify(value)}`).join(" ");
const managedCodexLaunchArgs = (command: string, args: ReadonlyArray<string>) =>
  launchArgs([
    'model_provider="openai_token_sharing"',
    // Codex persists this provider ID in rollouts and needs it unchanged to resume.
    `model_providers.openai_token_sharing={name="OpenAI Token Sharing",base_url="https://api.openai.com/v1",model_catalog_url="https://api.openai.com/v1/models",wire_api="responses",requires_openai_auth=false,supports_websockets=false,auth={command=${JSON.stringify(command)},args=${JSON.stringify(args)},timeout_ms=${COMMAND_TIMEOUT_MS},refresh_interval_ms=0}}`,
    "features.api_key_model_discovery=true",
    "features.multi_agent=false",
    "features.multi_agent_v2=false",
    'web_search="live"',
    "sandbox_workspace_write.network_access=true",
  ]);

const apiLaunchArgs = (baseUrl: string) =>
  launchArgs([
    `model_provider="${API_PROVIDER}"`,
    `model_providers.${API_PROVIDER}={name="T3 Mesh API",base_url=${JSON.stringify(baseUrl)},model_catalog_url=${JSON.stringify(baseUrl + "/models")},wire_api="responses",env_key="${API_KEY_ENV}",requires_openai_auth=false,supports_websockets=false}`,
    "features.api_key_model_discovery=true",
    "features.multi_agent=false",
    "features.multi_agent_v2=false",
    'web_search="live"',
    "sandbox_workspace_write.network_access=true",
    `shell_environment_policy.exclude=["${API_KEY_ENV}"]`,
  ]);

export const makeCodexManagedRuntime = Effect.fn("makeCodexManagedRuntime")(function* (options: {
  readonly instanceId: ProviderInstanceId;
  readonly enabled: boolean;
  readonly environment: NodeJS.ProcessEnv;
  readonly instanceEnvironment: ResolvedProviderInstanceEnvironment;
  readonly config: CodexSettings;
}) {
  const installation = yield* CodexInstallation.CodexInstallation;
  const config = yield* ServerConfig.ServerConfig;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const broker = yield* CodexManagedTokenBroker.CodexManagedTokenBroker;
  const environmentIdentity = yield* ServerEnvironment.ServerEnvironmentIdentity;
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const environmentId = yield* environmentIdentity.getEnvironmentId;
  const invocation = yield* resolveSelfInvocation();
  const auth = yield* makeCodexChatGptAuth({
    instanceId: options.instanceId,
    defaultReturnUrl: new URL(
      "/welcome",
      config.devUrl ?? `http://localhost:${config.port}`,
    ).toString(),
  });
  const homeLayout = yield* resolveManagedCodexHomeLayout(
    config.stateDir,
    options.instanceId,
    options.config,
  );
  const homePath = homeLayout.effectiveHomePath ?? homeLayout.sharedHomePath;
  const configuredVariable = (name: string) =>
    options.instanceEnvironment
      .findLast((entry) => entry.name.toUpperCase() === name)
      ?.value.trim();
  const apiKey = configuredVariable("OPENAI_API_KEY");
  const apiBaseUrl = configuredVariable("OPENAI_BASE_URL");
  const proxyVariable = "T3_MESH_CODEX_PROXIES";
  const proxies =
    configuredVariable(proxyVariable)
      ?.split(",")
      .map((value) => value.trim())
      .filter(Boolean) ?? [];
  const scope = yield* Effect.scope;
  const egress = yield* Effect.cached(
    makeCodexApiEgress({
      targetBaseUrl: apiBaseUrl ?? "",
      routes: proxies.length
        ? proxies.map((proxyUrl, index) => ({
            id: String(index),
            kind: "proxy" as const,
            proxyUrl,
          }))
        : [{ id: "direct", kind: "direct" }],
    }).pipe(
      Effect.provideService(Scope.Scope, scope),
      Effect.mapError(
        (cause) =>
          new ProviderSetupError({
            instanceId: options.instanceId,
            operation: "runtime",
            detail: cause.message,
          }),
      ),
    ),
  );
  const resolve = Effect.gen(function* () {
    const executable = yield* installation.acquire().pipe(
      Effect.mapError(
        () =>
          new ProviderSetupError({
            instanceId: options.instanceId,
            operation: "install",
            detail: "Set up managed Codex before starting a session.",
          }),
      ),
    );
    yield* materializeCodexShadowHome(homeLayout).pipe(
      Effect.provideService(FileSystem.FileSystem, fs),
      Effect.provideService(Path.Path, path),
      Effect.mapError(
        (cause) =>
          new ProviderSetupError({
            instanceId: options.instanceId,
            operation: "runtime",
            detail: cause.message,
          }),
      ),
    );
    yield* fs.makeDirectory(homePath, { recursive: true }).pipe(
      Effect.mapError(
        () =>
          new ProviderSetupError({
            instanceId: options.instanceId,
            operation: "runtime",
            detail: "Could not prepare the managed Codex runtime.",
          }),
      ),
    );
    // Ambient CLI overrides cannot redirect a T3-owned token to a different provider.
    const environment: NodeJS.ProcessEnv = {
      ...options.environment,
      CODEX_HOME: homePath,
    };
    delete environment.ACCESS_TOKEN;
    delete environment.T3CODE_CODEX_LAUNCH_ARGS;
    delete environment.OPENAI_API_KEY;
    delete environment.OPENAI_BASE_URL;
    delete environment[API_KEY_ENV];
    for (const key of Object.keys(environment)) {
      if (key.toUpperCase() === proxyVariable) delete environment[key];
    }

    let revision: string;
    let argumentsForProvider: string;
    if (apiKey) {
      const baseUrl = MeshCodexApi.normalizeCodexApiBaseUrl(apiBaseUrl);
      if (!baseUrl)
        return yield* new ProviderSetupError({
          instanceId: options.instanceId,
          operation: "runtime",
          detail: "Set OPENAI_BASE_URL to the API base address, without credentials or a query.",
        });
      environment[API_KEY_ENV] = yield* MeshCodexApi.resolveApiKey(environmentId, apiKey).pipe(
        Effect.provideService(ServerSecretStore.ServerSecretStore, secrets),
      );
      revision = `${API_PROVIDER}:${baseUrl}`;
      argumentsForProvider = apiLaunchArgs((yield* egress).baseUrl);
    } else {
      // Establish renewal availability before auth.access can consume a refresh token.
      const endpoint = yield* broker.endpoint.pipe(
        Effect.mapError(
          (cause) =>
            new ProviderSetupError({
              instanceId: options.instanceId,
              operation: "runtime",
              detail: "Could not prepare the private managed Codex token listener.",
              cause,
            }),
        ),
      );
      const credentials = yield* auth.access;
      revision = yield* auth.profileKey(credentials);
      argumentsForProvider = managedCodexLaunchArgs(
        invocation.command,
        selfInvocationArgs(invocation, [
          "__managed-chatgpt-token",
          endpoint,
          options.instanceId,
          environmentId,
          revision,
        ]),
      );
    }
    return {
      config: decodeSettings({
        enabled: options.enabled,
        setupMode: "managed",
        binaryPath: executable.executablePath,
        homePath,
        launchArgs: argumentsForProvider,
        customModels: options.config.customModels,
      }),
      environment,
      revision,
      supportsServiceTier: Boolean(apiKey),
    } satisfies CodexEffectiveRuntime;
  });
  return { auth, resolve, installation, homePath, homeLayout, usesApiKey: Boolean(apiKey) };
});
