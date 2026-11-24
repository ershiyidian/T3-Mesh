import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Duration from "effect/Duration";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as RcRef from "effect/RcRef";
import * as Semaphore from "effect/Semaphore";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { MESH_CODEX, type ProviderInstanceId, type WorkspaceSandbox } from "@t3tools/contracts";
import type { CodexInstallation } from "./CodexInstallation.ts";
import { withCodexAppServerClient } from "./CodexProvider.ts";
import {
  makeCodexResponsesRelay,
  type CodexResponsesInvocation,
  type CodexResponsesTurn,
} from "./CodexResponsesRelay.ts";
import { ProviderDriverError } from "./Errors.ts";

const relayProvider = "t3_native_tools";
const encodeSessionKey = Schema.encodeSync(Schema.fromJsonString(Schema.Array(Schema.String)));
const isProviderDriverError = Schema.is(ProviderDriverError);

function nativeToolConfig(url: string, token: string, windows: boolean) {
  return [
    'model = "gpt-5.5"',
    "model_provider = " + JSON.stringify(relayProvider),
    'approval_policy = "never"',
    'web_search = "disabled"',
    "[features]",
    "concurrent_reasoning_summaries = true",
    "code_mode = false",
    "code_mode_only = false",
    "unified_exec = true",
    "apply_patch_freeform = true",
    "[tools.update_plan]",
    "enabled = true",
    ...(windows ? ["[windows]", 'sandbox = "unelevated"'] : []),
    "[model_providers." + relayProvider + "]",
    'name = "T3 Native Codex Tools"',
    "base_url = " + JSON.stringify(url),
    'wire_api = "responses"',
    "requires_openai_auth = false",
    "request_max_retries = 0",
    "stream_max_retries = 0",
    "supports_websockets = false",
    "http_headers = { Authorization = " + JSON.stringify("Bearer " + token) + " }",
    "",
  ].join("\n");
}

export const makeCodexNativeTools = Effect.fn("makeCodexNativeTools")(function* (options: {
  readonly instanceId: ProviderInstanceId;
  readonly installation: CodexInstallation["Service"];
  readonly homePath: string;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const environment = yield* HostProcess.Environment;
  const random = yield* SecureRandom.SecureRandom;
  const windows = (yield* HostProcess.Platform) === "win32";
  const workingDirectory = yield* HostProcess.WorkingDirectory;
  const directory = path.join(path.dirname(options.homePath), "native-tools");
  const failure = (message: string, cause?: unknown) =>
    new ProviderDriverError({
      driver: MESH_CODEX.driver,
      instanceId: options.instanceId,
      detail: message,
      cause,
    });
  const connection = yield* RcRef.make({
    acquire: Effect.gen(function* () {
      const runtime = yield* options.installation.acquire();
      const relay = yield* makeCodexResponsesRelay();
      yield* fs.makeDirectory(directory, { recursive: true });
      const codexHome = yield* fs.makeTempDirectoryScoped({ directory, prefix: "session-" });
      yield* fs.writeFileString(
        path.join(codexHome, "config.toml"),
        nativeToolConfig(relay.url, relay.token, windows),
      );
      const noProxy = environment.NO_PROXY ?? environment.no_proxy;
      const hostPath = environment.PATH ?? environment.Path;
      const nativePath =
        windows && hostPath !== undefined
          ? hostPath
              .split(";")
              .filter((entry) => !/Microsoft[\\/]WindowsApps/i.test(entry))
              .join(";")
          : hostPath;
      const { client } = yield* withCodexAppServerClient({
        binaryPath: runtime.executablePath,
        homePath: codexHome,
        cwd: workingDirectory,
        environment: {
          ...environment,
          ...(nativePath === undefined ? {} : { PATH: nativePath }),
          NO_PROXY: [noProxy, "127.0.0.1"].filter(Boolean).join(","),
          OPENAI_API_KEY: undefined,
          CODEX_API_KEY: undefined,
        },
      });
      yield* client.handleServerNotification("turn/completed", (notification) =>
        Effect.sync(() => {
          const active = relay.active.get(notification.threadId);
          if (active === undefined) return;
          const { turn } = notification;
          if (turn.status !== "completed") {
            active.error ??= turn.error?.message ?? "Codex did not complete the tool call.";
          }
          Deferred.doneUnsafe(active.completion, Effect.void);
        }),
      );
      return {
        client,
        active: relay.active,
        sessions: new Map<string, { readonly lock: Semaphore.Semaphore; threadId?: string }>(),
      };
    }).pipe(Effect.timeout("20 seconds")),
    idleTimeToLive: Duration.infinity,
  });

  const run = Effect.fn("CodexNativeTools.run")(
    function* (
      owner: string,
      cwd: string,
      sandbox: typeof WorkspaceSandbox.Type,
      invocation?: Omit<CodexResponsesInvocation, "callId">,
    ) {
      const runtime = yield* RcRef.get(connection);
      const sessionKey = encodeSessionKey([owner, cwd, sandbox]);
      const session = runtime.sessions.get(sessionKey) ?? { lock: Semaphore.makeUnsafe(1) };
      runtime.sessions.set(sessionKey, session);
      return yield* session.lock.withPermits(1)(
        Effect.gen(function* () {
          if (session.threadId === undefined) {
            const started = yield* runtime.client.request("thread/start", {
              cwd,
              approvalPolicy: "never",
              sandbox: sandbox === "workspace-write" ? "workspace-write" : "danger-full-access",
              ephemeral: true,
            });
            session.threadId = started.thread.id;
          }
          const threadId = session.threadId;
          const callId = "call_" + (yield* random.uuidV4()).replaceAll("-", "");
          const turn: CodexResponsesTurn = {
            completion: yield* Deferred.make<void>(),
            ...(invocation === undefined ? {} : { invocation: { ...invocation, callId } }),
          };
          runtime.active.set(threadId, turn);
          return yield* Effect.gen(function* () {
            const { turn: started } = yield* runtime.client.request("turn/start", {
              threadId,
              input: [
                {
                  type: "text",
                  text: "Run the tool supplied by the local tools provider.",
                  text_elements: [],
                },
              ],
            });
            yield* Deferred.await(turn.completion).pipe(
              Effect.timeout("45 seconds"),
              Effect.onInterrupt(() =>
                runtime.client
                  .request("turn/interrupt", { threadId, turnId: started.id })
                  .pipe(Effect.timeout("3 seconds"), Effect.ignore),
              ),
            );
            if (turn.error !== undefined) return yield* failure(turn.error);
            if (turn.tools === undefined || (invocation !== undefined && turn.output === undefined))
              return yield* failure("Codex did not return the requested native tool data.");
            return turn;
          }).pipe(
            Effect.ensuring(
              Effect.sync(() => {
                runtime.active.delete(threadId);
              }),
            ),
          );
        }),
      );
    },
    (effect) =>
      effect.pipe(
        Effect.tapError((error) =>
          error._tag === "CodexAppServerProcessExitedError"
            ? RcRef.invalidate(connection)
            : Effect.void,
        ),
        Effect.mapError((error) =>
          isProviderDriverError(error) ? error : failure(error.message, error),
        ),
        Effect.scoped,
      ),
  );

  return {
    tools: (cwd = workingDirectory) =>
      run("catalog", cwd, "full-access").pipe(Effect.map((turn) => turn.tools ?? [])),
    call: (input: {
      readonly owner: string;
      readonly cwd: string;
      readonly sandbox: typeof WorkspaceSandbox.Type;
      readonly name: string;
      readonly arguments: CodexResponsesInvocation["arguments"];
    }) =>
      run(input.owner, input.cwd, input.sandbox, {
        name: input.name,
        arguments:
          input.name === "exec_command" && typeof input.arguments !== "string"
            ? { workdir: input.cwd, ...input.arguments }
            : input.arguments,
      }).pipe(Effect.map((turn) => turn.output ?? null)),
  };
});
