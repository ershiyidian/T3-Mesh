import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as ServerConfig from "../config.ts";
import * as CodexInstallation from "./CodexInstallation.ts";

const DEFAULT_LISTEN_HOST = "127.0.0.1";
const DEFAULT_LISTEN_PORT = 0;
const DEFAULT_STARTUP_TIMEOUT = Duration.seconds(15);
const DEFAULT_RESTART_BACKOFF_BASE = Duration.millis(250);
const DEFAULT_RESTART_BACKOFF_MAX = Duration.seconds(30);
const DEFAULT_STABLE_UPTIME = Duration.seconds(30);
const CAPABILITY_TOKEN_BYTES = 32;

const DISALLOWED_EXTRA_ARG_FLAGS = new Set([
  "--listen",
  "--ws-auth",
  "--ws-token-file",
  "--ws-token-sha256",
  "--ws-shared-secret-file",
  "--ws-issuer",
  "--ws-audience",
  "--remote",
  "--remote-transport",
  "--environment-id",
  "--exit-on-stdin-close",
]);

export class CodexExecServerError extends Schema.TaggedError<CodexExecServerError>()(
  "CodexExecServerError",
  {
    operation: Schema.Literals(["config", "resolve", "spawn", "startup", "stop"]),
    reason: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `Codex exec-server ${this.operation} failed: ${this.reason}`;
  }
}

export const isCodexExecServerError = Schema.is(CodexExecServerError);

export interface CodexExecServerEndpoint {
  readonly url: string;
  readonly host: string;
  readonly port: number;
  readonly authBearerToken: string;
  readonly pid: number;
  readonly executablePath: string;
  readonly version: string;
  readonly generation: number;
  readonly startedAtMillis: number;
}

export type CodexExecServerStatus =
  | {
      readonly status: "stopped";
      readonly restartCount: number;
    }
  | {
      readonly status: "starting";
      readonly restartCount: number;
    }
  | {
      readonly status: "running";
      readonly endpoint: CodexExecServerEndpoint;
      readonly restartCount: number;
    }
  | {
      readonly status: "restarting";
      readonly restartCount: number;
      readonly lastExitCode: number | null;
    };

export interface CodexExecServerOptions {
  readonly listenHost?: string;
  readonly listenPort?: number;
  readonly concurrentRequests?: number;
  readonly codexHome?: string;
  readonly startupTimeout?: Duration.Input;
  readonly restartBackoffBase?: Duration.Input;
  readonly restartBackoffMax?: Duration.Input;
  readonly stableUptime?: Duration.Input;
  readonly extraArgs?: ReadonlyArray<string>;
  readonly env?: Readonly<Record<string, string | undefined>>;
}

export interface ParsedCodexExecServerListenUrl {
  readonly url: string;
  readonly host: string;
  readonly port: number;
}

export function isLoopbackHost(host: string): boolean {
  const normalized = host
    .trim()
    .toLowerCase()
    .replace(/^\[|\]$/gu, "");
  return normalized === "127.0.0.1" || normalized === "::1" || normalized === "localhost";
}

function formatListenUrl(host: string, port: number): string {
  const normalized = host
    .trim()
    .toLowerCase()
    .replace(/^\[|\]$/gu, "");
  const formattedHost = normalized.includes(":") ? `[${normalized}]` : normalized;
  return `ws://${formattedHost}:${port}`;
}

export function parseCodexExecServerListenUrl(line: string): ParsedCodexExecServerListenUrl | null {
  const match = /\bws:\/\/[^\s]+/u.exec(line.trim());
  if (!match) return null;
  let parsed: URL;
  try {
    parsed = new URL(match[0]);
  } catch {
    return null;
  }
  if (parsed.protocol !== "ws:") return null;
  if (parsed.username.length > 0 || parsed.password.length > 0) return null;
  if (parsed.pathname !== "/" && parsed.pathname !== "") return null;
  if (parsed.search.length > 0 || parsed.hash.length > 0) return null;
  if (!isLoopbackHost(parsed.hostname)) return null;
  if (!/^\d+$/u.test(parsed.port)) return null;
  const port = Number.parseInt(parsed.port, 10);
  if (!Number.isInteger(port) || port < 1 || port > 65535) return null;
  const host = parsed.hostname.replace(/^\[|\]$/gu, "");
  return {
    url: formatListenUrl(host, port),
    host,
    port,
  };
}

function hasDisallowedExtraArg(extraArgs: ReadonlyArray<string>): boolean {
  for (const arg of extraArgs) {
    const flag = arg.split("=", 1)[0]?.trim();
    if (flag && DISALLOWED_EXTRA_ARG_FLAGS.has(flag)) {
      return true;
    }
  }
  return false;
}

export function buildCodexExecServerArgs(input: {
  readonly listenUrl: string;
  readonly tokenSha256: string;
  readonly concurrentRequests?: number;
  readonly extraArgs?: ReadonlyArray<string>;
}): ReadonlyArray<string> {
  return [
    "exec-server",
    "--listen",
    input.listenUrl,
    "--ws-auth",
    "capability-token",
    "--ws-token-sha256",
    input.tokenSha256,
    ...(input.concurrentRequests !== undefined
      ? ["--concurrent-requests", String(input.concurrentRequests)]
      : []),
    ...(input.extraArgs ?? []),
  ];
}

interface ActiveExecServer {
  readonly child: ChildProcessSpawner.ChildProcessHandle;
  readonly scope: Scope.Closeable;
  readonly endpoint: CodexExecServerEndpoint;
  readonly generation: number;
  readonly startedAtMillis: number;
}

export class CodexExecServer extends Context.Service<
  CodexExecServer,
  {
    readonly ensureRunning: Effect.Effect<CodexExecServerEndpoint, CodexExecServerError>;
    readonly inspect: Effect.Effect<CodexExecServerStatus>;
    readonly restart: Effect.Effect<CodexExecServerEndpoint, CodexExecServerError>;
    readonly stop: Effect.Effect<void>;
    readonly changes: Stream.Stream<CodexExecServerStatus>;
  }
>()("t3/provider/CodexExecServer") {}

export const makeCodexExecServer = Effect.fn("makeCodexExecServer")(function* (
  options: CodexExecServerOptions = {},
) {
  const installation = yield* CodexInstallation.CodexInstallation;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const secureRandom = yield* SecureRandom.SecureRandom;
  const digest = yield* Digest.Digest;
  const platform = yield* HostProcess.Platform;
  const hostEnvironment = yield* HostProcess.Environment;
  const serviceScope = yield* Effect.scope;

  const listenHost = options.listenHost ?? DEFAULT_LISTEN_HOST;
  const listenPort = options.listenPort ?? DEFAULT_LISTEN_PORT;
  const concurrentRequests = options.concurrentRequests;
  const extraArgs = options.extraArgs ?? [];

  if (!isLoopbackHost(listenHost)) {
    return yield* new CodexExecServerError({
      operation: "config",
      reason: "Codex exec-server must bind to a loopback address.",
    });
  }
  if (!Number.isInteger(listenPort) || listenPort < 0 || listenPort > 65535) {
    return yield* new CodexExecServerError({
      operation: "config",
      reason: "Codex exec-server listenPort must be an integer between 0 and 65535.",
    });
  }
  if (
    concurrentRequests !== undefined &&
    (!Number.isInteger(concurrentRequests) || concurrentRequests < 1)
  ) {
    return yield* new CodexExecServerError({
      operation: "config",
      reason: "Codex exec-server concurrentRequests must be a positive integer.",
    });
  }
  if (hasDisallowedExtraArg(extraArgs)) {
    return yield* new CodexExecServerError({
      operation: "config",
      reason: "Codex exec-server extraArgs cannot override listen, auth, or remote flags.",
    });
  }

  const listenUrl = formatListenUrl(listenHost, listenPort);
  const startupTimeout = Duration.fromInputUnsafe(
    options.startupTimeout ?? DEFAULT_STARTUP_TIMEOUT,
  );
  const restartBackoffBaseMillis = Math.max(
    1,
    Duration.toMillis(
      Duration.fromInputUnsafe(options.restartBackoffBase ?? DEFAULT_RESTART_BACKOFF_BASE),
    ),
  );
  const restartBackoffMaxMillis = Math.max(
    restartBackoffBaseMillis,
    Duration.toMillis(
      Duration.fromInputUnsafe(options.restartBackoffMax ?? DEFAULT_RESTART_BACKOFF_MAX),
    ),
  );
  const stableUptimeMillis = Math.max(
    0,
    Duration.toMillis(Duration.fromInputUnsafe(options.stableUptime ?? DEFAULT_STABLE_UPTIME)),
  );

  const codexHome =
    options.codexHome ?? path.join(installation.managedDirectory, ".exec-server-home");

  const gate = yield* Semaphore.make(1);
  const desiredRunningRef = yield* Ref.make(false);
  const activeRef = yield* Ref.make<ActiveExecServer | null>(null);
  const statusRef = yield* SubscriptionRef.make<CodexExecServerStatus>({
    status: "stopped",
    restartCount: 0,
  });
  const generationRef = yield* Ref.make(0);
  const restartCountRef = yield* Ref.make(0);
  const restartDelayMillisRef = yield* Ref.make(0);
  const pendingRestartFiberRef = yield* Ref.make<Fiber.Fiber<void> | null>(null);

  const cancelPendingRestart = Effect.fnUntraced(function* () {
    const pending = yield* Ref.getAndSet(pendingRestartFiberRef, null);
    if (pending !== null) {
      yield* Fiber.interrupt(pending).pipe(Effect.ignore);
    }
  });

  const closeActive = Effect.fnUntraced(function* (active: ActiveExecServer | null) {
    if (active === null) return;
    yield* Scope.close(active.scope, Exit.void).pipe(Effect.ignore);
  });

  const computeNextBackoffDelay = Effect.fnUntraced(function* (uptimeMillis: number) {
    return yield* Ref.modify(restartDelayMillisRef, (current) => {
      if (uptimeMillis >= stableUptimeMillis) {
        return [0, restartBackoffBaseMillis] as const;
      }
      const next =
        current === 0 ? restartBackoffBaseMillis : Math.min(current * 2, restartBackoffMaxMillis);
      return [current, next] as const;
    });
  });

  let startLocked!: (
    cancelPending?: boolean,
  ) => Effect.Effect<CodexExecServerEndpoint, CodexExecServerError>;

  const scheduleRestart = Effect.fnUntraced(function* (
    initialDelayMillis: number,
    lastExitCode: number | null,
  ) {
    yield* cancelPendingRestart();
    const restartFiber = yield* Effect.forkIn(
      Effect.gen(function* () {
        let delayMillis = initialDelayMillis;
        let currentExitCode = lastExitCode;
        while (true) {
          if (delayMillis > 0) {
            yield* Effect.sleep(Duration.millis(delayMillis));
          }
          const outcome = yield* gate.withPermits(1)(
            Effect.gen(function* () {
              const desired = yield* Ref.get(desiredRunningRef);
              const existing = yield* Ref.get(activeRef);
              if (!desired || existing !== null) {
                return "done" as const;
              }
              const started = yield* Effect.result(startLocked(false));
              if (Result.isSuccess(started)) {
                return "done" as const;
              }
              const restartCount = yield* Ref.updateAndGet(restartCountRef, (count) => count + 1);
              yield* SubscriptionRef.set(statusRef, {
                status: "restarting",
                restartCount,
                lastExitCode: currentExitCode,
              });
              return "retry" as const;
            }),
          );
          if (outcome === "done") {
            yield* Ref.set(pendingRestartFiberRef, null);
            return;
          }
          currentExitCode = null;
          delayMillis = yield* computeNextBackoffDelay(0);
        }
      }).pipe(Effect.ignoreCause),
      serviceScope,
    );
    yield* Ref.set(pendingRestartFiberRef, restartFiber);
  });

  const supervise = Effect.fnUntraced(function* (active: ActiveExecServer) {
    const exitResult = yield* Effect.result(active.child.exitCode);
    const exitCode = Result.isSuccess(exitResult) ? Number(exitResult.success) : null;
    yield* gate.withPermits(1)(
      Effect.gen(function* () {
        const current = yield* Ref.get(activeRef);
        if (current?.generation !== active.generation) {
          return;
        }
        yield* Ref.set(activeRef, null);
        yield* closeActive(active);
        const desired = yield* Ref.get(desiredRunningRef);
        if (!desired) {
          const restartCount = yield* Ref.get(restartCountRef);
          yield* SubscriptionRef.set(statusRef, {
            status: "stopped",
            restartCount,
          });
          return;
        }
        const now = yield* Clock.currentTimeMillis;
        const uptimeMillis = Math.max(0, now - active.startedAtMillis);
        const delayMillis = yield* computeNextBackoffDelay(uptimeMillis);
        const restartCount = yield* Ref.updateAndGet(restartCountRef, (count) => count + 1);
        yield* SubscriptionRef.set(statusRef, {
          status: "restarting",
          restartCount,
          lastExitCode: exitCode,
        });
        yield* scheduleRestart(delayMillis, exitCode);
      }),
    );
  });

  startLocked = Effect.fn("CodexExecServer.start")(function* (cancelPending = true) {
    if (cancelPending) {
      yield* cancelPendingRestart();
    }
    const restartCount = yield* Ref.get(restartCountRef);
    yield* SubscriptionRef.set(statusRef, {
      status: "starting",
      restartCount,
    });

    const childScope = yield* Scope.make();
    const started = yield* Effect.gen(function* () {
      const executable = yield* installation.acquire().pipe(
        Scope.provide(childScope),
        Effect.mapError(
          (cause) =>
            new CodexExecServerError({
              operation: "resolve",
              reason: "Managed Codex executable is not available.",
              cause,
            }),
        ),
      );

      yield* fs.makeDirectory(codexHome, { recursive: true }).pipe(
        Effect.mapError(
          (cause) =>
            new CodexExecServerError({
              operation: "startup",
              reason: "Could not prepare isolated CODEX_HOME directory.",
              cause,
            }),
        ),
      );

      const tokenBytes = yield* secureRandom.randomBytes(CAPABILITY_TOKEN_BYTES).pipe(Effect.orDie);
      const authBearerToken = Hex.encode(tokenBytes);
      const tokenSha256 = Hex.encode(
        yield* digest
          .digest(Digest.sha256, new TextEncoder().encode(authBearerToken))
          .pipe(Effect.orDie),
      );

      const args = buildCodexExecServerArgs({
        listenUrl,
        tokenSha256,
        ...(concurrentRequests !== undefined ? { concurrentRequests } : {}),
        ...(extraArgs.length > 0 ? { extraArgs } : {}),
      });

      const resolved = yield* resolveSpawnCommand(executable.executablePath, args).pipe(
        Effect.provideService(HostProcess.Platform, platform),
      );

      const childEnv: Record<string, string | undefined> = {
        ...hostEnvironment,
        ...options.env,
        CODEX_HOME: codexHome,
      };
      delete childEnv.T3CODE_CODEX_LAUNCH_ARGS;

      const child = yield* spawner
        .spawn(
          ChildProcess.make(resolved.command, resolved.args, {
            detached: false,
            env: childEnv,
            shell: resolved.shell,
          }),
        )
        .pipe(
          Scope.provide(childScope),
          Effect.mapError(
            (cause) =>
              new CodexExecServerError({
                operation: "spawn",
                reason: "Failed to spawn codex exec-server process.",
                cause,
              }),
          ),
        );

      yield* Scope.addFinalizer(
        childScope,
        Effect.gen(function* () {
          const running = yield* child.isRunning.pipe(Effect.orElseSucceed(() => false));
          if (running) {
            yield* child.kill().pipe(Effect.ignore);
          }
        }),
      );

      const ready = yield* Deferred.make<ParsedCodexExecServerListenUrl, CodexExecServerError>();

      yield* child.stdout.pipe(
        Stream.decodeText(),
        Stream.splitLines,
        Stream.runForEach((line) =>
          Effect.gen(function* () {
            const parsed = parseCodexExecServerListenUrl(line);
            if (parsed !== null) {
              yield* Deferred.succeed(ready, parsed).pipe(Effect.ignore);
              return;
            }
            if (/\bwss?:\/\/[^\s]+/u.test(line.trim())) {
              yield* Deferred.fail(
                ready,
                new CodexExecServerError({
                  operation: "startup",
                  reason: "Codex exec-server reported a non-loopback or invalid endpoint.",
                }),
              ).pipe(Effect.ignore);
            }
          }),
        ),
        Effect.ignore,
        Effect.forkIn(childScope),
      );

      yield* child.stderr.pipe(Stream.runDrain, Effect.ignore, Effect.forkIn(childScope));

      const bound = yield* Effect.raceFirst(
        Deferred.await(ready),
        child.exitCode.pipe(
          Effect.flatMap(() =>
            Effect.fail(
              new CodexExecServerError({
                operation: "startup",
                reason: "Codex exec-server exited before reporting a loopback endpoint.",
              }),
            ),
          ),
          Effect.catchCause(() =>
            Effect.fail(
              new CodexExecServerError({
                operation: "startup",
                reason: "Codex exec-server exited before reporting a loopback endpoint.",
              }),
            ),
          ),
        ),
      ).pipe(
        Effect.timeoutOrElse({
          duration: startupTimeout,
          orElse: () =>
            Effect.fail(
              new CodexExecServerError({
                operation: "startup",
                reason: "Timed out waiting for Codex exec-server loopback endpoint.",
              }),
            ),
        }),
      );

      const generation = yield* Ref.updateAndGet(generationRef, (current) => current + 1);
      const startedAtMillis = yield* Clock.currentTimeMillis;
      const endpoint: CodexExecServerEndpoint = {
        url: bound.url,
        host: bound.host,
        port: bound.port,
        authBearerToken,
        pid: Number(child.pid),
        executablePath: executable.executablePath,
        version: executable.version,
        generation,
        startedAtMillis,
      };
      const active: ActiveExecServer = {
        child,
        scope: childScope,
        endpoint,
        generation,
        startedAtMillis,
      };
      yield* Ref.set(activeRef, active);
      yield* SubscriptionRef.set(statusRef, {
        status: "running",
        endpoint,
        restartCount: yield* Ref.get(restartCountRef),
      });
      yield* Effect.forkIn(supervise(active), serviceScope);
      return endpoint;
    }).pipe(Effect.onError(() => Scope.close(childScope, Exit.void).pipe(Effect.ignore)));

    return started;
  });

  const stopLocked = Effect.fn("CodexExecServer.stopLocked")(function* () {
    yield* Ref.set(desiredRunningRef, false);
    yield* cancelPendingRestart();
    const active = yield* Ref.getAndSet(activeRef, null);
    yield* closeActive(active);
    yield* Ref.set(restartDelayMillisRef, 0);
    const restartCount = yield* Ref.get(restartCountRef);
    yield* SubscriptionRef.set(statusRef, {
      status: "stopped",
      restartCount,
    });
  });

  const ensureRunning = Effect.fn("CodexExecServer.ensureRunning")(function* () {
    return yield* gate.withPermits(1)(
      Effect.gen(function* () {
        const active = yield* Ref.get(activeRef);
        if (active !== null) {
          const running = yield* active.child.isRunning.pipe(Effect.orElseSucceed(() => false));
          if (running) {
            return active.endpoint;
          }
          yield* Ref.set(activeRef, null);
          yield* closeActive(active);
        }
        yield* Ref.set(desiredRunningRef, true);
        return yield* startLocked().pipe(
          Effect.tapError(() =>
            Effect.gen(function* () {
              yield* Ref.set(desiredRunningRef, false);
              const restartCount = yield* Ref.get(restartCountRef);
              yield* SubscriptionRef.set(statusRef, {
                status: "stopped",
                restartCount,
              });
            }),
          ),
        );
      }),
    );
  });

  const restart = Effect.fn("CodexExecServer.restart")(function* () {
    return yield* gate.withPermits(1)(
      Effect.gen(function* () {
        yield* cancelPendingRestart();
        const active = yield* Ref.getAndSet(activeRef, null);
        yield* closeActive(active);
        yield* Ref.set(restartDelayMillisRef, 0);
        yield* Ref.set(desiredRunningRef, true);
        return yield* startLocked().pipe(
          Effect.tapError(() =>
            Effect.gen(function* () {
              yield* Ref.set(desiredRunningRef, false);
              const restartCount = yield* Ref.get(restartCountRef);
              yield* SubscriptionRef.set(statusRef, {
                status: "stopped",
                restartCount,
              });
            }),
          ),
        );
      }),
    );
  });

  const stop = Effect.fn("CodexExecServer.stop")(function* () {
    yield* gate.withPermits(1)(stopLocked());
  });

  yield* Effect.addFinalizer(() =>
    Effect.uninterruptible(gate.withPermits(1)(stopLocked())).pipe(Effect.ignore),
  );

  return CodexExecServer.of({
    ensureRunning: ensureRunning(),
    inspect: SubscriptionRef.get(statusRef),
    restart: restart(),
    stop: stop(),
    changes: SubscriptionRef.changes(statusRef),
  });
});

export const layer = Layer.effect(
  CodexExecServer,
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const path = yield* Path.Path;
    return yield* makeCodexExecServer({
      codexHome: path.join(config.stateDir, "providers", "codex", "exec-server"),
    });
  }),
);
