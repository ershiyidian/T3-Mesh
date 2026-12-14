// @effect-diagnostics nodeBuiltinImport:off globalDate:off globalDateInEffect:off tryCatchInEffectGen:off
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeSea from "node:sea";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Semaphore from "effect/Semaphore";
import * as HostProcess from "@t3tools/shared/HostProcess";

import * as ServerConfig from "../config.ts";

const CHECK_INTERVAL_MS = 30_000;
const STARTUP_DELAY_MS = 2_000;
const CLI_TIMEOUT_MS = 5_000;
const RECYCLE_COOLDOWN_MS = 60_000;
const START_COOLDOWN_MS = 60_000;
const CONSECUTIVE_ZERO_PEER_THRESHOLD = 2;

export type EasyTierCheckReason = "startup" | "periodic" | "nudge";

export type EasyTierRepairPlan =
  | { readonly action: "noop" }
  | { readonly action: "add-missing"; readonly missingUris: ReadonlyArray<string> }
  | { readonly action: "recycle-connectors"; readonly uris: ReadonlyArray<string> };

export function shouldAttemptEasyTierStart(input: {
  readonly reason: EasyTierCheckReason;
  readonly consecutiveProbeFailures: number;
  readonly nowMs: number;
  readonly lastStartAttemptAtMs: number;
  readonly cooldownMs?: number;
}): boolean {
  const threshold = input.reason === "startup" ? 1 : CONSECUTIVE_ZERO_PEER_THRESHOLD;
  if (input.consecutiveProbeFailures < threshold) return false;
  const cooldownMs = input.cooldownMs ?? START_COOLDOWN_MS;
  return input.lastStartAttemptAtMs <= 0 || input.nowMs - input.lastStartAttemptAtMs >= cooldownMs;
}

export function resolveEasyTierStartCommand(
  platform: NodeJS.Platform,
): { readonly file: string; readonly args: ReadonlyArray<string> } | null {
  if (platform === "win32") {
    return { file: "schtasks.exe", args: ["/Run", "/TN", "T3-Mesh-EasyTier"] };
  }
  if (platform === "linux") {
    return { file: "systemctl", args: ["--user", "start", "easytier.service"] };
  }
  return null;
}

export function parseEasyTierPeerUris(tomlText: string): ReadonlyArray<string> {
  const uris: Array<string> = [];
  const seen = new Set<string>();
  let inPeerSection = false;

  for (const rawLine of tomlText.split(/\r?\n/)) {
    const line = rawLine.replace(/#.*$/, "").trim();
    if (line.length === 0) continue;
    if (line.startsWith("[")) {
      inPeerSection = line === "[[peer]]";
      continue;
    }
    if (!inPeerSection) continue;
    const match = /^uri\s*=\s*["']([^"']+)["']$/.exec(line);
    const uri = match?.[1]?.trim();
    if (uri && !seen.has(uri)) {
      seen.add(uri);
      uris.push(uri);
    }
  }
  return uris;
}

export function parseConnectorUrls(jsonText: string): ReadonlyArray<string> {
  try {
    const parsed: unknown = JSON.parse(jsonText);
    if (!Array.isArray(parsed)) return [];
    const urls: Array<string> = [];
    for (const item of parsed) {
      if (item && typeof item === "object") {
        const record = item as Record<string, unknown>;
        const nested = record.url;
        if (typeof nested === "string" && nested.trim().length > 0) {
          urls.push(nested.trim());
        } else if (nested && typeof nested === "object") {
          const innerUrl = (nested as Record<string, unknown>).url;
          if (typeof innerUrl === "string" && innerUrl.trim().length > 0) {
            urls.push(innerUrl.trim());
          }
        }
      }
    }
    return urls;
  } catch {
    return [];
  }
}

export function countRemotePeers(jsonText: string): number | null {
  try {
    const parsed: unknown = JSON.parse(jsonText);
    if (!Array.isArray(parsed)) return null;
    let count = 0;
    for (const item of parsed) {
      if (item && typeof item === "object") {
        const record = item as Record<string, unknown>;
        const cost = String(record.cost ?? "")
          .trim()
          .toLowerCase();
        if (cost !== "local" && cost.length > 0) {
          const lossRate = String(record.loss_rate ?? "").trim();
          const lossPercent = /^\d+(?:\.\d+)?%$/.test(lossRate)
            ? Number.parseFloat(lossRate)
            : null;
          if (lossPercent !== null && lossPercent >= 100) continue;
          count += 1;
        }
      }
    }
    return count;
  } catch {
    return null;
  }
}

export function planEasyTierRepair(input: {
  readonly desiredUris: ReadonlyArray<string>;
  readonly currentConnectors: ReadonlyArray<string>;
  readonly remotePeerCount: number;
  readonly consecutiveZeroPeerChecks: number;
  readonly nowMs: number;
  readonly lastRecycleAtMs: number;
  readonly cooldownMs?: number;
}): EasyTierRepairPlan {
  if (input.desiredUris.length === 0) {
    return { action: "noop" };
  }

  const activeSet = new Set(input.currentConnectors);
  const missingUris = input.desiredUris.filter((uri) => !activeSet.has(uri));
  if (missingUris.length > 0) {
    return { action: "add-missing", missingUris };
  }

  const cooldownMs = input.cooldownMs ?? RECYCLE_COOLDOWN_MS;
  const cooldownElapsed =
    input.lastRecycleAtMs <= 0 || input.nowMs - input.lastRecycleAtMs >= cooldownMs;

  if (
    input.remotePeerCount === 0 &&
    cooldownElapsed &&
    input.consecutiveZeroPeerChecks >= CONSECUTIVE_ZERO_PEER_THRESHOLD
  ) {
    return { action: "recycle-connectors", uris: input.desiredUris };
  }

  return { action: "noop" };
}

function runEasyTierCli(
  cliPath: string,
  args: ReadonlyArray<string>,
): Promise<{ readonly ok: boolean; readonly stdout: string; readonly stderr: string }> {
  return new Promise((resolve) => {
    NodeChildProcess.execFile(
      cliPath,
      [...args],
      {
        timeout: CLI_TIMEOUT_MS,
        windowsHide: true,
        maxBuffer: 1024 * 1024,
      },
      (error, stdout, stderr) => {
        resolve({
          ok: error === null,
          stdout: typeof stdout === "string" ? stdout : "",
          stderr: typeof stderr === "string" ? stderr : "",
        });
      },
    );
  });
}

export function resolveEasyTierPaths(
  baseDir: string,
  options?: {
    readonly homeDir?: string;
    readonly bundledDir?: string;
    readonly disabled?: boolean;
    readonly platform?: NodeJS.Platform;
    readonly existsSync?: (candidatePath: string) => boolean;
  },
): {
  readonly cliPath: string;
  readonly tomlPath: string;
  readonly corePath?: string;
} | null {
  const disabled = options?.disabled ?? process.env.T3_EASYTIER_DISABLE === "1";
  if (disabled) {
    return null;
  }
  const homeDir = options?.homeDir ?? NodeOS.homedir();
  const exists = options?.existsSync ?? NodeFS.existsSync;
  const platform = options?.platform ?? HostProcess.Platform.defaultValue();
  const cliName = platform === "win32" ? "easytier-cli.exe" : "easytier-cli";
  const resolvedBase = NodePath.resolve(baseDir);
  const isDefaultUserHomeBase =
    resolvedBase === NodePath.resolve(homeDir, ".t3-mesh") ||
    resolvedBase === NodePath.resolve(homeDir, ".t3code") ||
    resolvedBase === NodePath.resolve(homeDir, ".t3-mesh", "userdata");
  const candidateDirs = isDefaultUserHomeBase
    ? [NodePath.join(baseDir, "easytier"), NodePath.join(homeDir, ".t3-mesh", "easytier")]
    : [NodePath.join(baseDir, "easytier")];
  for (const dir of candidateDirs) {
    const cliPath = NodePath.join(dir, cliName);
    const tomlPath = NodePath.join(dir, "easytier.toml");
    if (options?.bundledDir && exists(tomlPath)) {
      const bundledCli = NodePath.join(options.bundledDir, cliName);
      const corePath = NodePath.join(
        options.bundledDir,
        platform === "win32" ? "easytier-core.exe" : "easytier-core",
      );
      if (exists(bundledCli) && exists(corePath))
        return { cliPath: bundledCli, corePath, tomlPath };
    }
    if (exists(cliPath) && exists(tomlPath)) {
      return { cliPath, tomlPath };
    }
  }
  return null;
}

let activeNudgeHandler: (() => void) | null = null;

export function nudgeServerEasyTierSupervisor(): boolean {
  if (!activeNudgeHandler) return false;
  activeNudgeHandler();
  return true;
}

/**
 * Daemon-resident EasyTier self-healing supervisor.
 * Runs 24/7 inside `apps/server` regardless of whether any Desktop/Electron GUI window is open,
 * automatically re-adding dropped connectors and recycling stalled NAT tunnels after sleep/wake.
 */
export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const platform = yield* HostProcess.Platform;
    const resolved = resolveEasyTierPaths(config.baseDir, {
      platform,
      ...(NodeSea.isSea()
        ? { bundledDir: NodePath.join(NodePath.dirname(process.execPath), "easytier") }
        : {}),
    });
    if (!resolved) {
      return;
    }
    const { cliPath, tomlPath, corePath } = resolved;
    let owned: NodeChildProcess.ChildProcess | undefined;
    const startBundled = (file: string) =>
      new Promise<boolean>((resolve) => {
        if (owned) return resolve(false);
        const child = NodeChildProcess.spawn(
          file,
          ["--config-file", tomlPath, "--disable-env-parsing"],
          {
            cwd: NodePath.dirname(tomlPath),
            windowsHide: true,
            stdio: "ignore",
          },
        );
        owned = child;
        child.once("spawn", () => resolve(true));
        child.on("error", () => {
          if (!child.pid && owned === child) owned = undefined;
          resolve(false);
        });
        child.once("exit", () => {
          if (owned === child) owned = undefined;
        });
      });
    const scope = yield* Effect.scope;
    const gate = yield* Semaphore.make(1);
    const consecutiveZeroRef = yield* Ref.make(0);
    const consecutiveProbeFailureRef = yield* Ref.make(0);
    const lastRecycleAtRef = yield* Ref.make(0);
    const lastStartAttemptAtRef = yield* Ref.make(0);
    const runFork = Effect.runForkWith(yield* Effect.context<never>());

    const runHealthCheck = (reason: EasyTierCheckReason) =>
      gate
        .withPermits(1)(
          Effect.gen(function* () {
            let tomlText = "";
            try {
              tomlText = NodeFS.readFileSync(tomlPath, "utf8");
            } catch {
              return;
            }
            const desiredUris = parseEasyTierPeerUris(tomlText);
            if (desiredUris.length === 0 && !corePath) return;
            const portal = /^\s*rpc_portal\s*=\s*["']127\.0\.0\.1:(\d+)["']/m.exec(tomlText)?.[1];
            const cli = (args: ReadonlyArray<string>) =>
              runEasyTierCli(cliPath, portal ? ["-p", "127.0.0.1:" + portal, ...args] : args);

            const [connectorRes, peerRes] = yield* Effect.promise(() =>
              Promise.all([
                cli(["-o", "json", "connector", "list"]),
                cli(["-o", "json", "peer", "list"]),
              ]),
            );

            if (!connectorRes.ok || !peerRes.ok) {
              const failureCount = yield* Ref.updateAndGet(
                consecutiveProbeFailureRef,
                (count) => count + 1,
              );
              const nowMs = Date.now();
              const lastStartAttemptAtMs = yield* Ref.get(lastStartAttemptAtRef);
              const startCmd = corePath ? null : resolveEasyTierStartCommand(platform);
              if (
                (startCmd || (corePath && !owned && !connectorRes.ok && !peerRes.ok)) &&
                shouldAttemptEasyTierStart({
                  reason,
                  consecutiveProbeFailures: failureCount,
                  nowMs,
                  lastStartAttemptAtMs,
                })
              ) {
                yield* Ref.set(lastStartAttemptAtRef, nowMs);
                const startOk = startCmd
                  ? (yield* Effect.promise(() => runEasyTierCli(startCmd.file, startCmd.args))).ok
                  : corePath
                    ? yield* Effect.promise(() => startBundled(corePath))
                    : false;
                yield* Effect.logWarning(
                  "server easytier rpc unavailable; attempted daemon start",
                  {
                    reason,
                    failureCount,
                    startOk,
                    command: startCmd?.file ?? corePath,
                  },
                );
              } else if (failureCount === CONSECUTIVE_ZERO_PEER_THRESHOLD) {
                yield* Effect.logWarning("server easytier rpc health checks repeatedly failed", {
                  reason,
                  failureCount,
                  connectorOk: connectorRes.ok,
                  peerOk: peerRes.ok,
                });
              }
              return;
            }

            if (corePath && !owned) return;
            const previousProbeFailures = yield* Ref.getAndSet(consecutiveProbeFailureRef, 0);
            if (previousProbeFailures >= CONSECUTIVE_ZERO_PEER_THRESHOLD) {
              yield* Effect.logInfo("server easytier rpc health check recovered", { reason });
            }

            const currentConnectors = parseConnectorUrls(connectorRes.stdout);
            const remotePeerCount = countRemotePeers(peerRes.stdout);
            if (remotePeerCount === null) return;

            const consecutiveZeroPeerChecks = yield* Ref.updateAndGet(consecutiveZeroRef, (prev) =>
              remotePeerCount === 0 ? prev + 1 : 0,
            );
            const lastRecycleAtMs = yield* Ref.get(lastRecycleAtRef);
            const nowMs = Date.now();

            const plan = planEasyTierRepair({
              desiredUris,
              currentConnectors,
              remotePeerCount,
              consecutiveZeroPeerChecks,
              nowMs,
              lastRecycleAtMs,
            });

            if (plan.action === "add-missing") {
              yield* Effect.logInfo("server easytier adding missing connectors", {
                reason,
                missingUris: plan.missingUris,
              });
              for (const uri of plan.missingUris) {
                yield* Effect.promise(() => cli(["connector", "add", uri]));
              }
              return;
            }

            if (plan.action === "recycle-connectors") {
              yield* Ref.set(lastRecycleAtRef, nowMs);
              yield* Ref.set(consecutiveZeroRef, 0);
              yield* Effect.logWarning("server easytier recycling stalled connectors", {
                reason,
                uris: plan.uris,
              });
              for (const uri of plan.uris) {
                yield* Effect.promise(() => cli(["connector", "remove", uri]));
              }
              yield* Effect.sleep(Duration.millis(500));
              for (const uri of plan.uris) {
                yield* Effect.promise(() => cli(["connector", "add", uri]));
              }
            }
          }),
        )
        .pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("server easytier supervisor check error", {
              reason,
              error: String(cause),
            }),
          ),
        );

    activeNudgeHandler = () => {
      runFork(runHealthCheck("nudge").pipe(Effect.forkIn(scope), Effect.asVoid));
    };
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        activeNudgeHandler = null;
        if (owned && owned.exitCode === null && owned.signalCode === null) owned.kill();
      }),
    );

    yield* Effect.logInfo("server easytier supervisor started", { cliPath, tomlPath });

    yield* Effect.sleep(Duration.millis(STARTUP_DELAY_MS)).pipe(
      Effect.andThen(runHealthCheck("startup")),
      Effect.forkScoped,
    );

    yield* Effect.sleep(Duration.millis(CHECK_INTERVAL_MS)).pipe(
      Effect.andThen(runHealthCheck("periodic")),
      Effect.repeat(Schedule.spaced(Duration.millis(CHECK_INTERVAL_MS))),
      Effect.forkScoped,
    );
  }),
);
