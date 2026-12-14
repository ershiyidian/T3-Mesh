// @effect-diagnostics nodeBuiltinImport:off tryCatchInEffectGen:off globalDateInEffect:off
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Semaphore from "effect/Semaphore";

import * as HostProcess from "@t3tools/shared/HostProcess";

import * as DesktopEnvironment from "../app/DesktopEnvironment.ts";
import * as DesktopObservability from "../app/DesktopObservability.ts";
import * as ElectronPowerMonitor from "../electron/ElectronPowerMonitor.ts";

const CHECK_INTERVAL_MS = 30_000;
const STARTUP_DELAY_MS = 2_000;
const POWER_RESUME_DELAY_MS = 3_000;
const CLI_TIMEOUT_MS = 5_000;
const RECYCLE_COOLDOWN_MS = 60_000;
const START_COOLDOWN_MS = 60_000;
const CONSECUTIVE_ZERO_PEER_THRESHOLD = 2;

const { logInfo, logWarning } = DesktopObservability.makeComponentLogger("desktop-easytier");

export type EasyTierCheckReason = "startup" | "periodic" | "power-resume";

export type EasyTierRepairPlan =
  | { readonly action: "noop" }
  | { readonly action: "add-missing"; readonly missingUris: ReadonlyArray<string> }
  | { readonly action: "recycle-connectors"; readonly uris: ReadonlyArray<string> };

export interface EasyTierStartCommand {
  readonly file: string;
  readonly args: ReadonlyArray<string>;
  readonly cwd?: string;
  readonly mode: "bundled-core" | "system-service";
}

export interface DesktopEasyTierRuntime {
  readonly cliPath: string;
  readonly corePath: string | null;
  readonly tomlPath: string;
}

export function easyTierCoreBinaryName(platform: NodeJS.Platform): string {
  return platform === "win32" ? "easytier-core.exe" : "easytier-core";
}

export function easyTierCliBinaryName(platform: NodeJS.Platform): string {
  return platform === "win32" ? "easytier-cli.exe" : "easytier-cli";
}

export function resolveBundledEasyTierDirCandidates(input: {
  readonly platform: NodeJS.Platform;
  readonly processArch: string;
  readonly isPackaged: boolean;
  readonly isDevelopment: boolean;
  readonly resourcesPath: string;
  readonly rootDir: string;
  readonly resolveResourcePathCandidates: (fileName: string) => readonly string[];
}): ReadonlyArray<string> {
  const devBundleDir = NodePath.join(
    input.rootDir,
    ".t3",
    "bundle",
    `${input.platform}-${input.processArch}`,
    "easytier",
  );
  if (input.isPackaged) {
    return [NodePath.join(input.resourcesPath, "easytier")];
  }
  if (input.isDevelopment) {
    return [devBundleDir, ...input.resolveResourcePathCandidates("easytier")];
  }
  return [...input.resolveResourcePathCandidates("easytier"), devBundleDir];
}

export function resolveBundledEasyTierDir(input: {
  readonly platform: NodeJS.Platform;
  readonly processArch: string;
  readonly isPackaged: boolean;
  readonly isDevelopment: boolean;
  readonly resourcesPath: string;
  readonly rootDir: string;
  readonly resolveResourcePathCandidates: (fileName: string) => readonly string[];
  readonly existsSync?: (candidatePath: string) => boolean;
}): string | null {
  const exists = input.existsSync ?? NodeFS.existsSync;
  const coreName = easyTierCoreBinaryName(input.platform);
  for (const candidate of resolveBundledEasyTierDirCandidates(input)) {
    if (exists(NodePath.join(candidate, coreName))) {
      return candidate;
    }
  }
  return null;
}

export function resolveDesktopEasyTierRuntime(input: {
  readonly platform: NodeJS.Platform;
  readonly homeDir: string;
  readonly baseDir?: string;
  readonly bundledDir?: string | null;
  readonly disabled?: boolean;
  readonly existsSync?: (candidatePath: string) => boolean;
}): DesktopEasyTierRuntime | null {
  const disabled = input.disabled ?? process.env.T3_EASYTIER_DISABLE === "1";
  if (disabled) {
    return null;
  }
  const exists = input.existsSync ?? NodeFS.existsSync;
  const coreName = easyTierCoreBinaryName(input.platform);
  const cliName = easyTierCliBinaryName(input.platform);
  const defaultEasyTierDir = NodePath.join(input.homeDir, ".t3-mesh", "easytier");
  const configDirs: Array<string> = [];
  if (input.baseDir) {
    const resolvedBase = NodePath.resolve(input.baseDir);
    const isDefaultUserHomeBase =
      resolvedBase === NodePath.resolve(input.homeDir, ".t3-mesh") ||
      resolvedBase === NodePath.resolve(input.homeDir, ".t3code") ||
      resolvedBase === NodePath.resolve(input.homeDir, ".t3-mesh", "userdata");
    configDirs.push(NodePath.join(input.baseDir, "easytier"));
    if (isDefaultUserHomeBase && !configDirs.includes(defaultEasyTierDir)) {
      configDirs.push(defaultEasyTierDir);
    }
  } else {
    configDirs.push(defaultEasyTierDir);
  }

  let selectedConfigDir: string | null = null;
  for (const dir of configDirs) {
    if (exists(NodePath.join(dir, "easytier.toml"))) {
      selectedConfigDir = dir;
      break;
    }
  }
  if (!selectedConfigDir) {
    return null;
  }

  const tomlPath = NodePath.join(selectedConfigDir, "easytier.toml");
  const binaryDirs = [input.bundledDir, selectedConfigDir].filter(
    (dir): dir is string => typeof dir === "string" && dir.length > 0,
  );

  let corePath: string | null = null;
  for (const dir of binaryDirs) {
    const candidate = NodePath.join(dir, coreName);
    if (exists(candidate)) {
      corePath = candidate;
      break;
    }
  }

  let cliPath: string | null = null;
  for (const dir of binaryDirs) {
    const candidate = NodePath.join(dir, cliName);
    if (exists(candidate)) {
      cliPath = candidate;
      break;
    }
  }

  if (!cliPath) {
    return null;
  }

  return { cliPath, corePath, tomlPath };
}

export function shouldAttemptEasyTierStart(input: {
  readonly reason: EasyTierCheckReason;
  readonly consecutiveProbeFailures: number;
  readonly nowMs: number;
  readonly lastStartAttemptAtMs: number;
  readonly cooldownMs?: number;
}): boolean {
  const threshold =
    input.reason === "startup" || input.reason === "power-resume"
      ? 1
      : CONSECUTIVE_ZERO_PEER_THRESHOLD;
  if (input.consecutiveProbeFailures < threshold) return false;
  const cooldownMs = input.cooldownMs ?? START_COOLDOWN_MS;
  return input.lastStartAttemptAtMs <= 0 || input.nowMs - input.lastStartAttemptAtMs >= cooldownMs;
}

export function resolveEasyTierStartCommand(
  platform: NodeJS.Platform,
  options?: {
    readonly corePath?: string | null;
    readonly tomlPath?: string;
  },
): EasyTierStartCommand | null {
  if (options?.corePath && options?.tomlPath) {
    return {
      file: options.corePath,
      args: ["--config-file", options.tomlPath, "--disable-env-parsing"],
      cwd: NodePath.dirname(options.corePath),
      mode: "bundled-core",
    };
  }
  if (platform === "win32") {
    return {
      file: "schtasks.exe",
      args: ["/Run", "/TN", "T3-Mesh-EasyTier"],
      mode: "system-service",
    };
  }
  if (platform === "linux") {
    return {
      file: "systemctl",
      args: ["--user", "start", "easytier.service"],
      mode: "system-service",
    };
  }
  return null;
}

export function parseEasyTierRpcPortal(tomlText: string): string | null {
  for (const rawLine of tomlText.split(/\r?\n/)) {
    const line = rawLine.replace(/#.*$/, "").trim();
    if (line.length === 0) continue;
    if (line.startsWith("[")) break;
    const match = /^rpc_portal\s*=\s*["']([^"']+)["']$/.exec(line);
    const rawPortal = match?.[1]?.trim();
    if (!rawPortal) continue;
    if (/^\d+$/.test(rawPortal)) {
      return `127.0.0.1:${rawPortal}`;
    }
    if (/^(?:127\.0\.0\.1|localhost|\[::1\]):\d+$/i.test(rawPortal)) {
      return rawPortal;
    }
    return null;
  }
  return null;
}

export function buildEasyTierCliArgs(
  args: ReadonlyArray<string>,
  rpcPortal: string | null,
): ReadonlyArray<string> {
  return rpcPortal ? ["-p", rpcPortal, ...args] : args;
}

export function shouldRepairEasyTierConnectors(input: {
  readonly isBundledCoreMode: boolean;
  readonly ownsProcess: boolean;
}): boolean {
  return !input.isBundledCoreMode || input.ownsProcess;
}

/**
 * Parses `[[peer]]` `uri = "..."` entries from an EasyTier TOML file.
 * Ignores comments, blank lines, and non-`[[peer]]` sections.
 */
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

/**
 * Parses `easytier-cli -o json connector list` output into connector URL strings.
 */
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

/**
 * Counts non-local peers that do not report a complete packet-loss outage.
 * Returns null if the JSON is invalid or not an array.
 */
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

/**
 * Pure decision function for EasyTier tunnel self-healing.
 */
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

/**
 * Background EasyTier health supervisor embedded in T3-Mesh Desktop.
 * Uses EasyTier's local unprivileged RPC portal (127.0.0.1:15888) via easytier-cli
 * to keep configured TCP/UDP connectors alive and recover zombie tunnels after
 * sleep/wake or campus NAT drops without requiring UAC or manual PowerShell commands.
 */
export const listen = Effect.gen(function* () {
  const homeDir = yield* HostProcess.HomeDirectory;
  const platform = yield* HostProcess.Platform;
  const powerMonitor = yield* Effect.serviceOption(ElectronPowerMonitor.ElectronPowerMonitor);
  const environment = yield* Effect.serviceOption(DesktopEnvironment.DesktopEnvironment);

  const bundledDir = Option.match(environment, {
    onNone: () => null,
    onSome: (env) =>
      resolveBundledEasyTierDir({
        platform: env.platform,
        processArch: env.processArch,
        isPackaged: env.isPackaged,
        isDevelopment: env.isDevelopment,
        resourcesPath: env.resourcesPath,
        rootDir: env.rootDir,
        resolveResourcePathCandidates: env.resolveResourcePathCandidates,
      }),
  });

  const resolved = resolveDesktopEasyTierRuntime({
    platform,
    homeDir,
    ...(Option.isSome(environment) ? { baseDir: environment.value.baseDir } : {}),
    bundledDir,
  });
  if (!resolved) {
    return;
  }

  const { cliPath, corePath, tomlPath } = resolved;
  let owned: NodeChildProcess.ChildProcess | null = null;
  const startBundledCore = (cmd: EasyTierStartCommand) =>
    new Promise<boolean>((resolve) => {
      if (owned && owned.exitCode === null && owned.signalCode === null && !owned.killed) {
        resolve(false);
        return;
      }
      const child = NodeChildProcess.spawn(cmd.file, [...cmd.args], {
        cwd: cmd.cwd,
        windowsHide: true,
        stdio: "ignore",
      });
      owned = child;
      let settled = false;
      child.once("spawn", () => {
        if (settled) return;
        settled = true;
        resolve(true);
      });
      child.on("error", () => {
        if (!child.pid && owned === child) {
          owned = null;
        }
        if (settled) return;
        settled = true;
        resolve(false);
      });
      child.once("exit", () => {
        if (owned === child) {
          owned = null;
        }
      });
    });
  const scope = yield* Effect.scope;
  const gate = yield* Semaphore.make(1);
  const consecutiveZeroRef = yield* Ref.make(0);
  const consecutiveProbeFailureRef = yield* Ref.make(0);
  const lastRecycleAtRef = yield* Ref.make(0);
  const lastStartAttemptAtRef = yield* Ref.make(0);
  const runFork = Effect.runForkWith(yield* Effect.context<never>());

  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      const child = owned;
      owned = null;
      if (child && child.exitCode === null && child.signalCode === null && !child.killed) {
        child.kill();
      }
    }),
  );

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
          const rpcPortal = parseEasyTierRpcPortal(tomlText);
          const cli = (args: ReadonlyArray<string>) =>
            runEasyTierCli(cliPath, buildEasyTierCliArgs(args, rpcPortal));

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
            const startCmd = resolveEasyTierStartCommand(platform, { corePath, tomlPath });
            if (
              startCmd &&
              shouldAttemptEasyTierStart({
                reason,
                consecutiveProbeFailures: failureCount,
                nowMs,
                lastStartAttemptAtMs,
              })
            ) {
              if (startCmd.mode === "bundled-core") {
                if (
                  !owned ||
                  owned.exitCode !== null ||
                  owned.signalCode !== null ||
                  owned.killed
                ) {
                  yield* Ref.set(lastStartAttemptAtRef, nowMs);
                  const startOk = yield* Effect.promise(() => startBundledCore(startCmd));
                  yield* logWarning("easytier rpc unavailable; started bundled easytier-core", {
                    reason,
                    failureCount,
                    startOk,
                    command: startCmd.file,
                  });
                }
              } else {
                yield* Ref.set(lastStartAttemptAtRef, nowMs);
                const startRes = yield* Effect.promise(() =>
                  runEasyTierCli(startCmd.file, startCmd.args),
                );
                yield* logWarning("easytier rpc unavailable; attempted daemon start", {
                  reason,
                  failureCount,
                  startOk: startRes.ok,
                  command: startCmd.file,
                });
              }
            } else if (failureCount === CONSECUTIVE_ZERO_PEER_THRESHOLD) {
              yield* logWarning("easytier rpc health checks repeatedly failed", {
                reason,
                failureCount,
                connectorOk: connectorRes.ok,
                peerOk: peerRes.ok,
              });
            }
            return;
          }

          if (
            !shouldRepairEasyTierConnectors({
              isBundledCoreMode: corePath !== null,
              ownsProcess: owned !== null,
            })
          ) {
            return;
          }

          const previousProbeFailures = yield* Ref.getAndSet(consecutiveProbeFailureRef, 0);
          if (previousProbeFailures >= CONSECUTIVE_ZERO_PEER_THRESHOLD) {
            yield* logInfo("easytier rpc health check recovered", { reason });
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
            yield* logInfo("adding missing easytier connectors", {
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
            yield* logWarning("recycling stalled easytier connectors", {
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
          logWarning("easytier supervisor check error", { reason, error: String(cause) }),
        ),
      );

  yield* logInfo("easytier supervisor started", { cliPath, corePath, tomlPath });

  yield* Effect.sleep(Duration.millis(STARTUP_DELAY_MS)).pipe(
    Effect.andThen(runHealthCheck("startup")),
    Effect.forkScoped,
  );

  yield* Effect.sleep(Duration.millis(CHECK_INTERVAL_MS)).pipe(
    Effect.andThen(runHealthCheck("periodic")),
    Effect.repeat(Schedule.spaced(Duration.millis(CHECK_INTERVAL_MS))),
    Effect.forkScoped,
  );

  const triggerPowerResume = () => {
    runFork(
      Effect.sleep(Duration.millis(POWER_RESUME_DELAY_MS)).pipe(
        Effect.andThen(runHealthCheck("power-resume")),
        Effect.forkIn(scope),
        Effect.asVoid,
      ),
    );
  };
  if (Option.isSome(powerMonitor)) {
    yield* powerMonitor.value.onSimpleEvent("resume", triggerPowerResume);
    yield* powerMonitor.value.onSimpleEvent("unlock-screen", triggerPowerResume);
  }
});
