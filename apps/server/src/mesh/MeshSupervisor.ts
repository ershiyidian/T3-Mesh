// @effect-diagnostics globalTimers:off
// @effect-diagnostics nodeBuiltinImport:off -- Process supervisor, TOML rendering, and SHA-256 verification.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import type {
  EnvironmentId,
  MeshBundleManifest,
  MeshEasyTierMode,
  MeshRollingUpgradePlan,
  MeshRollingUpgradeStage,
  MeshSupervisorConfig,
} from "@t3tools/contracts";

export const BUNDLE_MANIFEST_FILENAME = "bundle-manifest.json";

export interface ResolvedBundleCodex {
  readonly executablePath: string;
  readonly version: string;
  readonly bundleVersion: string;
  readonly sha256: string;
}

export interface RollingUpgradeCandidateNode {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly online: boolean;
  readonly role: "edge" | "gateway" | "hub";
  readonly currentBundleVersion: string | null;
}

export function ensureDualProtocolPeers(peers: ReadonlyArray<string>): ReadonlyArray<string> {
  const ordered: Array<string> = [];
  const seen = new Set<string>();
  const add = (uri: string) => {
    const trimmed = uri.trim();
    if (!trimmed || seen.has(trimmed)) return;
    seen.add(trimmed);
    ordered.push(trimmed);
  };
  for (const raw of peers) {
    const trimmed = raw.trim();
    if (!trimmed) continue;
    add(trimmed);
    if (trimmed.startsWith("udp://")) {
      add(`tcp://${trimmed.slice("udp://".length)}`);
    } else if (trimmed.startsWith("tcp://")) {
      add(`udp://${trimmed.slice("tcp://".length)}`);
    }
  }
  return ordered;
}

export function resolveEffectiveEasyTierMode(
  requested: MeshEasyTierMode,
  host: { readonly platform: NodeJS.Platform; readonly uid?: number; readonly isAdmin?: boolean },
): "tun" | "no_tun" {
  if (requested === "tun" || requested === "no_tun") return requested;
  if (host.platform === "linux") {
    return host.uid === 0 ? "tun" : "no_tun";
  }
  if (host.platform === "win32") {
    return host.isAdmin === false ? "no_tun" : "tun";
  }
  return host.uid === 0 ? "tun" : "no_tun";
}

function escapeTomlString(value: string): string {
  return value.replaceAll("\\", "\\\\").replaceAll('"', '\\"');
}

export function renderEasyTierRuntimeToml(
  config: MeshSupervisorConfig,
  effectiveMode: "tun" | "no_tun",
  networkSecret: string,
): string {
  const peers = ensureDualProtocolPeers(config.peers);
  const lines: Array<string> = [
    `instance_name = "t3-mesh-${escapeTomlString(config.hostname)}"`,
    `hostname = "${escapeTomlString(config.hostname)}"`,
    `ipv4 = "${escapeTomlString(config.ipv4)}"`,
    `dhcp = false`,
    `listeners = [ "tcp://0.0.0.0:0", "udp://0.0.0.0:0" ]`,
    `rpc_portal = "127.0.0.1:${config.rpcPort}"`,
  ];

  if (effectiveMode === "no_tun") {
    lines.push(`socks5_proxy = "socks5://127.0.0.1:${config.socksPort}"`);
  }

  lines.push(
    "",
    "[network_identity]",
    `network_name = "${escapeTomlString(config.networkName)}"`,
    `network_secret = "${escapeTomlString(networkSecret)}"`,
  );

  for (const peer of peers) {
    lines.push("", "[[peer]]", `uri = "${escapeTomlString(peer)}"`);
  }

  for (const fwd of config.portForwards) {
    lines.push(
      "",
      "[[port_forward]]",
      `proto = "${fwd.proto}"`,
      `bind_addr = "${escapeTomlString(fwd.bindAddr)}"`,
      `dst_addr = "${escapeTomlString(fwd.dstAddr)}"`,
    );
  }

  lines.push(
    "",
    "[flags]",
    `no_tun = ${effectiveMode === "no_tun" ? "true" : "false"}`,
    `use_smoltcp = ${effectiveMode === "no_tun" ? "true" : "false"}`,
    `enable_encryption = true`,
    `disable_upnp = true`,
    `enable_ipv6 = false`,
    `relay_network_whitelist = "${escapeTomlString(config.networkName)}"`,
    "",
  );
  return lines.join("\n");
}

async function sha256FileHex(filePath: string): Promise<string> {
  const hash = NodeCrypto.createHash("sha256");
  await new Promise<void>((resolve, reject) => {
    const stream = NodeFS.createReadStream(filePath);
    stream.on("data", (chunk) => hash.update(chunk));
    stream.on("error", reject);
    stream.on("end", () => resolve());
  });
  return hash.digest("hex");
}

export function isCodexAutoUpdateLocked(
  env: Readonly<Record<string, string | undefined>>,
  manifest: MeshBundleManifest | null,
): boolean {
  if (env.T3_ALLOW_UNPINNED_CODEX_UPDATES === "1") return false;
  if (env.T3_MESH_BUNDLE_LOCK === "1") return true;
  return manifest?.defaults.lockCodexVersion === true;
}

export async function resolveBundlePinnedCodex(
  bundleDir: string,
): Promise<ResolvedBundleCodex | null> {
  const manifestPath = NodePath.join(bundleDir, BUNDLE_MANIFEST_FILENAME);
  if (!NodeFS.existsSync(manifestPath)) return null;
  const manifest = JSON.parse(await NodeFSP.readFile(manifestPath, "utf8")) as MeshBundleManifest;
  const codex = manifest.components?.codex;
  if (!codex) return null;
  const executablePath = NodePath.join(bundleDir, codex.relativePath);
  if (!NodeFS.existsSync(executablePath)) {
    throw new Error(`Bundle-pinned Codex binary missing at ${executablePath}.`);
  }
  const actualSha = await sha256FileHex(executablePath);
  if (actualSha !== codex.sha256) {
    throw new Error(
      `Bundle-pinned Codex SHA-256 mismatch: expected ${codex.sha256}, got ${actualSha}.`,
    );
  }
  return {
    executablePath,
    version: codex.version,
    bundleVersion: manifest.bundleVersion,
    sha256: actualSha,
  };
}

const ROLE_UPGRADE_PRIORITY: Readonly<Record<RollingUpgradeCandidateNode["role"], number>> = {
  edge: 0,
  gateway: 1,
  hub: 2,
};

export function planRollingUpgrade(input: {
  readonly nodes: ReadonlyArray<RollingUpgradeCandidateNode>;
  readonly targetBundleVersion: string;
  readonly manifestUrl: string;
}): MeshRollingUpgradePlan {
  const skippedOffline: Array<EnvironmentId> = [];
  const eligible: Array<RollingUpgradeCandidateNode> = [];

  for (const node of input.nodes) {
    if (!node.online) {
      skippedOffline.push(node.environmentId);
      continue;
    }
    if (node.currentBundleVersion === input.targetBundleVersion) {
      continue;
    }
    eligible.push(node);
  }

  eligible.sort((a, b) => {
    const roleDiff = ROLE_UPGRADE_PRIORITY[a.role] - ROLE_UPGRADE_PRIORITY[b.role];
    if (roleDiff !== 0) return roleDiff;
    return a.label.localeCompare(b.label);
  });

  const stages: Array<MeshRollingUpgradeStage> = eligible.map((node, index) => ({
    order: index + 1,
    environmentId: node.environmentId,
    label: node.label,
    role: node.role,
    currentBundleVersion: node.currentBundleVersion,
  }));

  return {
    targetBundleVersion: input.targetBundleVersion,
    manifestUrl: input.manifestUrl,
    maxUnavailable: 1,
    stages,
    skippedOffline,
  };
}

export interface SupervisedChildSpec {
  readonly name: string;
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly env?: Readonly<Record<string, string | undefined>>;
}

export function buildSupervisorLaunchSpecs(input: {
  readonly bundleDir: string;
  readonly manifest: MeshBundleManifest;
  readonly config: MeshSupervisorConfig;
  readonly effectiveMode: "tun" | "no_tun";
  readonly runtimeTomlPath: string;
  readonly baseDir: string;
}): ReadonlyArray<SupervisedChildSpec> {
  const easytier = input.manifest.components["easytier-core"];
  const nodeBin = input.manifest.components.node;
  const serverEntry = input.manifest.components["t3-server"];
  if (!easytier || !nodeBin || !serverEntry) {
    throw new Error("Bundle manifest must contain node, t3-server, and easytier-core components.");
  }

  const serverEnv: Record<string, string | undefined> = {
    ...process.env,
    T3_MESH_BUNDLE_DIR: input.bundleDir,
    T3_MESH_BUNDLE_LOCK: input.manifest.defaults.lockCodexVersion ? "1" : "0",
    T3_MESH_EASYTIER_MODE: input.effectiveMode,
    ...(input.effectiveMode === "no_tun"
      ? { T3_MESH_SOCKS5_PROXY: `socks5://127.0.0.1:${input.config.socksPort}` }
      : {}),
  };

  return [
    {
      name: "easytier-core",
      command: NodePath.join(input.bundleDir, easytier.relativePath),
      args: [
        "--config-file",
        input.runtimeTomlPath,
        "--rpc-portal",
        `127.0.0.1:${input.config.rpcPort}`,
        "--rpc-portal-whitelist",
        "127.0.0.1,::1/128",
        "--disable-env-parsing",
      ],
    },
    {
      name: "t3-server",
      command: NodePath.join(input.bundleDir, nodeBin.relativePath),
      args: [
        NodePath.join(input.bundleDir, serverEntry.relativePath),
        "serve",
        "--host",
        input.effectiveMode === "no_tun" ? "127.0.0.1" : input.config.serverHost,
        "--port",
        String(input.config.serverPort),
        "--base-dir",
        input.baseDir,
        "--no-browser",
      ],
      env: serverEnv,
    },
  ];
}

export class MeshBundleSupervisor {
  private readonly children = new Map<string, NodeChildProcess.ChildProcess>();
  private stopping = false;
  private readonly specs: ReadonlyArray<SupervisedChildSpec>;

  constructor(specs: ReadonlyArray<SupervisedChildSpec>) {
    this.specs = specs;
  }

  start(): void {
    this.stopping = false;
    for (const spec of this.specs) {
      this.spawnOne(spec, 0);
    }
  }

  private spawnOne(spec: SupervisedChildSpec, attempt: number): void {
    if (this.stopping) return;
    const child = NodeChildProcess.spawn(spec.command, [...spec.args], {
      env: spec.env ? ({ ...process.env, ...spec.env } as NodeJS.ProcessEnv) : process.env,
      stdio: "inherit",
      windowsHide: true,
    });
    this.children.set(spec.name, child);
    child.once("exit", () => {
      this.children.delete(spec.name);
      if (this.stopping) return;
      const delayMs = Math.min(30_000, 1_000 * 2 ** Math.min(attempt, 5));
      setTimeout(() => this.spawnOne(spec, attempt + 1), delayMs);
    });
  }

  stop(): void {
    this.stopping = true;
    for (const child of this.children.values()) {
      child.kill("SIGTERM");
    }
    this.children.clear();
  }
}
