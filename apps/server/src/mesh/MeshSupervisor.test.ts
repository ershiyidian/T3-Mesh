// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { EnvironmentId } from "@t3tools/contracts";
import { afterEach, describe, expect, it } from "vite-plus/test";
import { assembleMeshBundle } from "../../../../scripts/lib/mesh-bundle.ts";
import {
  buildSupervisorLaunchSpecs,
  isCodexAutoUpdateLocked,
  planRollingUpgrade,
  renderEasyTierRuntimeToml,
  resolveBundlePinnedCodex,
  resolveEffectiveEasyTierMode,
} from "./MeshSupervisor.ts";

const tempDirs: Array<string> = [];
afterEach(async () => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    await NodeFSP.rm(dir, { recursive: true, force: true });
  }
});

describe("MeshSupervisor", () => {
  it("selects userspace no_tun mode on non-root Linux nodes like guest@G20", () => {
    expect(resolveEffectiveEasyTierMode("auto", { platform: "linux", uid: 1001 })).toBe("no_tun");
    expect(resolveEffectiveEasyTierMode("auto", { platform: "linux", uid: 0 })).toBe("tun");
    expect(resolveEffectiveEasyTierMode("no_tun", { platform: "linux", uid: 0 })).toBe("no_tun");
  });

  it("renders EasyTier TOML with no_tun, smoltcp, SOCKS5, port_forward, and dual TCP+UDP peers", () => {
    const toml = renderEasyTierRuntimeToml(
      {
        clusterId: "cluster-1",
        networkName: "shu-zqc-net",
        networkSecretEnv: "T3_MESH_SECRET",
        ipv4: "10.144.144.2/24",
        hostname: "campus-s2",
        peers: ["udp://139.196.215.153:11010"],
        mode: "auto",
        socksPort: 36897,
        rpcPort: 15888,
        serverHost: "10.144.144.2",
        serverPort: 58182,
        portForwards: [{ proto: "tcp", bindAddr: "0.0.0.0:58182", dstAddr: "127.0.0.1:58182" }],
      },
      "no_tun",
      "secret-value",
    );
    expect(toml).toContain('no_tun = true');
    expect(toml).toContain('use_smoltcp = true');
    expect(toml).toContain('socks5_proxy = "socks5://127.0.0.1:36897"');
    expect(toml).toContain('uri = "udp://139.196.215.153:11010"');
    expect(toml).toContain('uri = "tcp://139.196.215.153:11010"');
    expect(toml).toContain('[[port_forward]]');
  });

  it("resolves bundle-pinned Codex and locks autonomous updates", async () => {
    const root = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-sup-test-"));
    tempDirs.push(root);
    const src = NodePath.join(root, "src");
    const bundle = NodePath.join(root, "bundle");
    await NodeFSP.mkdir(src, { recursive: true });
    for (const f of ["node", "bin.mjs", "codex", "easytier-core"]) {
      await NodeFSP.writeFile(NodePath.join(src, f), `bin:${f}`);
    }
    const manifest = await assembleMeshBundle({
      outputDir: bundle,
      bundleVersion: "0.2.0-mesh.1",
      platform: "linux",
      arch: "x64",
      components: [
        { name: "node", version: "22.14.0", sourcePath: NodePath.join(src, "node"), relativePath: "runtime/node" },
        { name: "t3-server", version: "0.2.0", sourcePath: NodePath.join(src, "bin.mjs"), relativePath: "server/bin.mjs" },
        { name: "codex", version: "0.166.0", sourcePath: NodePath.join(src, "codex"), relativePath: "components/codex/codex" },
        { name: "easytier-core", version: "2.7.0", sourcePath: NodePath.join(src, "easytier-core"), relativePath: "components/easytier/easytier-core" },
      ],
    });

    const pinned = await resolveBundlePinnedCodex(bundle);
    expect(pinned?.version).toBe("0.166.0");
    expect(pinned?.bundleVersion).toBe("0.2.0-mesh.1");
    expect(isCodexAutoUpdateLocked({}, manifest)).toBe(true);
    expect(isCodexAutoUpdateLocked({ T3_ALLOW_UNPINNED_CODEX_UPDATES: "1" }, manifest)).toBe(false);

    const specs = buildSupervisorLaunchSpecs({
      bundleDir: bundle,
      manifest,
      config: {
        clusterId: "cluster-1",
        networkName: "shu-zqc-net",
        networkSecretEnv: "T3_MESH_SECRET",
        ipv4: "10.144.144.2/24",
        hostname: "campus-s2",
        peers: ["tcp://139.196.215.153:11010"],
        mode: "no_tun",
        socksPort: 36897,
        rpcPort: 15888,
        serverHost: "10.144.144.2",
        serverPort: 58182,
        portForwards: [],
      },
      effectiveMode: "no_tun",
      runtimeTomlPath: "/tmp/runtime.toml",
      baseDir: "/home/guest/.t3-mesh",
    });
    expect(specs).toHaveLength(2);
    expect(specs[1]?.env?.T3_MESH_SOCKS5_PROXY).toBe("socks5://127.0.0.1:36897");
    expect(specs[1]?.env?.T3_MESH_BUNDLE_LOCK).toBe("1");
  });

  it("orders rolling upgrades edges -> gateway -> hub and skips offline/already-updated nodes", () => {
    const plan = planRollingUpgrade({
      targetBundleVersion: "0.2.0-mesh.2",
      manifestUrl: "http://10.144.144.254:58182/api/mesh/bundle/manifest",
      nodes: [
        { environmentId: EnvironmentId.make("hub"), label: "hub-aliyun", online: true, role: "hub", currentBundleVersion: "0.2.0-mesh.1" },
        { environmentId: EnvironmentId.make("gw"), label: "home-gateway", online: true, role: "gateway", currentBundleVersion: "0.2.0-mesh.1" },
        { environmentId: EnvironmentId.make("s2"), label: "campus-s2", online: true, role: "edge", currentBundleVersion: "0.2.0-mesh.1" },
        { environmentId: EnvironmentId.make("s1"), label: "campus-s1", online: true, role: "edge", currentBundleVersion: "0.2.0-mesh.2" },
        { environmentId: EnvironmentId.make("off"), label: "laptop", online: false, role: "edge", currentBundleVersion: "0.2.0-mesh.1" },
      ],
    });
    expect(plan.maxUnavailable).toBe(1);
    expect(plan.skippedOffline).toEqual(["off"]);
    expect(plan.stages.map((s) => `${s.order}:${s.label}:${s.role}`)).toEqual([
      "1:campus-s2:edge",
      "2:home-gateway:gateway",
      "3:hub-aliyun:hub",
    ]);
  });
});
