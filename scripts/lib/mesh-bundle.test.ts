// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { afterEach, describe, expect, it } from "vite-plus/test";
import {
  assembleMeshBundle,
  ensureDualProtocolPeers,
  verifyMeshBundle,
} from "./mesh-bundle.ts";

const tempDirs: Array<string> = [];
afterEach(async () => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    await NodeFSP.rm(dir, { recursive: true, force: true });
  }
});

describe("mesh-bundle", () => {
  it("expands single-protocol relay peers into dual TCP+UDP pairs without duplicates", () => {
    expect(
      ensureDualProtocolPeers([
        "udp://139.196.215.153:11010",
        "tcp://139.196.215.153:11010",
        "tcp://225284.xyz:11010",
      ]),
    ).toEqual([
      "udp://139.196.215.153:11010",
      "tcp://139.196.215.153:11010",
      "tcp://225284.xyz:11010",
      "udp://225284.xyz:11010",
    ]);
  });

  it("assembles a version-locked bundle and detects tampered binaries via SHA-256", async () => {
    const root = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-bundle-test-"));
    tempDirs.push(root);
    const srcDir = NodePath.join(root, "src");
    const outDir = NodePath.join(root, "out");
    await NodeFSP.mkdir(srcDir, { recursive: true });

    const files = {
      node: NodePath.join(srcDir, "node"),
      server: NodePath.join(srcDir, "bin.mjs"),
      codex: NodePath.join(srcDir, "codex"),
      easytier: NodePath.join(srcDir, "easytier-core"),
    };
    await NodeFSP.writeFile(files.node, "fake-node-binary");
    await NodeFSP.writeFile(files.server, "console.log('t3');");
    await NodeFSP.writeFile(files.codex, "fake-codex-0.166.0");
    await NodeFSP.writeFile(files.easytier, "fake-easytier-2.7.0");

    const manifest = await assembleMeshBundle({
      outputDir: outDir,
      bundleVersion: "0.2.0-mesh.1",
      platform: "linux",
      arch: "x64",
      components: [
        { name: "node", version: "22.14.0", sourcePath: files.node, relativePath: "runtime/node" },
        { name: "t3-server", version: "0.2.0", sourcePath: files.server, relativePath: "server/bin.mjs" },
        { name: "codex", version: "0.166.0", sourcePath: files.codex, relativePath: "components/codex/codex" },
        { name: "easytier-core", version: "2.7.0", sourcePath: files.easytier, relativePath: "components/easytier/easytier-core" },
      ],
    });

    expect(manifest.defaults.lockCodexVersion).toBe(true);
    const ok = await verifyMeshBundle(outDir);
    expect(ok.ok).toBe(true);
    expect(ok.failures).toEqual([]);

    await NodeFSP.writeFile(NodePath.join(outDir, "components/codex/codex"), "fake-codex-0.166.9");
    const tampered = await verifyMeshBundle(outDir);
    expect(tampered.ok).toBe(false);
    expect(tampered.failures[0]?.reason).toBe("sha256_mismatch");
    expect(tampered.failures[0]?.component).toBe("codex");
  });
});
