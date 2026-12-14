// @effect-diagnostics nodeBuiltinImport:off
// @effect-diagnostics globalDate:off
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import type {
  MeshBundleComponent,
  MeshBundleComponentName,
  MeshBundleManifest,
  MeshEasyTierMode,
} from "@t3tools/contracts";

export const BUNDLE_MANIFEST_FILENAME = "bundle-manifest.json";

export interface BundleComponentInput {
  readonly name: MeshBundleComponentName;
  readonly version: string;
  readonly sourcePath: string;
  readonly relativePath: string;
}

export interface AssembleMeshBundleInput {
  readonly outputDir: string;
  readonly bundleVersion: string;
  readonly platform: "linux" | "darwin" | "win32";
  readonly arch: "x64" | "arm64";
  readonly components: ReadonlyArray<BundleComponentInput>;
  readonly easytierMode?: MeshEasyTierMode;
  readonly dualProtocolPeers?: boolean;
  readonly lockCodexVersion?: boolean;
}

export interface BundleVerificationFailure {
  readonly component: string;
  readonly reason: "missing" | "size_mismatch" | "sha256_mismatch" | "invalid_manifest";
  readonly detail: string;
}

export interface BundleVerificationResult {
  readonly ok: boolean;
  readonly manifest: MeshBundleManifest | null;
  readonly failures: ReadonlyArray<BundleVerificationFailure>;
}

export async function sha256File(filePath: string): Promise<{ sha256: string; bytes: number }> {
  const hash = NodeCrypto.createHash("sha256");
  let bytes = 0;
  await new Promise<void>((resolve, reject) => {
    const stream = NodeFS.createReadStream(filePath);
    stream.on("data", (chunk) => {
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      bytes += buf.length;
      hash.update(buf);
    });
    stream.on("error", reject);
    stream.on("end", () => resolve());
  });
  return { sha256: hash.digest("hex"), bytes };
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

export async function assembleMeshBundle(
  input: AssembleMeshBundleInput,
): Promise<MeshBundleManifest> {
  await NodeFSP.mkdir(input.outputDir, { recursive: true });
  const components = {} as Record<MeshBundleComponentName, MeshBundleComponent>;

  for (const item of input.components) {
    const normalizedRel = item.relativePath.replaceAll("\\", "/").replace(/^\/+/, "");
    if (normalizedRel.includes("..")) {
      throw new Error(`Invalid component relativePath '${item.relativePath}'.`);
    }
    const targetPath = NodePath.join(input.outputDir, normalizedRel);
    await NodeFSP.mkdir(NodePath.dirname(targetPath), { recursive: true });
    await NodeFSP.copyFile(item.sourcePath, targetPath);
    if (input.platform !== "win32") {
      await NodeFSP.chmod(targetPath, 0o755).catch(() => {});
    }
    const { sha256, bytes } = await sha256File(targetPath);
    components[item.name] = {
      name: item.name,
      version: item.version,
      relativePath: normalizedRel,
      sha256: sha256 as MeshBundleComponent["sha256"],
      bytes,
    };
  }

  const manifest: MeshBundleManifest = {
    layoutVersion: 1,
    bundleVersion: input.bundleVersion,
    platform: input.platform,
    arch: input.arch,
    createdAt: new Date().toISOString(),
    components,
    defaults: {
      easytierMode: input.easytierMode ?? "auto",
      dualProtocolPeers: input.dualProtocolPeers ?? true,
      lockCodexVersion: input.lockCodexVersion ?? true,
    },
  };

  const manifestPath = NodePath.join(input.outputDir, BUNDLE_MANIFEST_FILENAME);
  const tmpPath = `${manifestPath}.${NodeCrypto.randomUUID()}.tmp`;
  await NodeFSP.writeFile(tmpPath, JSON.stringify(manifest, null, 2) + "\n", "utf8");
  await NodeFSP.rename(tmpPath, manifestPath);
  return manifest;
}

export async function verifyMeshBundle(bundleDir: string): Promise<BundleVerificationResult> {
  const manifestPath = NodePath.join(bundleDir, BUNDLE_MANIFEST_FILENAME);
  let manifest: MeshBundleManifest;
  try {
    const raw = await NodeFSP.readFile(manifestPath, "utf8");
    const parsed = JSON.parse(raw) as MeshBundleManifest;
    if (
      !parsed ||
      parsed.layoutVersion !== 1 ||
      typeof parsed.bundleVersion !== "string" ||
      !parsed.components ||
      typeof parsed.components !== "object"
    ) {
      return {
        ok: false,
        manifest: null,
        failures: [
          {
            component: BUNDLE_MANIFEST_FILENAME,
            reason: "invalid_manifest",
            detail: "Manifest is missing required layoutVersion=1 or components map.",
          },
        ],
      };
    }
    manifest = parsed;
  } catch (error) {
    return {
      ok: false,
      manifest: null,
      failures: [
        {
          component: BUNDLE_MANIFEST_FILENAME,
          reason: "invalid_manifest",
          detail: error instanceof Error ? error.message : String(error),
        },
      ],
    };
  }

  const failures: Array<BundleVerificationFailure> = [];
  for (const [name, entry] of Object.entries(manifest.components)) {
    if (!entry) continue;
    const fullPath = NodePath.join(bundleDir, entry.relativePath);
    try {
      const { sha256, bytes } = await sha256File(fullPath);
      if (bytes !== entry.bytes) {
        failures.push({
          component: name,
          reason: "size_mismatch",
          detail: `Expected ${entry.bytes} bytes, got ${bytes} bytes.`,
        });
      } else if (sha256 !== entry.sha256) {
        failures.push({
          component: name,
          reason: "sha256_mismatch",
          detail: `Expected sha256 ${entry.sha256}, got ${sha256}.`,
        });
      }
    } catch {
      failures.push({
        component: name,
        reason: "missing",
        detail: `Component file not found at ${entry.relativePath}.`,
      });
    }
  }

  return { ok: failures.length === 0, manifest, failures };
}

type BundleAsset = { readonly name: string; readonly sha256: string };

export function verifyBundleAsset(data: Buffer, asset: BundleAsset) {
  if (NodeCrypto.createHash("sha256").update(data).digest("hex") !== asset.sha256)
    throw new Error(`SHA-256 mismatch for ${asset.name}`);
}

export async function readBundleAsset(
  repoRoot: string,
  asset: BundleAsset,
  download: () => Promise<Buffer>,
) {
  const cache = NodePath.join(repoRoot, ".t3", "bundle", "cache");
  await NodeFSP.mkdir(cache, { recursive: true });
  const file = NodePath.join(cache, asset.name);
  const cached = await NodeFSP.readFile(file).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== "ENOENT") throw error;
    return null;
  });
  const data = cached ?? (await download());
  verifyBundleAsset(data, asset);
  if (!cached) {
    const tmp = file + "." + NodeCrypto.randomUUID();
    await NodeFSP.writeFile(tmp, data);
    await NodeFSP.rename(tmp, file);
  }
  return data;
}

export async function stageBundleFiles(
  repoRoot: string,
  platformKey: string,
  component: string,
  files: Record<string, Buffer>,
) {
  const dir = NodePath.join(repoRoot, ".t3", "bundle", platformKey, component);
  await NodeFSP.mkdir(dir, { recursive: true });
  for (const entry of await NodeFSP.readdir(dir)) {
    if (!Object.hasOwn(files, entry))
      throw new Error(`Unexpected file in bundle directory: ${entry}`);
  }
  for (const [name, data] of Object.entries(files)) {
    const file = NodePath.join(dir, name);
    const tmp = NodePath.join(NodePath.dirname(dir), NodeCrypto.randomUUID());
    await NodeFSP.writeFile(tmp, data, { mode: name.startsWith(component + "-") ? 0o755 : 0o644 });
    await NodeFSP.rename(tmp, file);
  }
  return dir;
}
