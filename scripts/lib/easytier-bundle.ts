import { FetchHttpClient, HttpClient } from "effect/http";
import * as Effect from "effect/Effect";
import { readBundleAsset, stageBundleFiles } from "./mesh-bundle.ts";
import JSZip from "jszip";

const version = "v2.6.4";
const source = "https://github.com/EasyTier/EasyTier";
type Asset = { readonly name: string; readonly sha256: string };
const assets: Readonly<Record<string, Asset>> = {
  "win32-x64": {
    name: "easytier-windows-x86_64-v2.6.4.zip",
    sha256: "27af91e270e554709b048bd32327fefd2dfce5062ae1e8701af7550c6f525f84",
  },
  "win32-arm64": {
    name: "easytier-windows-arm64-v2.6.4.zip",
    sha256: "37023f8a3451c9234b17ee2089a03dc344ce90d803b5b359cb6c46682b0549b4",
  },
  "darwin-x64": {
    name: "easytier-macos-x86_64-v2.6.4.zip",
    sha256: "89fc28a6e6995259d76ce3f11775220e8a21c760e94df91a6a9db30a69b6982e",
  },
  "darwin-arm64": {
    name: "easytier-macos-aarch64-v2.6.4.zip",
    sha256: "4be1882d1aa36d31c1d6ba0596f2cf8a097e371f8da124212324b2e0f8df7e4b",
  },
  "linux-x64": {
    name: "easytier-linux-x86_64-v2.6.4.zip",
    sha256: "61b659eaedba658fa66fe47d17e1426cdd77e5d02fa15fed447bb4357c09dfd6",
  },
  "linux-arm64": {
    name: "easytier-linux-aarch64-v2.6.4.zip",
    sha256: "f533ec25a7ea714e09f645615012200278058525795cc3bb690ff011aec1a70f",
  },
};

export function easyTierAsset(platformKey: string) {
  const asset = Object.hasOwn(assets, platformKey) ? assets[platformKey] : undefined;
  if (!asset) throw new Error(`Unsupported EasyTier target ${platformKey}`);
  return asset;
}

async function download(url: string) {
  const data = await Effect.runPromise(
    HttpClient.get(url).pipe(
      Effect.flatMap((response) => response.arrayBuffer),
      Effect.timeout("3 minutes"),
      Effect.provide(FetchHttpClient.layer),
    ),
  );
  return Buffer.from(data);
}

export async function extractEasyTier(data: Buffer, windows: boolean) {
  const zip = await JSZip.loadAsync(data);
  const files: Record<string, Buffer> = {};
  const required = windows
    ? ["easytier-core.exe", "easytier-cli.exe", "wintun.dll", "Packet.dll", "WinDivert64.sys"]
    : ["easytier-core", "easytier-cli"];
  for (const name of required) {
    const matches = Object.values(zip.files).filter(
      (entry) => !entry.dir && entry.name.split("/").at(-1) === name,
    );
    if (matches.length !== 1 || !matches[0])
      throw new Error(`Expected exactly one ${name} in EasyTier archive`);
    files[name] = await matches[0].async("nodebuffer");
  }
  return files;
}

export async function prepareEasyTier(repoRoot: string, platformKey: string): Promise<string> {
  const asset = easyTierAsset(platformKey);

  const [archive, license] = await Promise.all([
    readBundleAsset(repoRoot, asset, () =>
      download(`${source}/releases/download/${version}/${asset.name}`),
    ),
    readBundleAsset(
      repoRoot,
      {
        name: `LICENSE-${version}`,
        sha256: "e3a994d82e644b03a792a930f574002658412f62407f5fee083f2555c5f23118",
      },
      () => download(`https://raw.githubusercontent.com/EasyTier/EasyTier/${version}/LICENSE`),
    ),
  ]);
  const files = await extractEasyTier(archive, platformKey.startsWith("win32-"));

  files["LICENSE"] = license;
  files["SOURCE.txt"] = Buffer.from(
    `EasyTier ${version}\n${source}/tree/${version}\n${asset.name} SHA-256 ${asset.sha256}\n`,
  );
  return stageBundleFiles(repoRoot, platformKey, "easytier", files);
}
