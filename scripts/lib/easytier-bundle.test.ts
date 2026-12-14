import { describe, expect, it } from "vite-plus/test";
import { verifyBundleAsset } from "./mesh-bundle.ts";
import JSZip from "jszip";
import { easyTierAsset, extractEasyTier } from "./easytier-bundle.ts";

describe("EasyTier release assets", () => {
  it("selects native archives and rejects unsupported targets and corrupt downloads", () => {
    expect(easyTierAsset("win32-arm64").name).toContain("windows-arm64");
    expect(easyTierAsset("linux-arm64").name).toContain("linux-aarch64");
    expect(() => easyTierAsset("linux-ia32")).toThrow(/Unsupported/);
    expect(() => verifyBundleAsset(Buffer.from("bad"), easyTierAsset("darwin-x64"))).toThrow(
      /SHA-256/,
    );
  });

  it("only extracts runtime files and rejects incomplete archives", async () => {
    const zip = new JSZip();
    zip.file("release/easytier-core", "core");
    zip.file("release/easytier-web", "web");
    await expect(
      extractEasyTier(await zip.generateAsync({ type: "nodebuffer" }), false),
    ).rejects.toThrow(/easytier-cli/);
    zip.file("release/easytier-cli", "cli");
    const files = await extractEasyTier(await zip.generateAsync({ type: "nodebuffer" }), false);
    expect(Object.keys(files).sort()).toEqual(["easytier-cli", "easytier-core"]);
  });
});
