import { describe, expect, it } from "vite-plus/test";
import { createBrowserNativeHost, detectBrowserPlatform } from "./NativeHost.ts";

describe("NativeHost", () => {
  it("detects platform from user agent cleanly", () => {
    expect(detectBrowserPlatform("Mozilla/5.0 (Linux; Android 16; 24018RPACC)")).toBe("android");
    expect(detectBrowserPlatform("Mozilla/5.0 (Windows NT 10.0; Win64; x64)")).toBe("windows");
    expect(detectBrowserPlatform("Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0)")).toBe("macos");
    expect(detectBrowserPlatform("Mozilla/5.0 (X11; Linux x86_64)")).toBe("linux");
    expect(detectBrowserPlatform("")).toBe("web");
  });

  it("creates a safe browser fallback host", async () => {
    const host = createBrowserNativeHost({ platform: "web" });
    expect(host.info.hostKind).toBe("browser");
    expect(host.hasCapability("shell.openExternal")).toBe(true);
    expect(host.hasCapability("device.termux")).toBe(false);
    expect(await host.pickFolder()).toBeNull();
    expect(await host.getDeviceStatus()).toBeNull();
    expect(await host.getTermuxStatus()).toBeNull();
    expect(await host.getMeshBootstrapConfig()).toBeNull();
  });
});
