import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import {
  createAndroidShellNativeHost,
  createAndroidShellSettings,
  getNativeHost,
  resetNativeHostForTests,
  syncAndroidMeshThreadAliases,
  type T3AndroidRawBridge,
} from "./nativeHost";

function makeRawAndroidBridge(overrides?: Partial<T3AndroidRawBridge>): T3AndroidRawBridge {
  return {
    getHostInfoJson: () =>
      JSON.stringify({
        model: "24018RPACC",
        osVersion: "16",
        appVersion: "0.1.10",
        deviceId: "xiaomi-pad-6s-pro",
        deviceLabel: "Xiaomi Pad 6S Pro",
        capabilities: [
          "shell.openExternal",
          "clipboard.read",
          "clipboard.write",
          "device.status",
          "device.notify",
          "device.termux",
          "mesh.bootstrap",
        ],
      }),
    openExternal: vi.fn(() => true),
    readClipboard: vi.fn(() => "hello-mesh"),
    writeClipboard: vi.fn(() => true),
    notify: vi.fn(() => true),
    getDeviceStatusJson: () =>
      JSON.stringify({
        batteryPercent: 88,
        isCharging: true,
        networkType: "wifi",
        memoryAvailableMb: 6144,
        memoryTotalMb: 12288,
        screenAwake: true,
        timestamp: 1796142000000,
      }),
    getTermuxStatusJson: () =>
      JSON.stringify({
        installed: false,
        daemonReachable: false,
        localServerUrl: null,
        codexAvailable: false,
      }),
    getMeshBootstrapConfigJson: () =>
      JSON.stringify({
        gatewayUrl: "https://t3.example.com",
        environmentId: "env-1",
        deviceId: "xiaomi-pad-6s-pro",
      }),
    getEdgeServiceStatusJson: () =>
      JSON.stringify({
        enabled: true,
        running: true,
        gatewayUrl: "https://t3.example.com",
        preferRemoteWebUi: false,
      }),
    setEdgeServiceEnabled: vi.fn(),
    getGatewayPoolJson: () =>
      JSON.stringify([{ label: "Gateway A", baseUrl: "https://t3.example.com" }]),
    getPushChannelStatusJson: () =>
      JSON.stringify({ registered: true, endpoint: "https://push.example.com" }),
    requestIgnoreBatteryOptimizations: vi.fn(() => true),
    setPreferRemoteWebUi: vi.fn(),
    registerUnifiedPush: vi.fn(() => true),
    syncMeshThreadAliasesJson: vi.fn(() => true),
    getMeshThreadAliasesJson: vi.fn(() =>
      JSON.stringify({ clusterId: "cluster-1", threadAliases: [] }),
    ),
    ...overrides,
  };
}

describe("web nativeHost adapter", () => {
  afterEach(() => {
    resetNativeHostForTests();
    vi.unstubAllGlobals();
    if (typeof window !== "undefined") {
      delete window.__T3_ANDROID_BRIDGE__;
    }
  });

  it("adapts Android WebView bridge to unified NativeHostBridge", async () => {
    const raw = makeRawAndroidBridge();
    const host = createAndroidShellNativeHost(raw);
    expect(host.info.hostKind).toBe("android-shell");
    expect(host.info.platform).toBe("android");
    expect(host.info.deviceId).toBe("xiaomi-pad-6s-pro");
    expect(host.hasCapability("device.status")).toBe(true);
    expect(host.hasCapability("device.termux")).toBe(true);
    expect(await host.openExternal("https://example.com")).toBe(true);
    expect(await host.readClipboard()).toBe("hello-mesh");
    expect(await host.writeClipboard("test")).toBe(true);
    expect(await host.notify({ title: "T3", body: "Ready" })).toBe(true);
    const status = await host.getDeviceStatus();
    expect(status?.batteryPercent).toBe(88);
    expect(status?.networkType).toBe("wifi");
    const termux = await host.getTermuxStatus();
    expect(termux?.installed).toBe(false);
    const boot = await host.getMeshBootstrapConfig();
    expect(boot?.deviceId).toBe("xiaomi-pad-6s-pro");
  });

  it("falls back to browser host when no native bridge is injected", () => {
    const host = getNativeHost();
    expect(host.info.hostKind).toBe("browser");
  });

  it("exposes Android background-service controls through the host adapter", () => {
    const raw = makeRawAndroidBridge();
    const settings = createAndroidShellSettings(raw);
    expect(settings?.getEdgeServiceStatus()?.running).toBe(true);
    expect(settings?.getGatewayPool()).toHaveLength(1);
    expect(settings?.getPushChannelStatus()?.registered).toBe(true);
    expect(settings?.requestIgnoreBatteryOptimizations()).toBe(true);
    expect(settings?.registerUnifiedPush()).toBe(true);
    settings?.setEdgeServiceEnabled(false);
    expect(raw.setEdgeServiceEnabled).toHaveBeenCalledWith(false);
    const aliasPayload = JSON.stringify({ clusterId: "cluster-1", threadAliases: [] });
    expect(settings?.syncMeshThreadAliasesJson(aliasPayload)).toBe(true);
    expect(raw.syncMeshThreadAliasesJson).toHaveBeenCalledWith(aliasPayload);
    expect(settings?.getMeshThreadAliasesJson()).toBe(aliasPayload);
    vi.stubGlobal("window", { __T3_ANDROID_BRIDGE__: raw });
    expect(syncAndroidMeshThreadAliases(aliasPayload)).toBe(true);
  });
});
