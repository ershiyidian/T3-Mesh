import {
  createBrowserNativeHost,
  detectBrowserPlatform,
  type NativeHostBridge,
  type NativeHostCapability,
  type NativeHostDeviceStatus,
  type NativeHostInfo,
  type NativeHostMeshBootstrap,
  type NativeHostPlatform,
  type NativeHostTermuxStatus,
} from "@t3tools/client-runtime/platform";

/**
 * Raw synchronous/JSON bridge injected by `apps/android-shell` via WebView `@JavascriptInterface`.
 * Web UI code must never access this global directly; always consume `getNativeHost()`.
 */
export interface T3AndroidRawBridge {
  getHostInfoJson(): string;
  openExternal(url: string): boolean;
  readClipboard(): string | null;
  writeClipboard(text: string): boolean;
  notify(title: string, body: string, tag: string): boolean;
  getDeviceStatusJson(): string | null;
  getTermuxStatusJson(): string | null;
  getMeshBootstrapConfigJson(): string | null;
  consumeMeshPairingBootstrap?(): boolean;
}

declare global {
  interface Window {
    __T3_ANDROID_BRIDGE__?: T3AndroidRawBridge;
  }
}

function parseJson<T>(raw: string | null | undefined): T | null {
  if (!raw) return null;
  try {
    return JSON.parse(raw) as T;
  } catch {
    return null;
  }
}

export function createAndroidShellNativeHost(raw: T3AndroidRawBridge): NativeHostBridge {
  const parsedInfo = parseJson<Partial<NativeHostInfo>>(raw.getHostInfoJson());
  const capabilities: ReadonlyArray<NativeHostCapability> = parsedInfo?.capabilities ?? [
    "shell.openExternal",
    "clipboard.read",
    "clipboard.write",
    "device.status",
    "device.notify",
    "mesh.bootstrap",
  ];
  const info: NativeHostInfo = {
    hostKind: "android-shell",
    platform: "android",
    ...(parsedInfo?.model ? { model: parsedInfo.model } : {}),
    ...(parsedInfo?.osVersion ? { osVersion: parsedInfo.osVersion } : {}),
    ...(parsedInfo?.appVersion ? { appVersion: parsedInfo.appVersion } : {}),
    ...(parsedInfo?.deviceId ? { deviceId: parsedInfo.deviceId } : {}),
    ...(parsedInfo?.deviceLabel ? { deviceLabel: parsedInfo.deviceLabel } : {}),
    capabilities,
  };

  return {
    info,
    hasCapability: (capability) => info.capabilities.includes(capability),
    openExternal: async (url) => Boolean(raw.openExternal(url)),
    pickFolder: async () => null,
    readClipboard: async () => raw.readClipboard() ?? null,
    writeClipboard: async (text) => Boolean(raw.writeClipboard(text)),
    notify: async ({ title, body, tag }) => Boolean(raw.notify(title, body, tag ?? "")),
    getDeviceStatus: async () => parseJson<NativeHostDeviceStatus>(raw.getDeviceStatusJson()),
    getTermuxStatus: async () => parseJson<NativeHostTermuxStatus>(raw.getTermuxStatusJson()),
    getMeshBootstrapConfig: async () =>
      parseJson<NativeHostMeshBootstrap>(raw.getMeshBootstrapConfigJson()),
    consumeMeshPairingBootstrap: async () => Boolean(raw.consumeMeshPairingBootstrap?.()),
  };
}

export function createElectronNativeHost(): NativeHostBridge {
  const browser = createBrowserNativeHost();
  const desktop = typeof window !== "undefined" ? window.desktopBridge : undefined;
  const capabilities: NativeHostCapability[] = [
    "shell.openExternal",
    "shell.pickFolder",
    "clipboard.read",
    "clipboard.write",
    "device.notify",
  ];
  const platform: NativeHostPlatform = detectBrowserPlatform();
  const info: NativeHostInfo = {
    hostKind: "electron",
    platform,
    capabilities,
  };
  return {
    ...browser,
    info,
    hasCapability: (capability) => info.capabilities.includes(capability),
    openExternal: async (url) => {
      if (desktop?.openExternal) {
        return desktop.openExternal(url);
      }
      return browser.openExternal(url);
    },
    pickFolder: async (options) => {
      if (desktop?.pickFolder) {
        return desktop.pickFolder(options);
      }
      return null;
    },
  };
}

let cachedNativeHost: NativeHostBridge | null = null;

export function getNativeHost(): NativeHostBridge {
  if (cachedNativeHost) return cachedNativeHost;
  if (typeof window !== "undefined" && window.__T3_ANDROID_BRIDGE__) {
    cachedNativeHost = createAndroidShellNativeHost(window.__T3_ANDROID_BRIDGE__);
    return cachedNativeHost;
  }
  if (typeof window !== "undefined" && window.desktopBridge) {
    cachedNativeHost = createElectronNativeHost();
    return cachedNativeHost;
  }
  cachedNativeHost = createBrowserNativeHost();
  return cachedNativeHost;
}

export function resetNativeHostForTests(): void {
  cachedNativeHost = null;
}
