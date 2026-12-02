export type NativeHostKind = "electron" | "android-shell" | "ios-shell" | "browser";

export type NativeHostPlatform = "windows" | "macos" | "linux" | "android" | "ios" | "web";

export type NativeHostCapability =
  | "shell.openExternal"
  | "shell.pickFolder"
  | "clipboard.read"
  | "clipboard.write"
  | "device.status"
  | "device.notify"
  | "device.termux"
  | "mesh.bootstrap";

export interface NativeHostInfo {
  readonly hostKind: NativeHostKind;
  readonly platform: NativeHostPlatform;
  readonly model?: string;
  readonly osVersion?: string;
  readonly appVersion?: string;
  readonly deviceId?: string;
  readonly deviceLabel?: string;
  readonly capabilities: ReadonlyArray<NativeHostCapability>;
}

export interface NativeHostDeviceStatus {
  readonly batteryPercent: number | null;
  readonly isCharging: boolean | null;
  readonly networkType: "wifi" | "cellular" | "ethernet" | "offline" | "unknown";
  readonly memoryAvailableMb: number | null;
  readonly memoryTotalMb: number | null;
  readonly screenAwake: boolean;
  readonly timestamp: number;
}

export interface NativeHostTermuxStatus {
  readonly installed: boolean;
  readonly daemonReachable: boolean;
  readonly localServerUrl: string | null;
  readonly codexAvailable: boolean;
}

export interface NativeHostMeshBootstrap {
  readonly gatewayUrl: string;
  readonly environmentId?: string;
  readonly label?: string;
  readonly pairingUrl?: string;
  readonly pairingCode?: string;
  readonly deviceId?: string;
}

export interface NativeHostBridge {
  readonly info: NativeHostInfo;
  hasCapability(capability: NativeHostCapability): boolean;
  openExternal(url: string): Promise<boolean>;
  pickFolder(options?: { readonly initialPath?: string }): Promise<string | null>;
  readClipboard(): Promise<string | null>;
  writeClipboard(text: string): Promise<boolean>;
  notify(input: {
    readonly title: string;
    readonly body: string;
    readonly tag?: string;
  }): Promise<boolean>;
  getDeviceStatus(): Promise<NativeHostDeviceStatus | null>;
  getTermuxStatus(): Promise<NativeHostTermuxStatus | null>;
  getMeshBootstrapConfig(): Promise<NativeHostMeshBootstrap | null>;
  consumeMeshPairingBootstrap(): Promise<boolean>;
}

export function createBrowserNativeHost(options?: {
  readonly platform?: NativeHostPlatform;
  readonly userAgent?: string;
}): NativeHostBridge {
  const platform = options?.platform ?? detectBrowserPlatform(options?.userAgent);
  const capabilities: NativeHostCapability[] = ["shell.openExternal"];
  if (typeof navigator !== "undefined" && navigator.clipboard) {
    capabilities.push("clipboard.read", "clipboard.write");
  }
  if (typeof Notification !== "undefined") {
    capabilities.push("device.notify");
  }

  const info: NativeHostInfo = {
    hostKind: "browser",
    platform,
    capabilities,
  };

  return {
    info,
    hasCapability: (capability) => info.capabilities.includes(capability),
    openExternal: async (url) => {
      if (typeof window === "undefined") return false;
      window.open(url, "_blank", "noopener,noreferrer");
      return true;
    },
    pickFolder: async () => null,
    readClipboard: async () => {
      if (typeof navigator === "undefined" || !navigator.clipboard?.readText) return null;
      try {
        return await navigator.clipboard.readText();
      } catch {
        return null;
      }
    },
    writeClipboard: async (text) => {
      if (typeof navigator === "undefined" || !navigator.clipboard?.writeText) return false;
      try {
        await navigator.clipboard.writeText(text);
        return true;
      } catch {
        return false;
      }
    },
    notify: async ({ title, body, tag }) => {
      if (typeof Notification === "undefined") return false;
      if (Notification.permission !== "granted") return false;
      new Notification(title, { body, ...(tag ? { tag } : {}) });
      return true;
    },
    getDeviceStatus: async () => null,
    getTermuxStatus: async () => null,
    getMeshBootstrapConfig: async () => null,
    consumeMeshPairingBootstrap: async () => false,
  };
}

export function detectBrowserPlatform(userAgent?: string): NativeHostPlatform {
  const ua = (
    userAgent ?? (typeof navigator !== "undefined" ? navigator.userAgent : "")
  ).toLowerCase();
  if (ua.includes("android")) return "android";
  if (ua.includes("iphone") || ua.includes("ipad") || ua.includes("ipod")) return "ios";
  if (ua.includes("windows")) return "windows";
  if (ua.includes("mac os") || ua.includes("macintosh")) return "macos";
  if (ua.includes("linux")) return "linux";
  return "web";
}
