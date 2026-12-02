import { getNativeHost } from "./platform/nativeHost";

export function isLocalEnvironmentDisabled(): boolean {
  return (
    (typeof window !== "undefined" &&
      window.desktopBridge?.getLocalEnvironmentEnabled() === false) ||
    getNativeHost().info.hostKind === "android-shell" ||
    getNativeHost().info.hostKind === "ios-shell"
  );
}
