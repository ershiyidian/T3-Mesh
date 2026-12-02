import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import { isLocalEnvironmentDisabled } from "./localEnvironment";
import { resetNativeHostForTests } from "./platform/nativeHost";

describe("isLocalEnvironmentDisabled", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    resetNativeHostForTests();
  });

  it("returns true when running inside the Android native WebView shell", () => {
    vi.stubGlobal("window", {
      __T3_ANDROID_BRIDGE__: {
        getHostInfoJson: () => JSON.stringify({ hostKind: "android-shell", platform: "android" }),
        openExternal: () => true,
        readClipboard: () => null,
        writeClipboard: () => true,
        notify: () => true,
        getDeviceStatusJson: () => null,
        getTermuxStatusJson: () => null,
        getMeshBootstrapConfigJson: () => null,
        consumeMeshPairingBootstrap: () => false,
      },
    });
    resetNativeHostForTests();

    expect(isLocalEnvironmentDisabled()).toBe(true);
  });

  it("returns false in a standard browser without desktopBridge override", () => {
    vi.stubGlobal("window", {});
    resetNativeHostForTests();
    expect(isLocalEnvironmentDisabled()).toBe(false);
  });
});
