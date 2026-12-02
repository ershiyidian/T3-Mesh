import { useAtomValue } from "@effect/atom-react";
import type { EnvironmentId } from "@t3tools/contracts";
import { useEffect, useRef } from "react";

import { environmentCatalog } from "../connection/catalog";
import { connectPairing } from "../connection/onboarding";
import { getNativeHost } from "../platform/nativeHost";
import { useAtomCommand } from "../state/use-atom-command";

/**
 * Auto-bootstraps the initial Mesh entry-node connection when running inside a native mobile shell
 * (`android-shell` / `ios-shell`) that provides a one-time pairing bootstrap via `NativeHostBridge`.
 */
export function NativeShellBootstrapCoordinator() {
  const catalog = useAtomValue(environmentCatalog.catalogValueAtom);
  const runConnectPairing = useAtomCommand(connectPairing, { reportFailure: false });
  const attemptedRef = useRef(false);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- one-shot native-shell bootstrap pairing once catalog loads empty
  useEffect(() => {
    if (attemptedRef.current) return;
    const host = getNativeHost();
    if (host.info.hostKind !== "android-shell" && host.info.hostKind !== "ios-shell") {
      attemptedRef.current = true;
      return;
    }
    if (!catalog.isReady) return;
    if (catalog.entries.size > 0) {
      attemptedRef.current = true;
      return;
    }
    attemptedRef.current = true;

    void (async () => {
      const bootstrap = await host.getMeshBootstrapConfig();
      if (!bootstrap) return;
      const pairingUrl = bootstrap.pairingUrl?.trim();
      const pairingCode = bootstrap.pairingCode?.trim();
      const gatewayUrl = bootstrap.gatewayUrl?.trim();
      if (!pairingUrl && (!gatewayUrl || !pairingCode)) {
        return;
      }
      const result = await runConnectPairing({
        ...(pairingUrl ? { pairingUrl } : {}),
        ...(!pairingUrl && gatewayUrl ? { host: gatewayUrl } : {}),
        ...(!pairingUrl && pairingCode ? { pairingCode } : {}),
        ...(bootstrap.environmentId
          ? { expectedEnvironmentId: bootstrap.environmentId as EnvironmentId }
          : {}),
      });
      if (result !== undefined) {
        await host.consumeMeshPairingBootstrap();
      }
    })().catch((error) => {
      console.warn("NativeShellBootstrapCoordinator pairing failed:", error);
    });
  }, [catalog.entries.size, catalog.isReady, runConnectPairing]);

  return null;
}
