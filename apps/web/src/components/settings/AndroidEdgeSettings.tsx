import { useState } from "react";
import { T, useGT } from "gt-react";
import { getAndroidShellSettings } from "~/platform/nativeHost";
import { Button } from "../ui/button";
import { Switch } from "../ui/switch";
import { SettingsRow, SettingsSection } from "./settingsLayout";

export function AndroidEdgeSettings() {
  const gt = useGT();
  const host = getAndroidShellSettings();
  const [status, setStatus] = useState(() => host?.getEdgeServiceStatus() ?? null);
  const [pushStatus, setPushStatus] = useState(() => host?.getPushChannelStatus() ?? null);
  if (!host) return null;
  const gateways = host.getGatewayPool();
  const refresh = () => {
    setStatus(host.getEdgeServiceStatus());
    setPushStatus(host.getPushChannelStatus());
  };
  const enabled = status?.enabled === true;
  const remoteUi = status?.preferRemoteWebUi === true;
  return (
    <SettingsSection id="android-edge" title={gt("Android edge service")}>
      <SettingsRow
        title={gt("Background connection")}
        description={status?.running === true ? gt("Running and receiving device commands.") : gt("Stopped")}
        control={<Switch checked={enabled} aria-label={gt("Enable Android background connection")} onCheckedChange={(checked) => { host.setEdgeServiceEnabled(checked); refresh(); }} />}
      />
      <SettingsRow
        title={gt("Push channel")}
        description={pushStatus?.endpoint ? String(pushStatus.endpoint) : gt("No UnifiedPush endpoint registered.")}
        control={<Button size="sm" variant="outline" onClick={() => { host.registerUnifiedPush(); refresh(); }}><T>Register again</T></Button>}
      />
      <SettingsRow
        title={gt("Gateway pool")}
        description={[
          typeof status?.gatewayUrl === "string" ? `${gt("Current")} ${status.gatewayUrl}` : null,
          gateways.map((gateway) => (gateway && typeof gateway === "object" && "label" in gateway ? String(gateway.label) : "")).filter(Boolean).join(" · ") || gt("No backup gateways configured."),
        ].filter(Boolean).join(" · ")}
        control={<Button size="sm" variant="outline" onClick={refresh}><T>Refresh</T></Button>}
      />
      <SettingsRow
        title={gt("Battery optimization")}
        description={gt("Allow T3 Mesh to maintain the background connection while the screen is off.")}
        control={<Button size="sm" variant="outline" onClick={() => host.requestIgnoreBatteryOptimizations()}><T>Open settings</T></Button>}
      />
      <SettingsRow
        title={gt("Prefer the gateway's web interface")}
        description={gt("Load the current gateway interface when reachable, with the bundled interface as a fallback.")}
        control={<Switch checked={remoteUi} aria-label={gt("Prefer remote web interface")} onCheckedChange={(checked) => { host.setPreferRemoteWebUi(checked); setStatus(host.getEdgeServiceStatus()); }} />}
      />
    </SettingsSection>
  );
}
