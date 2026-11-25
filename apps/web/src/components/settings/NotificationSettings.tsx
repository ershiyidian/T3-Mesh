import { settlePromise } from "@t3tools/client-runtime/state/runtime";
import { useGT, useMessages } from "gt-react";
import { useState } from "react";

import {
  hasDesktopNotifications,
  hasNotificationSound,
  NOTIFICATION_MODE_LABELS,
  unlockNotificationAudio,
} from "../../threadNotifications";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { Button } from "../ui/button";
import { SettingsRow } from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";
import { useScopedSettings, useUpdateScopedSettings } from "./useScopedSettings";

export function NotificationSettings() {
  const searchableSetting = useSearchableSetting();
  const gt = useGT();
  const m = useMessages();
  const mode = useScopedSettings((settings) => settings.notificationMode);
  const updateSettings = useUpdateScopedSettings();
  const [permissionMessage, setPermissionMessage] = useState<string | null>(null);
  const [requesting, setRequesting] = useState(false);
  const [permission, setPermission] = useState(() =>
    typeof Notification === "undefined" ? "denied" : Notification.permission,
  );

  async function requestPermission() {
    if (typeof Notification === "undefined" || !window.isSecureContext) {
      setPermissionMessage(
        gt(
          "Notifications need a supported browser over HTTPS, or the desktop app. Sound only is still available.",
        ),
      );
      return false;
    }
    setRequesting(true);
    const result = await settlePromise(() => Notification.requestPermission());
    setRequesting(false);
    if (result._tag === "Failure") {
      setPermissionMessage(
        gt("Notifications are unavailable in this browser. Sound only is still available."),
      );
      return false;
    }
    setPermission(result.value);
    if (result.value !== "granted") {
      setPermissionMessage(
        gt(
          "Allow notifications in your browser or system settings, then choose this option again. Sound only is still available.",
        ),
      );
      return false;
    }
    setPermissionMessage(null);
    return true;
  }

  return (
    <SettingsRow
      {...searchableSetting("thread-notifications")}
      description={
        permissionMessage ??
        gt(
          "System alerts when a thread finishes, fails, or needs input or approval. Applies to this device while T3 Code is open.",
        )
      }
      control={
        <div className="flex items-center gap-2">
          <Select
            value={mode}
            disabled={requesting}
            onValueChange={async (value) => {
              if (
                value !== "off" &&
                value !== "notifications" &&
                value !== "sound" &&
                value !== "notifications-and-sound"
              )
                return;
              setPermissionMessage(null);
              if (hasNotificationSound(value)) unlockNotificationAudio();
              if (hasDesktopNotifications(value) && !(await requestPermission())) return;
              updateSettings({ notificationMode: value });
            }}
          >
            <SelectTrigger
              size="sm"
              className="w-full sm:w-56"
              aria-label={gt("Thread notifications")}
            >
              <SelectValue>{m(NOTIFICATION_MODE_LABELS[mode])}</SelectValue>
            </SelectTrigger>
            <SelectPopup align="end" alignItemWithTrigger={false}>
              {Object.entries(NOTIFICATION_MODE_LABELS).map(([value, label]) => (
                <SelectItem key={value} hideIndicator value={value}>
                  {m(label)}
                </SelectItem>
              ))}
            </SelectPopup>
          </Select>
          {hasDesktopNotifications(mode) && permission !== "granted" ? (
            <Button
              variant="outline"
              size="sm"
              disabled={requesting}
              onClick={() => void requestPermission()}
            >
              {gt("Enable")}
            </Button>
          ) : null}
        </div>
      }
    />
  );
}
