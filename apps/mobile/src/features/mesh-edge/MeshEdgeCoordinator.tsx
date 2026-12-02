import * as Notifications from "expo-notifications";
import { useEffect } from "react";
import { AppState, Modal, Pressable, Text, View } from "react-native";

import { getMeshEdgeRuntime, useMeshEdgeSnapshot } from "./runtimeInstance";
import { readOneTimeControlPairingFile } from "./storage";
import { pairEnvironment } from "../../state/use-remote-environment-registry";

async function runOneTimeControlPairing(): Promise<void> {
  const entry = await readOneTimeControlPairingFile();
  if (!entry) return;
  const outcome = await pairEnvironment(entry.pairingUrl);
  if (outcome.ok) {
    entry.cleanup();
  }
}

export function MeshEdgeCoordinator() {
  const runtime = getMeshEdgeRuntime();
  const snapshot = useMeshEdgeSnapshot();

  useEffect(() => {
    void runtime.init();
    void runOneTimeControlPairing();
    const appStateSub = AppState.addEventListener("change", (next) => {
      if (next === "active" || next === "background" || next === "inactive") {
        void runtime.handleAppStateChange(next);
      }
    });
    const notifSub = Notifications.addNotificationReceivedListener((notification) => {
      const data = notification.request.content.data as Record<string, unknown> | undefined;
      if (data?.type === "t3_mesh_device_wake") {
        const commandId = typeof data.commandId === "string" ? data.commandId : undefined;
        void runtime.handleWakeNotification(commandId);
      }
    });
    return () => {
      appStateSub.remove();
      notifSub.remove();
    };
  }, [runtime]);

  const pending = snapshot.pendingApproval;
  if (!pending) return null;

  const { command } = pending;
  const caller =
    command.requestedBy.clientLabel ??
    command.requestedBy.environmentId ??
    "T3-Mesh Agent";
  const promptText =
    typeof command.params.message === "string"
      ? command.params.message
      : typeof command.params.prompt === "string"
        ? command.params.prompt
        : `Action: ${command.action}`;

  return (
    <Modal transparent animationType="fade" visible onRequestClose={() => runtime.resolveCurrentApproval(false)}>
      <View
        style={{
          flex: 1,
          backgroundColor: "rgba(0,0,0,0.55)",
          justifyContent: "center",
          alignItems: "center",
          padding: 24,
        }}
      >
        <View
          style={{
            width: "100%",
            maxWidth: 420,
            borderRadius: 16,
            backgroundColor: "#18181b",
            padding: 20,
            borderWidth: 1,
            borderColor: "#3f3f46",
          }}
        >
          <Text style={{ color: "#fafafa", fontSize: 17, fontWeight: "700", marginBottom: 6 }}>
            T3-Mesh Device Authorization
          </Text>
          <Text style={{ color: "#a1a1aa", fontSize: 13, marginBottom: 12 }}>
            Requested by {caller} ({command.action})
          </Text>
          <Text style={{ color: "#e4e4e7", fontSize: 15, marginBottom: 18 }}>
            {promptText}
          </Text>
          <View style={{ flexDirection: "row", justifyContent: "flex-end", gap: 12 }}>
            <Pressable
              onPress={() => runtime.resolveCurrentApproval(false, "Denied by user on device")}
              style={{
                paddingHorizontal: 16,
                paddingVertical: 10,
                borderRadius: 10,
                backgroundColor: "#27272a",
              }}
            >
              <Text style={{ color: "#f4f4f5", fontWeight: "600" }}>Deny</Text>
            </Pressable>
            <Pressable
              onPress={() => runtime.resolveCurrentApproval(true)}
              style={{
                paddingHorizontal: 16,
                paddingVertical: 10,
                borderRadius: 10,
                backgroundColor: "#2563eb",
              }}
            >
              <Text style={{ color: "#ffffff", fontWeight: "600" }}>Allow</Text>
            </Pressable>
          </View>
        </View>
      </View>
    </Modal>
  );
}
