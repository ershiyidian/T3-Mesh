import { useState } from "react";
import { Pressable, Switch, Text, TextInput, View } from "react-native";

import { getMeshEdgeRuntime, useMeshEdgeSnapshot } from "./runtimeInstance";
import { ALL_MESH_DEVICE_CAPABILITIES, type MeshDeviceCapability } from "./types";
import type { MeshEdgeRuntime } from "./edgeRuntime";

async function connectAndRegisterMeshEdge(
  runtime: MeshEdgeRuntime,
  seedUrl: string,
  authToken: string,
): Promise<string> {
  const cleanSeed = seedUrl.trim();
  const cleanToken = authToken.trim() || undefined;
  await runtime.bootstrapFromGateway(cleanSeed, cleanToken).catch(() => {});
  await runtime.registerDevice({
    seedBaseUrl: cleanSeed,
    ...(cleanToken ? { authBearerToken: cleanToken } : {}),
  });
  await runtime.start();
  return "Registered and connected to T3-Mesh.";
}

const CAPABILITY_LABELS: Readonly<Record<MeshDeviceCapability, string>> = {
  "device.status": "Device Status (model/network)",
  "device.notify": "Notifications",
  "device.confirm": "Interactive Approval Prompts",
  "device.clipboard.read": "Clipboard Read (requires approval)",
  "device.photo.capture": "Camera Photo Capture (requires approval)",
  "device.file.pick": "File Picker (requires approval)",
};

export function MeshEdgeSection() {
  const runtime = getMeshEdgeRuntime();
  const snapshot = useMeshEdgeSnapshot();
  const [seedUrl, setSeedUrl] = useState(snapshot.gateways[0]?.baseUrl ?? "");
  const [authToken, setAuthToken] = useState("");
  const [pushEndpoint, setPushEndpoint] = useState(snapshot.pushChannel.endpoint ?? "");
  const [busy, setBusy] = useState(false);
  const [statusMessage, setStatusMessage] = useState<string | null>(null);

  const handleBootstrapAndRegister = async () => {
    if (!seedUrl.trim()) {
      setStatusMessage("Enter a T3-Mesh gateway URL first.");
      return;
    }
    setBusy(true);
    setStatusMessage(null);
    const message = await connectAndRegisterMeshEdge(runtime, seedUrl, authToken).catch((err) =>
      err instanceof Error ? err.message : String(err),
    );
    setStatusMessage(message);
    setBusy(false);
  };

  const handleSavePush = async () => {
    const trimmed = pushEndpoint.trim();
    await runtime.updatePushChannel(
      trimmed
        ? { kind: "unifiedpush", endpoint: trimmed, updatedAt: Date.now() }
        : { kind: "poll-only", updatedAt: Date.now() },
    );
    setStatusMessage(trimmed ? "Wake push endpoint saved." : "Push channel set to poll-only.");
  };

  return (
    <View
      style={{
        marginTop: 20,
        padding: 16,
        borderRadius: 14,
        borderWidth: 1,
        borderColor: "rgba(128,128,128,0.25)",
        backgroundColor: "rgba(128,128,128,0.06)",
      }}
    >
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
        <View style={{ flex: 1, paddingRight: 12 }}>
          <Text style={{ fontSize: 16, fontWeight: "700", color: "#e4e4e7" }}>
            T3-Mesh Edge Node (Android)
          </Text>
          <Text style={{ fontSize: 12, color: "#a1a1aa", marginTop: 2 }}>
            ID: {snapshot.deviceId} · Status: {snapshot.presence}
            {snapshot.streamConnected ? " (SSE live)" : ""}
          </Text>
        </View>
        <Switch
          value={snapshot.enabled}
          onValueChange={(value) => void runtime.updateConfig({ enabled: value })}
        />
      </View>

      {snapshot.activeGateway ? (
        <Text style={{ fontSize: 12, color: "#34d399", marginTop: 8 }}>
          Active Gateway: {snapshot.activeGateway.label} ({snapshot.activeGateway.baseUrl}) · Pool:{" "}
          {snapshot.gateways.length}
        </Text>
      ) : null}

      {snapshot.lastError ? (
        <Text style={{ fontSize: 12, color: "#f87171", marginTop: 6 }}>{snapshot.lastError}</Text>
      ) : null}

      {statusMessage ? (
        <Text style={{ fontSize: 12, color: "#60a5fa", marginTop: 6 }}>{statusMessage}</Text>
      ) : null}

      <View style={{ marginTop: 12, gap: 8 }}>
        <TextInput
          value={seedUrl}
          onChangeText={setSeedUrl}
          placeholder="Gateway URL (e.g. https://home-gateway...)"
          placeholderTextColor="#71717a"
          autoCapitalize="none"
          autoCorrect={false}
          style={{
            borderWidth: 1,
            borderColor: "rgba(128,128,128,0.3)",
            borderRadius: 10,
            paddingHorizontal: 12,
            paddingVertical: 8,
            color: "#f4f4f5",
            fontSize: 13,
          }}
        />
        <TextInput
          value={authToken}
          onChangeText={setAuthToken}
          placeholder="Optional pairing bearer token (initial setup)"
          placeholderTextColor="#71717a"
          autoCapitalize="none"
          autoCorrect={false}
          secureTextEntry
          style={{
            borderWidth: 1,
            borderColor: "rgba(128,128,128,0.3)",
            borderRadius: 10,
            paddingHorizontal: 12,
            paddingVertical: 8,
            color: "#f4f4f5",
            fontSize: 13,
          }}
        />
        <View style={{ flexDirection: "row", gap: 8 }}>
          <Pressable
            disabled={busy}
            onPress={() => void handleBootstrapAndRegister()}
            style={{
              flex: 1,
              backgroundColor: "#2563eb",
              borderRadius: 10,
              paddingVertical: 10,
              alignItems: "center",
              opacity: busy ? 0.6 : 1,
            }}
          >
            <Text style={{ color: "#fff", fontWeight: "600", fontSize: 13 }}>
              {busy ? "Connecting..." : "Join T3-Mesh"}
            </Text>
          </Pressable>
          <Pressable
            onPress={() => void runtime.resetCredentials()}
            style={{
              backgroundColor: "#27272a",
              borderRadius: 10,
              paddingHorizontal: 14,
              paddingVertical: 10,
              alignItems: "center",
            }}
          >
            <Text style={{ color: "#f4f4f5", fontWeight: "600", fontSize: 13 }}>Reset</Text>
          </Pressable>
        </View>
      </View>

      <View style={{ marginTop: 14 }}>
        <Text style={{ fontSize: 13, fontWeight: "600", color: "#d4d4d8", marginBottom: 6 }}>
          Wake Push Endpoint (UnifiedPush / ntfy, optional)
        </Text>
        <View style={{ flexDirection: "row", gap: 8 }}>
          <TextInput
            value={pushEndpoint}
            onChangeText={setPushEndpoint}
            placeholder="https://ntfy.sh/your-topic"
            placeholderTextColor="#71717a"
            autoCapitalize="none"
            autoCorrect={false}
            style={{
              flex: 1,
              borderWidth: 1,
              borderColor: "rgba(128,128,128,0.3)",
              borderRadius: 10,
              paddingHorizontal: 12,
              paddingVertical: 8,
              color: "#f4f4f5",
              fontSize: 13,
            }}
          />
          <Pressable
            onPress={() => void handleSavePush()}
            style={{
              backgroundColor: "#3f3f46",
              borderRadius: 10,
              paddingHorizontal: 14,
              justifyContent: "center",
            }}
          >
            <Text style={{ color: "#f4f4f5", fontWeight: "600", fontSize: 13 }}>Save</Text>
          </Pressable>
        </View>
      </View>

      <View style={{ marginTop: 14, gap: 6 }}>
        <Text style={{ fontSize: 13, fontWeight: "600", color: "#d4d4d8", marginBottom: 4 }}>
          Granted Device Capabilities
        </Text>
        {ALL_MESH_DEVICE_CAPABILITIES.map((cap) => {
          const granted = snapshot.grantedScopes.includes(cap);
          return (
            <View
              key={cap}
              style={{
                flexDirection: "row",
                justifyContent: "space-between",
                alignItems: "center",
                paddingVertical: 2,
              }}
            >
              <Text style={{ color: "#d4d4d8", fontSize: 13 }}>{CAPABILITY_LABELS[cap]}</Text>
              <Switch
                value={granted}
                onValueChange={(value) => void runtime.toggleScope(cap, value)}
              />
            </View>
          );
        })}
      </View>
    </View>
  );
}
