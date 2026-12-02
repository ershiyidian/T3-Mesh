import * as Clipboard from "expo-clipboard";
import Constants from "expo-constants";
import * as Device from "expo-device";
import * as DocumentPicker from "expo-document-picker";
import * as FileSystem from "expo-file-system";
import * as ImagePicker from "expo-image-picker";
import * as Network from "expo-network";
import * as Notifications from "expo-notifications";
import { Platform } from "react-native";

import type { MeshDeviceCapability, MeshDeviceCommand } from "./types";

const MAX_FILE_READ_BYTES = 512 * 1024;

export type MeshEdgeCapabilityExecutor = (
  command: MeshDeviceCommand,
) => Promise<Record<string, unknown>>;

export function createNativeCapabilityExecutor(): MeshEdgeCapabilityExecutor {
  return async (command) => {
    const action: MeshDeviceCapability = command.action;
    switch (action) {
      case "device.status": {
        const net = await Network.getNetworkStateAsync().catch(() => null);
        return {
          platform: Platform.OS,
          brand: Device.brand ?? null,
          manufacturer: Device.manufacturer ?? null,
          modelName: Device.modelName ?? null,
          osName: Device.osName ?? Platform.OS,
          osVersion: Device.osVersion ?? String(Platform.Version),
          isDevice: Device.isDevice,
          appVersion: Constants.expoConfig?.version ?? "unknown",
          network: net
            ? {
                isConnected: net.isConnected ?? null,
                isInternetReachable: net.isInternetReachable ?? null,
                type: net.type ?? null,
              }
            : null,
          observedAt: Date.now(),
        };
      }

      case "device.notify": {
        const title =
          typeof command.params.title === "string" && command.params.title.trim()
            ? command.params.title.trim()
            : "T3-Mesh";
        const body =
          typeof command.params.body === "string" && command.params.body.trim()
            ? command.params.body.trim()
            : "Notification from T3-Mesh";
        const notificationId = await Notifications.scheduleNotificationAsync({
          content: {
            title,
            body,
            data: {
              commandId: command.commandId,
              source: "t3_mesh_device_notify",
            },
          },
          trigger: null,
        });
        return { delivered: true, notificationId };
      }

      case "device.confirm": {
        // Approval has already been obtained by the runtime's explicit user approval gate.
        return { approved: true, decidedAt: Date.now() };
      }

      case "device.clipboard.read": {
        const text = await Clipboard.getStringAsync();
        return {
          text,
          length: text.length,
          observedAt: Date.now(),
        };
      }

      case "device.photo.capture": {
        const perm = await ImagePicker.requestCameraPermissionsAsync();
        if (!perm.granted) {
          throw new Error("Camera permission denied on Android device.");
        }
        const quality =
          typeof command.params.quality === "number" &&
          command.params.quality > 0 &&
          command.params.quality <= 1
            ? command.params.quality
            : 0.6;
        const result = await ImagePicker.launchCameraAsync({
          mediaTypes: ["images"],
          quality,
          base64: true,
          allowsEditing: false,
        });
        if (result.canceled || !result.assets?.[0]) {
          throw new Error("User canceled photo capture.");
        }
        const asset = result.assets[0];
        return {
          mimeType: asset.mimeType ?? "image/jpeg",
          width: asset.width,
          height: asset.height,
          fileSize: asset.fileSize ?? null,
          base64: asset.base64 ?? null,
        };
      }

      case "device.file.pick": {
        const picked = await DocumentPicker.getDocumentAsync({
          multiple: false,
          copyToCacheDirectory: true,
        });
        if (picked.canceled || !picked.assets?.[0]) {
          throw new Error("User canceled file selection.");
        }
        const file = picked.assets[0];
        const size = file.size ?? 0;
        let contentBase64: string | null = null;
        let truncated = false;
        if (size <= MAX_FILE_READ_BYTES) {
          contentBase64 = await FileSystem.readAsStringAsync(file.uri, {
            encoding: FileSystem.EncodingType.Base64,
          }).catch(() => null);
        } else {
          truncated = true;
        }
        return {
          name: file.name,
          mimeType: file.mimeType ?? "application/octet-stream",
          size,
          truncated,
          contentBase64,
        };
      }
    }
  };
}
