import Constants from "expo-constants";
import * as Device from "expo-device";
import { useSyncExternalStore } from "react";
import { Platform } from "react-native";

import { createNativeCapabilityExecutor } from "./capabilities";
import { MeshEdgeRuntime } from "./edgeRuntime";
import { createSecureMeshEdgeStore } from "./storage";
import type { MeshEdgeRuntimeSnapshot } from "./types";

let singleton: MeshEdgeRuntime | null = null;

export function getMeshEdgeRuntime(): MeshEdgeRuntime {
  if (!singleton) {
    const defaultLabel = Device.deviceName ?? Device.modelName ?? "Android Device";
    singleton = new MeshEdgeRuntime({
      store: createSecureMeshEdgeStore(defaultLabel),
      executor: createNativeCapabilityExecutor(),
      platform: Platform.OS === "ios" ? "ios" : "android",
      model: Device.modelName ?? undefined,
      osVersion: Device.osVersion ?? String(Platform.Version),
      appVersion: Constants.expoConfig?.version ?? "2.3.0",
    });
  }
  return singleton;
}

export function useMeshEdgeSnapshot(): MeshEdgeRuntimeSnapshot {
  const runtime = getMeshEdgeRuntime();
  return useSyncExternalStore(
    (listener) => runtime.subscribe(listener),
    () => runtime.getSnapshot(),
    () => runtime.getSnapshot(),
  );
}
