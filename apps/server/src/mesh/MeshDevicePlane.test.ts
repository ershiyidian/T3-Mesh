// @effect-diagnostics nodeBuiltinImport:off globalDate:off globalTimers:off
import * as NodeFS from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";
import * as MeshDevicePlane from "./MeshDevicePlane.ts";

let stateDir: string;
const capabilities = ["device.status", "device.clipboard.read"] as const;

beforeEach(async () => {
  stateDir = await NodeFS.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-device-test-"));
  vi.useFakeTimers();
  vi.setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
  MeshDevicePlane.configureMeshDevicePlane(stateDir, { gatewayId: "gateway-test" });
});

afterEach(async () => {
  await MeshDevicePlane.flushMeshDevicePersistence();
  vi.useRealTimers();
  await NodeFS.rm(stateDir, { recursive: true, force: true });
});

describe("MeshDevicePlane", () => {
  it("stores only a token hash and refuses a revoked credential", async () => {
    const registered = await MeshDevicePlane.registerDevice({
      deviceId: "tablet-1",
      label: "Tablet",
      platform: "android",
      capabilities: [...capabilities],
      grantedScopes: [...capabilities],
    });
    expect(registered.deviceToken).toBeTruthy();
    expect(MeshDevicePlane.authenticateDevice("tablet-1", registered.deviceToken!)).toBe(true);
    expect(
      await NodeFS.readFile(NodePath.join(stateDir, "mesh-devices.json"), "utf8"),
    ).not.toContain(registered.deviceToken!);
    await MeshDevicePlane.revokeDevice("tablet-1");
    expect(MeshDevicePlane.authenticateDevice("tablet-1", registered.deviceToken!)).toBe(false);
    await expect(MeshDevicePlane.heartbeatDevice("tablet-1", {})).rejects.toThrow("revoked");
  });

  it("computes online, asleep-pushable, and offline states from lease and push channel", async () => {
    await MeshDevicePlane.registerDevice({
      deviceId: "tablet-2",
      label: "Tablet",
      platform: "android",
      capabilities: [...capabilities],
      grantedScopes: [...capabilities],
      pushChannel: {
        kind: "unifiedpush",
        endpoint: "https://push.example/device",
        updatedAt: Date.now(),
      },
    });
    expect(MeshDevicePlane.getDevice("tablet-2")?.presence).toBe("online");
    vi.advanceTimersByTime(45_001);
    expect(MeshDevicePlane.getDevice("tablet-2")?.presence).toBe("asleep-pushable");
    await MeshDevicePlane.heartbeatDevice("tablet-2", {
      pushChannel: { kind: "poll-only", updatedAt: Date.now() },
    });
    vi.advanceTimersByTime(45_001);
    expect(MeshDevicePlane.getDevice("tablet-2")?.presence).toBe("offline");
  });

  it("enforces declared and granted scopes, deduplicates IDs, and expires commands", async () => {
    const registered = await MeshDevicePlane.registerDevice({
      deviceId: "tablet-3",
      label: "Tablet",
      platform: "android",
      capabilities: [...capabilities],
      grantedScopes: ["device.status"],
    });
    await expect(
      MeshDevicePlane.enqueueCommand({ deviceId: "tablet-3", action: "device.clipboard.read" }),
    ).rejects.toThrow("scope");
    const first = await MeshDevicePlane.enqueueCommand({
      deviceId: "tablet-3",
      action: "device.status",
      commandId: "stable-id",
      ttlMs: 10,
    });
    const duplicate = await MeshDevicePlane.enqueueCommand({
      deviceId: "tablet-3",
      action: "device.status",
      commandId: "stable-id",
    });
    expect(duplicate).toBe(first);
    vi.advanceTimersByTime(11);
    expect(MeshDevicePlane.getCommand("stable-id")?.status).toBe("expired");
    expect(MeshDevicePlane.authenticateDevice("tablet-3", registered.deviceToken!)).toBe(true);
  });

  it("sends a UnifiedPush wake payload without command parameters", async () => {
    const fetcher = vi.fn(async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
      void input;
      void init;
      return new Response(null, { status: 202 });
    });
    const registered = await MeshDevicePlane.registerDevice({
      deviceId: "tablet-4",
      label: "Tablet",
      platform: "android",
      capabilities: [...capabilities],
      grantedScopes: [...capabilities],
      pushChannel: {
        kind: "unifiedpush",
        endpoint: "https://push.example/device",
        updatedAt: Date.now(),
      },
    });
    await MeshDevicePlane.setDeviceAsleep("tablet-4");
    vi.advanceTimersByTime(1);
    MeshDevicePlane.configureMeshDevicePlane(stateDir, { fetcher });
    await MeshDevicePlane.enqueueCommand({
      deviceId: "tablet-4",
      action: "device.status",
      params: { secret: "private" },
    });
    expect(fetcher).toHaveBeenCalledTimes(1);
    expect(fetcher.mock.calls[0]?.[1]?.body).not.toContain("private");
    expect(MeshDevicePlane.authenticateDevice("tablet-4", registered.deviceToken!)).toBe(true);
  });

  it("blocks device-token scope escalation, keeps acked commands recoverable, and treats unconfigured FCM as offline", async () => {
    await MeshDevicePlane.registerDevice({
      deviceId: "tablet-sec",
      label: "Secure Tablet",
      platform: "android",
      capabilities: [...capabilities],
      grantedScopes: ["device.status"],
      pushChannel: {
        kind: "fcm",
        token: "fcm-token-only",
        updatedAt: Date.now(),
      },
    });

    // Heartbeat cannot expand grantedScopes beyond what was granted.
    const afterHeartbeat = await MeshDevicePlane.heartbeatDevice("tablet-sec", {
      grantedScopes: ["device.status", "device.clipboard.read"],
    });
    expect(afterHeartbeat.grantedScopes).toEqual(["device.status"]);

    // Re-registration with allowScopeExpansion=false cannot expand scopes either.
    const afterDeviceRereg = await MeshDevicePlane.registerDevice(
      {
        deviceId: "tablet-sec",
        label: "Secure Tablet",
        platform: "android",
        capabilities: [...capabilities],
        grantedScopes: ["device.status", "device.photo.capture"],
      },
      { allowScopeExpansion: false },
    );
    expect(afterDeviceRereg.device.grantedScopes).toEqual(["device.status"]);

    // Acked commands remain in pendingCommands until completed/expired for crash recovery.
    const cmd = await MeshDevicePlane.enqueueCommand({
      deviceId: "tablet-sec",
      action: "device.status",
    });
    await MeshDevicePlane.ackCommand("tablet-sec", cmd.commandId);
    expect(MeshDevicePlane.pendingCommands("tablet-sec").map((c) => c.commandId)).toContain(
      cmd.commandId,
    );

    // FCM without configured FCM dispatcher should not claim asleep-pushable.
    const asleep = await MeshDevicePlane.setDeviceAsleep("tablet-sec");
    expect(asleep.presence).toBe("offline");
  });
});
