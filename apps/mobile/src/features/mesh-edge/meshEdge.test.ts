import { describe, expect, it, vi } from "vite-plus/test";

import {
  executeWithGatewayFailover,
  mergeBootstrapGateways,
  rankCandidateGateways,
  recordGatewayFailure,
  resetGatewayCircuits,
  type GatewayHealthEntry,
} from "./gatewayFailover";
import { MeshEdgeRuntime, parseSseChunk, type MeshEdgeStreamConnector } from "./edgeRuntime";
import type { MeshEdgeStore } from "./storage";
import {
  createDefaultMeshEdgeConfig,
  type MeshBootstrapGateway,
  type MeshDeviceCommand,
  type MeshEdgePersistedConfig,
} from "./types";

function createMemoryStore(initial?: Partial<MeshEdgePersistedConfig>): {
  readonly store: MeshEdgeStore;
  getConfig: () => MeshEdgePersistedConfig;
  getToken: () => string | null;
} {
  let cfg: MeshEdgePersistedConfig = {
    ...createDefaultMeshEdgeConfig("android-tablet-default", "Tablet"),
    ...initial,
  };
  let token: string | null = null;
  return {
    store: {
      loadConfig: async () => cfg,
      saveConfig: async (next) => {
        cfg = next;
      },
      loadDeviceToken: async () => token,
      saveDeviceToken: async (next) => {
        token = next;
      },
    },
    getConfig: () => cfg,
    getToken: () => token,
  };
}

describe("mesh-edge gatewayFailover", () => {
  it("merges and ranks gateways by online status, priority, and circuit breaker health", () => {
    const gwA: MeshBootstrapGateway = {
      environmentId: "gw-a",
      label: "home-gateway",
      baseUrl: "https://home.example.com/",
      priority: 1,
      online: true,
    };
    const gwB: MeshBootstrapGateway = {
      environmentId: "gw-b",
      label: "aliyun",
      baseUrl: "https://aliyun.example.com",
      priority: 2,
      online: true,
    };
    const merged = mergeBootstrapGateways([gwA], [gwB]);
    expect(merged.map((g) => g.baseUrl)).toEqual([
      "https://home.example.com",
      "https://aliyun.example.com",
    ]);

    const health = new Map<string, GatewayHealthEntry>();
    recordGatewayFailure(health, gwA.baseUrl, "timeout", 1_000, 30_000);
    recordGatewayFailure(health, gwA.baseUrl, "timeout", 2_000, 30_000);

    const ranked = rankCandidateGateways(merged, health, 5_000);
    expect(ranked.map((g) => g.label)).toEqual(["aliyun"]);
  });

  it("automatically fails over to backup gateway when primary throws", async () => {
    const gateways: ReadonlyArray<MeshBootstrapGateway> = [
      {
        environmentId: "gw-1",
        label: "home",
        baseUrl: "https://gw1.test",
        priority: 1,
        online: true,
      },
      {
        environmentId: "gw-2",
        label: "aliyun",
        baseUrl: "https://gw2.test",
        priority: 2,
        online: true,
      },
    ];
    const health = new Map<string, GatewayHealthEntry>();
    const tried: Array<string> = [];
    const res = await executeWithGatewayFailover({
      gateways,
      healthMap: health,
      execute: async (gw) => {
        tried.push(gw.label);
        if (gw.label === "home") throw new Error("connection refused");
        return "ok-from-aliyun";
      },
    });
    expect(tried).toEqual(["home", "aliyun"]);
    expect(res.gateway.label).toBe("aliyun");
    expect(res.value).toBe("ok-from-aliyun");
  });
});

describe("mesh-edge SSE parser", () => {
  it("parses multi-event SSE frames and preserves incomplete remainder", () => {
    const events: Array<{ event: string; data: string }> = [];
    const rem = parseSseChunk(
      ': ping\n\nevent: command\ndata: {"commandId":"c1"}\n\nevent: command\ndata: {"partial',
      (event, data) => events.push({ event, data }),
    );
    expect(events).toEqual([{ event: "command", data: '{"commandId":"c1"}' }]);
    expect(rem).toBe('event: command\ndata: {"partial');
  });
});

describe("MeshEdgeRuntime Phase 1-3 lifecycle", () => {
  it("registers with failover, handles SSE commands with idempotency, approval gating, and asleep-pushable transitions", async () => {
    const mem = createMemoryStore({
      deviceId: "android-tablet-1",
      grantedScopes: ["device.status", "device.confirm"],
      pushChannel: { kind: "unifiedpush", endpoint: "https://ntfy.example/t3", updatedAt: 1000 },
    });

    const requests: Array<{ url: string; method: string; body?: unknown }> = [];
    const fetchMock = vi.fn(async (url: string, init?: RequestInit) => {
      const body = typeof init?.body === "string" ? JSON.parse(init.body) : undefined;
      requests.push({ url, method: init?.method ?? "GET", body });
      if (url.endsWith("/api/mesh/devices/register")) {
        return new Response(
          JSON.stringify({
            ok: true,
            deviceToken: "secret-device-token",
            gateways: [
              {
                environmentId: "gw-1",
                label: "home",
                baseUrl: "https://gw1.test",
                priority: 1,
                online: true,
              },
              {
                environmentId: "gw-2",
                label: "aliyun",
                baseUrl: "https://gw2.test",
                priority: 2,
                online: true,
              },
            ],
          }),
          { status: 200 },
        );
      }
      if (url.endsWith("/heartbeat")) {
        return new Response(JSON.stringify({ ok: true, pendingCommands: [] }), { status: 200 });
      }
      if (url.endsWith("/commands/pending")) {
        return new Response(JSON.stringify({ ok: true, commands: [] }), { status: 200 });
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    });

    let emitSseCommand: ((cmd: MeshDeviceCommand) => void) | null = null;
    const streamConnector: MeshEdgeStreamConnector = ({ onOpen, onCommand }) => {
      emitSseCommand = onCommand;
      onOpen();
      return { close: () => {} };
    };

    const executor = vi.fn(async (cmd: MeshDeviceCommand) => ({
      echoAction: cmd.action,
    }));

    const nowMs = 10_000;
    const runtime = new MeshEdgeRuntime({
      store: mem.store,
      executor,
      fetchImpl: fetchMock,
      streamConnector,
      now: () => nowMs,
      heartbeatIntervalMs: 60_000,
    });

    await runtime.init();
    await runtime.registerDevice({ seedBaseUrl: "https://gw1.test", authBearerToken: "pair-tok" });
    expect(mem.getToken()).toBe("secret-device-token");
    expect(runtime.getSnapshot().gateways).toHaveLength(2);

    await runtime.start();
    expect(runtime.getSnapshot().streamConnected).toBe(true);
    expect(runtime.getSnapshot().presence).toBe("online");

    // 1. Low-sensitivity command executes immediately and deduplicates duplicate commandId
    const statusCmd: MeshDeviceCommand = {
      commandId: "cmd-1",
      deviceId: "android-tablet-1",
      action: "device.status",
      params: {},
      requestedBy: { clientLabel: "Gemini" },
      requiresUserApproval: false,
      createdAt: 9_000,
      expiresAt: 60_000,
      status: "dispatched",
    };
    emitSseCommand!(statusCmd);
    emitSseCommand!(statusCmd); // duplicate must be ignored
    await vi.waitFor(() => {
      expect(executor).toHaveBeenCalledTimes(1);
    });
    expect(
      requests.some(
        (r) =>
          r.url.endsWith("/commands/cmd-1/result") &&
          (r.body as { status: string }).status === "completed",
      ),
    ).toBe(true);

    // 2. Un-granted scope is denied without executing
    const ungrantedCmd: MeshDeviceCommand = {
      ...statusCmd,
      commandId: "cmd-2",
      action: "device.clipboard.read",
      requiresUserApproval: true,
    };
    await runtime.handleIncomingCommand(ungrantedCmd);
    expect(executor).toHaveBeenCalledTimes(1);
    expect(
      requests.some(
        (r) =>
          r.url.endsWith("/commands/cmd-2/result") &&
          (r.body as { status: string }).status === "denied",
      ),
    ).toBe(true);

    // 3. High-sensitivity granted command waits for explicit user approval
    const confirmCmd: MeshDeviceCommand = {
      ...statusCmd,
      commandId: "cmd-3",
      action: "device.confirm",
      params: { message: "Approve deploy?" },
      requiresUserApproval: true,
    };
    const confirmPromise = runtime.handleIncomingCommand(confirmCmd);
    await vi.waitFor(() => {
      expect(runtime.getSnapshot().pendingApproval?.command.commandId).toBe("cmd-3");
    });
    runtime.resolveCurrentApproval(false, "Not now");
    await confirmPromise;
    expect(
      requests.some(
        (r) =>
          r.url.endsWith("/commands/cmd-3/result") &&
          (r.body as { status: string }).status === "denied",
      ),
    ).toBe(true);

    // 4. Transition to background reports asleep-pushable (since unifiedpush is configured)
    await runtime.handleAppStateChange("background");
    expect(runtime.getSnapshot().presence).toBe("asleep-pushable");
    expect(
      requests.some(
        (r) =>
          r.url.endsWith("/heartbeat") &&
          (r.body as { presence: string }).presence === "asleep-pushable",
      ),
    ).toBe(true);

    await runtime.stop();
  });

  it("rejects remote non-HTTPS gateway URLs and refuses expired commands after approval", async () => {
    let currentNow = 1_000_000;
    const requests: Array<{ url: string; body?: unknown }> = [];
    const { store } = createMemoryStore({
      enabled: false,
      deviceId: "tablet-sec-1",
      label: "Secure Tablet",
      gateways: [
        {
          environmentId: "gw-1",
          label: "Primary",
          baseUrl: "https://gw1.example.com",
          priority: 1,
          online: true,
        },
      ],
      grantedScopes: ["device.confirm"],
      pushChannel: { kind: "poll-only", updatedAt: currentNow },
      keepForegroundNotification: false,
    });
    await store.saveDeviceToken("tok-sec");
    const executor = vi.fn(async () => ({ ok: true }));
    const runtime = new MeshEdgeRuntime({
      store,
      executor,
      now: () => currentNow,
      streamConnector: () => ({ close: () => {} }),
      fetchImpl: async (url, init) => {
        requests.push({ url, body: init?.body ? JSON.parse(String(init.body)) : undefined });
        return new Response(JSON.stringify({ ok: true }), { status: 200 });
      },
    });
    await runtime.init();

    // Remote HTTP is rejected; loopback HTTP is allowed for local dev/ADB reverse.
    await expect(runtime.bootstrapFromGateway("http://insecure.example.com")).rejects.toThrow(
      /HTTPS/i,
    );
    expect(
      mergeBootstrapGateways(
        [],
        [
          {
            environmentId: "bad",
            label: "Bad",
            baseUrl: "http://remote.example.com",
            priority: 1,
            online: true,
          },
          {
            environmentId: "local",
            label: "Local",
            baseUrl: "http://127.0.0.1:3773",
            priority: 2,
            online: true,
          },
        ],
      ).map((g) => g.environmentId),
    ).toEqual(["local"]);

    // Command that expires while awaiting user approval must NOT execute.
    const expiringCmd: MeshDeviceCommand = {
      commandId: "cmd-expiring",
      deviceId: "tablet-sec-1",
      action: "device.confirm",
      params: { message: "Still valid?" },
      requestedBy: { clientLabel: "test" },
      requiresUserApproval: true,
      createdAt: currentNow,
      expiresAt: currentNow + 5_000,
      status: "queued",
    };
    const promise = runtime.handleIncomingCommand(expiringCmd);
    await vi.waitFor(() => {
      expect(runtime.getSnapshot().pendingApproval?.command.commandId).toBe("cmd-expiring");
    });
    currentNow += 10_000;
    runtime.resolveCurrentApproval(true);
    await promise;
    expect(executor).not.toHaveBeenCalled();
    expect(
      requests.some(
        (r) =>
          r.url.endsWith("/commands/cmd-expiring/result") &&
          (r.body as { status: string }).status === "failed",
      ),
    ).toBe(true);
  });
});

describe("mesh-edge cluster identity and network recovery", () => {
  it("preserves activeClusterId across gateway failover and recovers after network restoration", async () => {
    const mem = createMemoryStore({
      deviceId: "android-entry-only",
      grantedScopes: [],
      gateways: [
        {
          environmentId: "gw-1",
          label: "home",
          baseUrl: "https://gw1.test",
          priority: 1,
          online: true,
          clusterId: "cluster-alpha",
        },
        {
          environmentId: "gw-2",
          label: "aliyun",
          baseUrl: "https://gw2.test",
          priority: 2,
          online: true,
          clusterId: "cluster-alpha",
        },
      ],
    });
    await mem.store.saveDeviceToken("tok-entry");

    let gw1Up = false;
    let gw2Up = true;
    const streamUrls: Array<string> = [];
    const fetchMock = vi.fn(async (url: string) => {
      if (url.startsWith("https://gw1.test") && !gw1Up) {
        throw new Error("gw1 offline");
      }
      if (url.startsWith("https://gw2.test") && !gw2Up) {
        throw new Error("gw2 offline");
      }
      return new Response(JSON.stringify({ ok: true, pendingCommands: [], commands: [] }), {
        status: 200,
      });
    });

    const streamConnector: MeshEdgeStreamConnector = ({ url, onOpen, onError }) => {
      streamUrls.push(url);
      if (
        (url.startsWith("https://gw1.test") && !gw1Up) ||
        (url.startsWith("https://gw2.test") && !gw2Up)
      ) {
        onError(new Error("gateway offline"));
        return { close: () => {} };
      }
      onOpen();
      return { close: () => {} };
    };

    const runtime = new MeshEdgeRuntime({
      store: mem.store,
      executor: async () => ({ ok: true }),
      fetchImpl: fetchMock,
      streamConnector,
      heartbeatIntervalMs: 60_000,
    });

    await runtime.init();
    await runtime.start();
    expect(runtime.getSnapshot().activeGateway?.baseUrl).toBe("https://gw2.test");
    expect(runtime.getSnapshot().activeClusterId).toBe("cluster-alpha");

    gw1Up = true;
    gw2Up = false;
    await runtime.handleNetworkRecovery();
    expect(runtime.getSnapshot().activeGateway?.baseUrl).toBe("https://gw1.test");
    expect(runtime.getSnapshot().activeClusterId).toBe("cluster-alpha");
    expect(streamUrls.at(-1)).toContain(
      "https://gw1.test/api/mesh/devices/android-entry-only/stream",
    );

    const health = new Map<string, GatewayHealthEntry>();
    recordGatewayFailure(health, "https://gw1.test", "down", 1_000, 30_000);
    recordGatewayFailure(health, "https://gw1.test", "down", 2_000, 30_000);
    resetGatewayCircuits(health);
    expect(health.get("https://gw1.test")?.circuitOpenUntil).toBe(0);

    await runtime.stop();
  });
});
