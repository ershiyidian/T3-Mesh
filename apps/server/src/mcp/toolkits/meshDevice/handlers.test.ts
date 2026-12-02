// @effect-diagnostics nodeBuiltinImport:off globalDate:off
import * as NodeFS from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as McpToolAccessTestkit from "../../McpToolAccess.testkit.ts";
import * as MeshDevicePlane from "../../../mesh/MeshDevicePlane.ts";
import * as MeshDeviceHandlers from "./handlers.ts";
import { MeshDeviceToolkit } from "./tools.ts";

it.effect("waits for a live command result and returns sleeping-device commands queued", () =>
  Effect.gen(function* () {
    const directory = yield* Effect.promise(() =>
      NodeFS.mkdtemp(NodePath.join(NodeOS.tmpdir(), "mesh-device-mcp-")),
    );
    yield* Effect.addFinalizer(() =>
      Effect.promise(() => NodeFS.rm(directory, { recursive: true, force: true })),
    );
    MeshDevicePlane.configureMeshDevicePlane(directory, {
      gatewayId: "gateway-mcp",
      fetcher: async () => new Response(null, { status: 202 }),
    });
    const threadId = ThreadId.make("thread:mesh-device-mcp");
    const dependencies = Layer.mergeAll(
      Layer.succeed(McpInvocationContext.McpInvocationContext, {
        environmentId: EnvironmentId.make("environment:mesh-device-mcp"),
        requestNamespace: "provider:mesh-device-mcp",
        thread: {
          threadId,
          providerSessionId: "provider:mesh-device-mcp",
          providerInstanceId: ProviderInstanceId.make("codex"),
        },
        client: undefined,
        capabilities: new Set(["orchestration" as const]),
        issuedAt: 0,
      }),
      McpToolAccessTestkit.liveThreadsLayer,
    );
    const provider = McpToolAccess.HandlersLayer.layer(MeshDeviceHandlers.layer).pipe(
      Layer.provideMerge(dependencies),
    );
    const toolkit = yield* MeshDeviceToolkit.pipe(Effect.provide(provider));
    const call = (params: Parameters<typeof toolkit.handle<"t3_mesh_device_invoke">>[1]) =>
      toolkit
        .handle("t3_mesh_device_invoke", params)
        .pipe(Stream.unwrap, Stream.runCollect, Effect.provide(dependencies));
    yield* Effect.promise(() =>
      MeshDevicePlane.registerDevice({
        deviceId: "live-device",
        label: "Live tablet",
        platform: "android",
        capabilities: ["device.status"],
        grantedScopes: ["device.status"],
      }),
    );
    let resolveQueued!: (commandId: string) => void;
    const queued = new Promise<string>((resolve) => {
      resolveQueued = resolve;
    });
    const unsubscribe = MeshDevicePlane.subscribeCommands("live-device", (command) =>
      resolveQueued(command.commandId),
    );
    const waiting = yield* call({
      deviceId: "live-device",
      action: "device.status",
      commandId: "waited-command",
      waitMs: 15_000,
    }).pipe(Effect.forkChild);
    yield* Effect.promise(() => queued);
    yield* Effect.promise(() =>
      MeshDevicePlane.completeCommand("live-device", "waited-command", {
        status: "completed",
        result: { battery: 91 },
      }),
    );
    const waited = yield* Fiber.join(waiting);
    unsubscribe();
    expect(waited.at(-1)?.result).toMatchObject({
      command: { commandId: "waited-command", status: "completed", result: { battery: 91 } },
    });

    yield* Effect.promise(() =>
      MeshDevicePlane.registerDevice({
        deviceId: "sleeping-device",
        label: "Sleeping tablet",
        platform: "android",
        capabilities: ["device.status"],
        grantedScopes: ["device.status"],
        pushChannel: {
          kind: "unifiedpush",
          endpoint: "https://push.example/device",
          updatedAt: 0,
        },
      }),
    );
    yield* Effect.promise(() => MeshDevicePlane.setDeviceAsleep("sleeping-device"));
    const sleeping = yield* call({
      deviceId: "sleeping-device",
      action: "device.status",
      commandId: "queued-command",
      waitMs: 15_000,
    });
    expect(sleeping.at(-1)?.result).toMatchObject({
      command: { commandId: "queued-command", status: "queued" },
    });
    yield* Effect.promise(() => MeshDevicePlane.flushMeshDevicePersistence());
  }),
);
