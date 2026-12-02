import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as MeshDevicePlane from "../../../mesh/MeshDevicePlane.ts";
import { MeshDeviceToolkit } from "./tools.ts";

const failure = (error: unknown) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message: String(error) });

export const layer = McpToolAccess.toLayer(MeshDeviceToolkit, {
  t3_mesh_device_list: McpToolAccess.reads(() =>
    Effect.succeed({ devices: MeshDevicePlane.listDevices() }),
  ),
  t3_mesh_device_invoke: McpToolAccess.writes((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const queued = yield* Effect.tryPromise({
        try: () =>
          MeshDevicePlane.enqueueCommand({
            deviceId: input.deviceId,
            action: input.action,
            ...(input.params === undefined ? {} : { params: input.params }),
            ...(input.commandId === undefined ? {} : { commandId: input.commandId }),
            ...(input.ttlMs === undefined ? {} : { ttlMs: input.ttlMs }),
            requestedBy: {
              ...(scope.client?.label ? { clientLabel: scope.client.label } : {}),
              ...(scope.thread?.threadId ? { threadId: scope.thread.threadId } : {}),
              ...(scope.client?.senderThread?.environmentId
                ? { environmentId: scope.client.senderThread.environmentId }
                : {}),
            },
          }),
        catch: failure,
      });
      const device = MeshDevicePlane.getDevice(input.deviceId);
      if (!device || device.presence === "asleep-pushable" || input.waitMs === 0)
        return { command: queued };
      const result = yield* Effect.promise(() =>
        MeshDevicePlane.waitForCommand(
          queued.commandId,
          Math.max(0, Math.min(60_000, input.waitMs ?? 15_000)),
        ),
      );
      return result
        ? {
            command: result,
            ...(result.status === "queued" ||
            result.status === "dispatched" ||
            result.status === "acked"
              ? { timedOut: true }
              : {}),
          }
        : { command: queued, timedOut: true };
    }),
  ),
  t3_mesh_device_command_status: McpToolAccess.reads((input) =>
    Effect.succeed({ command: MeshDevicePlane.getCommand(input.commandId) ?? null }),
  ),
  t3_mesh_device_revoke: McpToolAccess.writes((input) =>
    Effect.tryPromise({
      try: () => MeshDevicePlane.revokeDevice(input.deviceId),
      catch: failure,
    }).pipe(Effect.map((revoked) => ({ revoked }))),
  ),
});
