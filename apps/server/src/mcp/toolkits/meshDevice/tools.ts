import {
  MeshDeviceCapability,
  MeshDeviceCommand,
  MeshDeviceDescriptor,
  OrchestratorMcpFailure,
} from "@t3tools/contracts";
import { Tool, Toolkit } from "effect/ai";
import * as Schema from "effect/Schema";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";

const DeviceList = Tool.make("t3_mesh_device_list", {
  description:
    "List registered mobile-edge devices and their current presence, capabilities, and granted scopes.",
  parameters: Schema.Struct({
    t3TaskId: Schema.optionalKey(Schema.String),
  }),
  success: Schema.Struct({ devices: Schema.Array(MeshDeviceDescriptor) }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
  ],
}).annotate(Tool.Readonly, true);

const DeviceInvoke = Tool.make("t3_mesh_device_invoke", {
  description:
    "Queue an action on an authorized mobile-edge device. Sensitive actions may require approval on the device.",
  parameters: Schema.Struct({
    deviceId: Schema.String,
    action: MeshDeviceCapability,
    params: Schema.optionalKey(Schema.Record(Schema.String, Schema.Unknown)),
    commandId: Schema.optionalKey(Schema.String),
    ttlMs: Schema.optionalKey(Schema.Number),
    waitMs: Schema.optionalKey(Schema.Number),
  }),
  success: Schema.Struct({
    command: MeshDeviceCommand,
    timedOut: Schema.optionalKey(Schema.Boolean),
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
  ],
}).annotate(Tool.Destructive, true);

const DeviceCommandStatus = Tool.make("t3_mesh_device_command_status", {
  description: "Read the current state and result of a mobile-device command by commandId.",
  parameters: Schema.Struct({ commandId: Schema.String }),
  success: Schema.Struct({ command: Schema.NullOr(MeshDeviceCommand) }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
  ],
}).annotate(Tool.Readonly, true);

const DeviceRevoke = Tool.make("t3_mesh_device_revoke", {
  description: "Revoke a mobile-edge device credential and close its active command session.",
  parameters: Schema.Struct({ deviceId: Schema.String }),
  success: Schema.Struct({ revoked: Schema.Boolean }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
  ],
}).annotate(Tool.Destructive, true);

export const MeshDeviceToolkit = Toolkit.make(
  DeviceList,
  DeviceInvoke,
  DeviceCommandStatus,
  DeviceRevoke,
);
