import * as GeneratedMeta from "./_generated/meta.gen.ts";
import * as ExperimentalSchema from "./_internal/experimental.ts";

export {
  CLIENT_NOTIFICATION_METHODS,
  CLIENT_NOTIFICATION_PARAMS,
  SERVER_NOTIFICATION_METHODS,
  SERVER_NOTIFICATION_PARAMS,
  SERVER_REQUEST_METHODS,
  SERVER_REQUEST_PARAMS,
  SERVER_REQUEST_RESPONSES,
} from "./_generated/meta.gen.ts";

export type {
  ClientNotificationMethod,
  ClientNotificationParamsByMethod,
  ServerNotificationMethod,
  ServerNotificationParamsByMethod,
  ServerRequestMethod,
  ServerRequestParamsByMethod,
  ServerRequestResponsesByMethod,
} from "./_generated/meta.gen.ts";

export const CLIENT_REQUEST_METHODS = {
  ...GeneratedMeta.CLIENT_REQUEST_METHODS,
  "environment/add": "environment/add",
  "thread/environment/attach": "thread/environment/attach",
} as const;

export type ClientRequestMethod = keyof typeof CLIENT_REQUEST_METHODS;

export interface ClientRequestParamsByMethod extends Omit<
  GeneratedMeta.ClientRequestParamsByMethod,
  "thread/start" | "turn/start"
> {
  readonly "environment/add": ExperimentalSchema.V2EnvironmentAddParams;
  readonly "thread/environment/attach": ExperimentalSchema.V2ThreadEnvironmentAttachParams;
  readonly "thread/start": ExperimentalSchema.V2ThreadStartParams;
  readonly "turn/start": ExperimentalSchema.V2TurnStartParams;
}

export interface ClientRequestResponsesByMethod
  extends GeneratedMeta.ClientRequestResponsesByMethod {
  readonly "environment/add": ExperimentalSchema.V2EnvironmentAddResponse;
  readonly "thread/environment/attach": ExperimentalSchema.V2ThreadEnvironmentAttachResponse;
}

export const CLIENT_REQUEST_PARAMS = {
  ...GeneratedMeta.CLIENT_REQUEST_PARAMS,
  "environment/add": ExperimentalSchema.V2EnvironmentAddParams,
  "thread/environment/attach": ExperimentalSchema.V2ThreadEnvironmentAttachParams,
  "thread/start": ExperimentalSchema.V2ThreadStartParams,
  "turn/start": ExperimentalSchema.V2TurnStartParams,
} as const;

export const CLIENT_REQUEST_RESPONSES = {
  ...GeneratedMeta.CLIENT_REQUEST_RESPONSES,
  "environment/add": ExperimentalSchema.V2EnvironmentAddResponse,
  "thread/environment/attach": ExperimentalSchema.V2ThreadEnvironmentAttachResponse,
} as const;
