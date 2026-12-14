import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as CodexSchema from "../_generated/schema.gen.ts";

export const V2EnvironmentAddParams__EnvironmentSkillsParams = Schema.Struct({
  required: Schema.optionalKey(Schema.Union([Schema.Array(Schema.String), Schema.Null])),
});
export type V2EnvironmentAddParams__EnvironmentSkillsParams =
  typeof V2EnvironmentAddParams__EnvironmentSkillsParams.Type;

export const V2EnvironmentAddParams = Schema.Struct({
  authBearerToken: Schema.optionalKey(Schema.Union([Schema.String, Schema.Null])),
  connectTimeoutMs: Schema.optionalKey(
    Schema.Union([
      Schema.Number.annotate({ format: "uint64" })
        .check(Schema.isInt().annotate({ expected: "an integer" }))
        .check(
          Schema.isGreaterThanOrEqualTo(0).annotate({
            expected: "a value greater than or equal to 0",
          }),
        ),
      Schema.Null,
    ]),
  ),
  environmentId: Schema.String,
  execServerUrl: Schema.String,
  skills: Schema.optionalKey(
    Schema.Union([V2EnvironmentAddParams__EnvironmentSkillsParams, Schema.Null]),
  ),
  websocketRequestId: Schema.optionalKey(Schema.Union([Schema.String, Schema.Null])),
}).annotate({ title: "EnvironmentAddParams" });
export type V2EnvironmentAddParams = typeof V2EnvironmentAddParams.Type;

export const V2EnvironmentAddResponse = Schema.Struct({}).annotate({
  title: "EnvironmentAddResponse",
});
export type V2EnvironmentAddResponse = typeof V2EnvironmentAddResponse.Type;

export const V2ThreadEnvironmentAttachParams = Schema.Struct({
  cwd: Schema.String,
  environmentId: Schema.String,
  threadId: Schema.String,
  turnId: Schema.String,
}).annotate({ title: "ThreadEnvironmentAttachParams" });
export type V2ThreadEnvironmentAttachParams = typeof V2ThreadEnvironmentAttachParams.Type;

export const V2ThreadEnvironmentAttachResponse = Schema.Struct({}).annotate({
  title: "ThreadEnvironmentAttachResponse",
});
export type V2ThreadEnvironmentAttachResponse = typeof V2ThreadEnvironmentAttachResponse.Type;

export const V2ThreadStartParams = CodexSchema.V2ThreadStartParams.pipe(
  Schema.fieldsAssign({
    environments: Schema.optionalKey(
      Schema.Union([
        Schema.Array(CodexSchema.V2ThreadStartParams__TurnEnvironmentParams),
        Schema.Null,
      ]),
    ),
  }),
);
export type V2ThreadStartParams = typeof V2ThreadStartParams.Type;

export const V2TurnStartParams = CodexSchema.V2TurnStartParams.pipe(
  Schema.fieldsAssign({
    collaborationMode: Schema.optionalKey(CodexSchema.ClientRequest__CollaborationMode),
    additionalContext: Schema.optionalKey(
      Schema.Record(Schema.String, CodexSchema.V2TurnStartParams__AdditionalContextEntry),
    ),
    cyberAccessProgram: Schema.optionalKey(CodexSchema.V2TurnStartParams__CyberAccessProgram),
    environments: Schema.optionalKey(
      Schema.Union([
        Schema.Array(CodexSchema.V2TurnStartParams__TurnEnvironmentParams),
        Schema.Null,
      ]),
    ),
  }),
);
export type V2TurnStartParams = typeof V2TurnStartParams.Type;

const isTurnStatus = Schema.is(CodexSchema.V2TurnCompletedNotification__TurnStatus);
const isTurnItemsView = Schema.is(CodexSchema.V2TurnCompletedNotification__TurnItemsView);
const decodeTurnItemOption = Schema.decodeUnknownOption(
  CodexSchema.V2TurnCompletedNotification__ThreadItem,
);
const decodeTurnErrorOption = Schema.decodeUnknownOption(
  CodexSchema.V2TurnCompletedNotification__TurnError,
);
const decodeCodexErrorInfoOption = Schema.decodeUnknownOption(
  CodexSchema.V2TurnCompletedNotification__CodexErrorInfo,
);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function optionalNullableInt(value: unknown): number | null | undefined {
  if (value === null) return null;
  if (typeof value === "number" && Number.isInteger(value)) return value;
  return undefined;
}

function decodeResilientTurnError(
  value: unknown,
): CodexSchema.V2TurnCompletedNotification__TurnError | null | undefined {
  if (value === null) return null;
  if (!isRecord(value)) return undefined;
  const strict = decodeTurnErrorOption(value);
  if (Option.isSome(strict)) return strict.value;
  if (typeof value.message !== "string") return undefined;
  const additionalDetails =
    typeof value.additionalDetails === "string" || value.additionalDetails === null
      ? value.additionalDetails
      : undefined;
  let codexErrorInfo: CodexSchema.V2TurnCompletedNotification__CodexErrorInfo | null | undefined;
  if (value.codexErrorInfo === null) {
    codexErrorInfo = null;
  } else if (value.codexErrorInfo !== undefined) {
    const decodedInfo = decodeCodexErrorInfoOption(value.codexErrorInfo);
    if (Option.isSome(decodedInfo)) {
      codexErrorInfo = decodedInfo.value;
    }
  }
  return {
    message: value.message,
    ...(additionalDetails !== undefined ? { additionalDetails } : {}),
    ...(codexErrorInfo !== undefined ? { codexErrorInfo } : {}),
  };
}

export function decodeResilientTurnCompletedNotification(
  params: unknown,
): Option.Option<CodexSchema.V2TurnCompletedNotification> {
  if (!isRecord(params) || typeof params.threadId !== "string" || !isRecord(params.turn)) {
    return Option.none();
  }
  const rawTurn = params.turn;
  if (typeof rawTurn.id !== "string" || typeof rawTurn.status !== "string") {
    return Option.none();
  }
  const status = isTurnStatus(rawTurn.status) ? rawTurn.status : "failed";
  let error = decodeResilientTurnError(rawTurn.error);
  if (status !== rawTurn.status && error == null) {
    error = { message: "Unrecognized Codex turn status" };
  }
  const items: Array<CodexSchema.V2TurnCompletedNotification__ThreadItem> = [];
  if (Array.isArray(rawTurn.items)) {
    for (const rawItem of rawTurn.items) {
      const decodedItem = decodeTurnItemOption(rawItem);
      if (Option.isSome(decodedItem)) {
        items.push(decodedItem.value);
      }
    }
  }
  const completedAt = optionalNullableInt(rawTurn.completedAt);
  const durationMs = optionalNullableInt(rawTurn.durationMs);
  const startedAt = optionalNullableInt(rawTurn.startedAt);
  return Option.some({
    threadId: params.threadId,
    turn: {
      id: rawTurn.id,
      status,
      items,
      ...(completedAt !== undefined ? { completedAt } : {}),
      ...(durationMs !== undefined ? { durationMs } : {}),
      ...(startedAt !== undefined ? { startedAt } : {}),
      ...(error !== undefined ? { error } : {}),
      ...(isTurnItemsView(rawTurn.itemsView) ? { itemsView: rawTurn.itemsView } : {}),
    },
  });
}
