import * as Schema from "effect/Schema";
import { EnvironmentId, TrimmedNonEmptyString } from "./baseSchemas.ts";

export const MeshCodexApiRecipient = Schema.Struct({
  environmentId: EnvironmentId,
  publicKey: TrimmedNonEmptyString.check(Schema.isMaxLength(1024)),
});
export type MeshCodexApiRecipient = typeof MeshCodexApiRecipient.Type;

export const MeshCodexApiEnvelope = Schema.Struct({
  sealed: TrimmedNonEmptyString.check(Schema.isMaxLength(32_768)),
});
export type MeshCodexApiEnvelope = typeof MeshCodexApiEnvelope.Type;

export const MeshCodexApiUpdate = Schema.Union([
  Schema.Struct({
    operation: Schema.Literal("save"),
    baseUrl: Schema.String.check(Schema.isMaxLength(2048)),
    apiKey: Schema.RedactedFromValue(TrimmedNonEmptyString.check(Schema.isMaxLength(8192))),
  }),
  Schema.Struct({ operation: Schema.Literal("remove") }),
]);
export type MeshCodexApiUpdate = typeof MeshCodexApiUpdate.Type;
