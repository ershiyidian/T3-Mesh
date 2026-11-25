import { assert, it } from "@effect/vitest";

import { ProviderInstanceId } from "@t3tools/contracts";
import { createModelSelection } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";

import { getCodexServiceTierOptionValue } from "./codexModelOptions.ts";
import { buildCodexTurnStartParams } from "./orchestration-v2/Adapters/CodexAdapterV2.ts";

it("keeps legacy persisted fast mode selections working", () => {
  const selection = createModelSelection(ProviderInstanceId.make("codex"), "gpt-5.4", [
    { id: "fastMode", value: true },
  ]);

  assert.equal(getCodexServiceTierOptionValue(selection), "fast");
});

it.effect("passes the selected speed to API turns and omits it for ChatGPT sharing", () =>
  Effect.gen(function* () {
    const selection = createModelSelection(ProviderInstanceId.make("codex"), "gpt-6.1-terra", [
      { id: "serviceTier", value: "priority" },
    ]);
    const params = {
      nativeThreadId: "test-thread",
      codexInput: [{ type: "text" as const, text: "Hello" }],
      runtimePolicy: {
        runtimeMode: "full-access" as const,
        interactionMode: "default" as const,
        cwd: null,
      },
      modelSelection: selection,
    };
    const api = yield* buildCodexTurnStartParams({ ...params, omitServiceTier: false });
    const shared = yield* buildCodexTurnStartParams({ ...params, omitServiceTier: true });
    assert.equal(api.serviceTier, "priority");
    assert.isUndefined(shared.serviceTier);
  }),
);
