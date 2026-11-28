import { describe, expect, it } from "vitest";
import {
  listActiveGeminiTurnBindings,
  registerGeminiTurnBinding,
  resolveGeminiTurnBinding,
  unregisterGeminiTurnBinding,
} from "./GeminiTurnBindings.ts";

describe("GeminiTurnBindings", () => {
  it("registers, resolves explicitly, falls back only when sole active, and unregisters cleanly", () => {
    // Clean slate
    for (const b of listActiveGeminiTurnBindings()) {
      unregisterGeminiTurnBinding(b.turnRefId);
    }

    registerGeminiTurnBinding({
      turnRefId: "turn-a",
      parentThreadId: "thread-a",
      ownerEnvironmentId: "env-laptop",
    });
    expect(resolveGeminiTurnBinding("turn-a")?.parentThreadId).toBe("thread-a");
    expect(resolveGeminiTurnBinding(undefined)?.parentThreadId).toBe("thread-a");

    registerGeminiTurnBinding({
      turnRefId: "turn-b",
      parentThreadId: "thread-b",
      ownerEnvironmentId: "env-s2",
    });
    // Ambiguous without explicit turnRefId when 2 turns are active
    expect(resolveGeminiTurnBinding(undefined)).toBeUndefined();
    expect(resolveGeminiTurnBinding("turn-b")?.parentThreadId).toBe("thread-b");

    unregisterGeminiTurnBinding("turn-a");
    unregisterGeminiTurnBinding("turn-b");
    expect(listActiveGeminiTurnBindings()).toHaveLength(0);
  });
});
