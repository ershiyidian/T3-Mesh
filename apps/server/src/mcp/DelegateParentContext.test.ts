import { describe, expect, it } from "vite-plus/test";
import { buildParentConversationContext } from "./OrchestratorMcpService.ts";

describe("buildParentConversationContext", () => {
  it("includes the last 2 completed user/assistant turns plus the current unanswered user message, excluding tool calls", () => {
    const timeline = [
      { item: { type: "user_message", status: "completed", text: "Turn 1 user" } },
      { item: { type: "dynamic_tool", status: "completed", text: "tool output should be excluded" } },
      { item: { type: "assistant_message", status: "completed", text: "Turn 1 assistant" } },
      { item: { type: "user_message", status: "completed", text: "Turn 2 user" } },
      { item: { type: "assistant_message", status: "completed", text: "Turn 2 intermediate" } },
      { item: { type: "assistant_message", status: "completed", text: "Turn 2 final assistant" } },
      { item: { type: "user_message", status: "completed", text: "Turn 3 user" } },
      { item: { type: "reasoning", status: "completed", text: "secret thinking" } },
      { item: { type: "assistant_message", status: "completed", text: "Turn 3 final assistant" } },
      { item: { type: "user_message", status: "in_progress", text: "Current Turn 4 user" } },
      { item: { type: "assistant_message", status: "in_progress", text: "partial streaming reply" } },
    ];

    const result = buildParentConversationContext(timeline);
    expect(result).not.toBeNull();
    expect(result).not.toContain("Turn 1 user");
    expect(result).not.toContain("Turn 1 assistant");
    expect(result).not.toContain("tool output should be excluded");
    expect(result).not.toContain("Turn 2 intermediate");
    expect(result).not.toContain("secret thinking");
    expect(result).not.toContain("partial streaming reply");

    expect(result).toContain("## User\n\nTurn 2 user");
    expect(result).toContain("## Assistant\n\nTurn 2 final assistant");
    expect(result).toContain("## User\n\nTurn 3 user");
    expect(result).toContain("## Assistant\n\nTurn 3 final assistant");
    expect(result).toContain("## User (current turn)\n\nCurrent Turn 4 user");
  });

  it("includes the entire conversation when fewer than 2 completed turns exist", () => {
    const timeline = [
      { item: { type: "user_message", status: "completed", text: "Only prior user" } },
      { item: { type: "assistant_message", status: "completed", text: "Only prior assistant" } },
      { item: { type: "user_message", status: "in_progress", text: "Second user message" } },
    ];
    const result = buildParentConversationContext(timeline);
    expect(result).toContain("Only prior user");
    expect(result).toContain("Only prior assistant");
    expect(result).toContain("Second user message");
  });

  it("returns null when disabled (maxCompletedTurns = 0) or no dialogue exists", () => {
    expect(
      buildParentConversationContext([{ item: { type: "user_message", text: "hi" } }], 0),
    ).toBeNull();
    expect(
      buildParentConversationContext([{ item: { type: "dynamic_tool", text: "only tool" } }], 2),
    ).toBeNull();
  });
});
