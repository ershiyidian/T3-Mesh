import * as Effect from "effect/Effect";

import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as McpToolExposure from "../../McpToolExposure.ts";
import { ToolSearchToolkit } from "./tools.ts";

export const layer = McpToolAccess.toLayer(ToolSearchToolkit, {
  tool_search: McpToolAccess.reads(({ query }) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const sessionKey =
        scope.thread?.providerSessionId ?? scope.client?.sessionId ?? scope.requestNamespace;
      const exposure = yield* McpToolExposure.McpToolExposure;
      return { tools: yield* exposure.search(sessionKey, query) };
    }),
  ),
});
