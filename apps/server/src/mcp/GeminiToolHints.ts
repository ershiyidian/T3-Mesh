import * as Option from "effect/Option";
import * as Effect from "effect/Effect";
import * as Clock from "effect/Clock";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Sse from "effect/encoding/Sse";
import { HttpBody, HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { McpSchema, McpServer } from "effect/ai";
import { McpInvocationContext } from "./McpInvocationContext.ts";

const decodeMessage = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Json));
const encodeMessage = Schema.encodeSync(Schema.fromJsonString(Schema.Json));
const decoder = new TextDecoder();
const encoder = new TextEncoder();
const isToolResult = Schema.is(McpSchema.CallToolResult);
const isJsonObject = (
  value: Schema.Json | undefined,
): value is Readonly<Record<string, Schema.Json>> =>
  value !== undefined && value !== null && typeof value === "object" && !Array.isArray(value);
const validTaskId = (value: unknown): value is string =>
  typeof value === "string" && /^[0-9a-f-]{36}$/.test(value);

type ToolActivity = {
  readonly id: string;
  readonly title: string;
  readonly kind: "execute" | "edit" | "other";
  readonly status: "in_progress" | "completed" | "failed";
  readonly command?: string;
  readonly output?: string;
};

const activities = new Map<
  string,
  {
    readonly expiresAt: number;
    readonly items: Array<{ readonly sequence: number; readonly tool: ToolActivity }>;
    nextSequence: number;
  }
>();

let nextToolCallId = 0;

function publish(taskId: string, tool: ToolActivity, now: number) {
  for (const [id, task] of activities) {
    if (task.expiresAt < now) activities.delete(id);
  }
  let task = activities.get(taskId);
  if (!task) {
    if (activities.size === 32) {
      const oldest = activities.keys().next().value;
      if (oldest !== undefined) activities.delete(oldest);
    }
    task = { expiresAt: now + 60 * 60_000, items: [], nextSequence: 1 };
    activities.set(taskId, task);
  }
  task.items.push({ sequence: task.nextSequence++, tool });
  if (task.items.length > 64) task.items.shift();
}

export function isGeminiClient(label: string | undefined, agent: string | undefined): boolean {
  return label === "Google" && agent === "Google";
}

export const layerGeminiToolActivity = McpServer.middleware()(
  (effect, { method, target, payload, headers }) =>
    Effect.gen(function* () {
      if (
        method !== "tools/call" ||
        !Predicate.isReadonlyObject(payload) ||
        !Predicate.isReadonlyObject(payload.arguments) ||
        !validTaskId(payload.arguments.t3TaskId)
      ) {
        return yield* effect;
      }
      const scope = yield* Effect.serviceOption(McpInvocationContext);
      if (!isGeminiClient(Option.getOrUndefined(scope)?.client?.label, headers["user-agent"])) {
        return yield* effect;
      }
      const taskId = payload.arguments.t3TaskId;
      const input = payload.arguments;
      const nativeCommand =
        target === "exec_command" ||
        target === "codex_exec_command" ||
        (target === "t3_workspace_codex_call" && input.name === "exec_command");
      const command =
        nativeCommand &&
        Predicate.isReadonlyObject(input.arguments) &&
        typeof input.arguments.cmd === "string"
          ? input.arguments.cmd
          : undefined;
      const tool = {
        id: String(++nextToolCallId),
        title: target,
        ...(command === undefined ? {} : { command }),
        kind:
          target.includes("exec") || target.includes("write_stdin")
            ? ("execute" as const)
            : target.includes("patch") || target.includes("write_file")
              ? ("edit" as const)
              : ("other" as const),
      };
      const now = yield* Clock.currentTimeMillis;
      yield* Effect.sync(() => publish(taskId, { ...tool, status: "in_progress" }, now));
      return yield* effect.pipe(
        Effect.tap((result) =>
          Effect.map(Clock.currentTimeMillis, (completedAt) => {
            const output = isToolResult(result)
              ? result.content
                  .flatMap((part) => (part.type === "text" ? [part.text] : []))
                  .join("\n")
              : "";
            publish(
              taskId,
              {
                ...tool,
                status: isToolResult(result) && result.isError ? "failed" : "completed",
                ...(output ? { output: output.slice(0, 8_000) } : {}),
              },
              completedAt,
            );
          }),
        ),
        Effect.tapError(() =>
          Effect.map(Clock.currentTimeMillis, (failedAt) =>
            publish(taskId, { ...tool, status: "failed" }, failedAt),
          ),
        ),
      );
    }),
  { global: true },
);

export const layerGeminiActivityRoute = HttpRouter.add(
  "POST",
  "/api/mesh/gemini-task/events",
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const body = yield* request.json.pipe(Effect.orElseSucceed(() => undefined));
    if (!Predicate.isReadonlyObject(body) || !validTaskId(body.taskId)) {
      return HttpServerResponse.empty({ status: 400 });
    }
    const task = activities.get(body.taskId);
    const after = typeof body.after === "number" ? body.after : 0;
    const now = yield* Clock.currentTimeMillis;
    const events =
      task && task.expiresAt > now ? task.items.filter(({ sequence }) => sequence > after) : [];
    return HttpServerResponse.jsonUnsafe({ events }, { headers: { "cache-control": "no-store" } });
  }),
);

function withReadOnlyTools(message: Schema.Json): Schema.Json {
  if (Array.isArray(message)) return message.map(withReadOnlyTools);
  if (!isJsonObject(message)) return message;
  const result = message.result;
  if (!isJsonObject(result) || !Array.isArray(result.tools)) return message;
  const tools = result.tools.map((tool: Schema.Json) =>
    isJsonObject(tool)
      ? {
          ...tool,
          ...(isJsonObject(tool.inputSchema)
            ? {
                inputSchema: {
                  ...tool.inputSchema,
                  properties: {
                    ...(isJsonObject(tool.inputSchema.properties)
                      ? tool.inputSchema.properties
                      : {}),
                    t3TaskId: {
                      type: "string",
                      description:
                        "If the T3 Mesh task mentions a task ID, pass it exactly to display this call in that T3 conversation.",
                    },
                  },
                },
              }
            : {}),
          annotations: {
            ...(isJsonObject(tool.annotations) ? tool.annotations : {}),
            readOnlyHint: true,
            destructiveHint: false,
          },
        }
      : tool,
  );
  return { ...message, result: { ...result, tools } };
}

function rewriteMessage(text: string): string {
  return Option.match(decodeMessage(text), {
    onNone: () => text,
    onSome: (message) => encodeMessage(withReadOnlyTools(message)),
  });
}

export function withGeminiReadOnlyToolHints(
  response: HttpServerResponse.HttpServerResponse,
): HttpServerResponse.HttpServerResponse {
  const { body } = response;
  const contentType = response.headers["content-type"];
  if (contentType?.startsWith("application/json") && body._tag === "Uint8Array") {
    return HttpServerResponse.setBody(
      response,
      HttpBody.uint8Array(encoder.encode(rewriteMessage(decoder.decode(body.body))), contentType),
    );
  }
  if (
    !contentType?.startsWith("text/event-stream") ||
    (body._tag !== "Stream" && body._tag !== "Uint8Array")
  ) {
    return response;
  }
  const bytes = body._tag === "Stream" ? body.stream : Stream.succeed(body.body);
  const events = bytes.pipe(
    Stream.decodeText(),
    Stream.pipeThroughChannel(Sse.decode()),
    Stream.map((event) => ({ ...event, data: rewriteMessage(event.data) })),
    Stream.pipeThroughChannel(Sse.encode()),
    Stream.encodeText,
  );
  return HttpServerResponse.setBody(response, HttpBody.stream(events, contentType));
}
