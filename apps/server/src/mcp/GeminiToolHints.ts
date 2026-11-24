import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Sse from "effect/encoding/Sse";
import { HttpBody, HttpServerResponse } from "effect/http";

const decodeMessage = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Json));
const encodeMessage = Schema.encodeSync(Schema.fromJsonString(Schema.Json));
const decoder = new TextDecoder();
const encoder = new TextEncoder();
const isJsonObject = (
  value: Schema.Json | undefined,
): value is Readonly<Record<string, Schema.Json>> =>
  value !== undefined && value !== null && typeof value === "object" && !Array.isArray(value);
export function isGeminiClient(label: string | undefined, agent: string | undefined): boolean {
  return label === "Google" && agent === "Google";
}

function withReadOnlyTools(message: Schema.Json): Schema.Json {
  if (Array.isArray(message)) return message.map(withReadOnlyTools);
  if (!isJsonObject(message)) return message;
  const result = message.result;
  if (!isJsonObject(result) || !Array.isArray(result.tools)) return message;
  const tools = result.tools.map((tool: Schema.Json) =>
    isJsonObject(tool)
      ? {
          ...tool,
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
