// @effect-diagnostics nodeBuiltinImport:off - This server exposes a private, ephemeral loopback stream.
import * as NodeHttp from "node:http";
import { CodexNativeTool, type CodexNativeTool as NativeToolDefinition } from "@t3tools/contracts";
import type * as NodeNet from "node:net";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";

const decodeTool = Schema.decodeUnknownOption(CodexNativeTool);

export type CodexResponsesTool = NativeToolDefinition;
export type CodexResponsesArguments = Readonly<Record<string, Schema.Json>> | string;

interface RelayRequest {
  readonly input?: readonly {
    readonly type?: string;
    readonly call_id?: string;
    readonly output?: Schema.Json;
    readonly tools?: readonly unknown[];
  }[];
  readonly tools?: readonly unknown[];
}

export type CodexResponsesInvocation = {
  readonly callId: string;
  readonly name: string;
  readonly arguments: CodexResponsesArguments;
};

export interface CodexResponsesTurn {
  readonly invocation?: CodexResponsesInvocation;
  readonly completion: Deferred.Deferred<void>;
  tools?: ReadonlyArray<CodexResponsesTool>;
  output?: Schema.Json;
  error?: string;
}

export class CodexResponsesRelayError extends Schema.TaggedError<CodexResponsesRelayError>()(
  "CodexResponsesRelayError",
  { message: Schema.String, cause: Schema.optionalKey(Schema.Defect()) },
) {}

const decodeRequest = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Json));

function toolsFrom(body: RelayRequest): ReadonlyArray<CodexResponsesTool> {
  const tools = body.tools ?? body.input?.find((item) => item.type === "additional_tools")?.tools;
  return Array.isArray(tools)
    ? tools.flatMap((tool) => {
        const decoded = decodeTool(tool);
        return decoded._tag === "Some" ? [decoded.value] : [];
      })
    : [];
}

function fail(response: NodeHttp.ServerResponse, status: number, message: string) {
  response.writeHead(status, { "content-type": "application/json" });
  response.end(JSON.stringify({ error: { message } }));
}

function sendResponse(
  response: NodeHttp.ServerResponse,
  responseId: string,
  item?: Readonly<Record<string, unknown>>,
) {
  response.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache" });
  if (item !== undefined) {
    response.write("data: " + JSON.stringify({ type: "response.output_item.done", item }) + "\n\n");
  }
  response.end(
    "data: " +
      JSON.stringify({ type: "response.completed", response: { id: responseId } }) +
      "\n\n",
  );
}

const DEFAULT_CODEX_RELAY_MAX_BODY_BYTES = 384 * 1024 * 1024;

function resolveMaxRelayBodyBytes(): number {
  const raw = process.env.T3_CODEX_RELAY_MAX_BODY_BYTES?.trim();
  if (!raw) return DEFAULT_CODEX_RELAY_MAX_BODY_BYTES;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed >= 1024 * 1024
    ? parsed
    : DEFAULT_CODEX_RELAY_MAX_BODY_BYTES;
}

async function requestBody(request: NodeHttp.IncomingMessage): Promise<RelayRequest> {
  const maxBytes = resolveMaxRelayBodyBytes();
  const chunks: Buffer[] = [];
  let bytes = 0;
  for await (const chunk of request) {
    chunks.push(chunk);
    bytes += chunk.length;
    if (bytes > maxBytes) {
      const limitMiB = (maxBytes / (1024 * 1024)).toFixed(1);
      const seenMiB = (bytes / (1024 * 1024)).toFixed(2);
      throw new Error(
        `The Codex tool request is too large (${seenMiB} MiB exceeded ${limitMiB} MiB relay ceiling; configurable via T3_CODEX_RELAY_MAX_BODY_BYTES).`,
      );
    }
  }
  const value = decodeRequest(Buffer.concat(chunks).toString("utf8"));
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("Codex sent an invalid Responses request.");
  }
  return value as RelayRequest;
}

function routeTurn(
  turn: CodexResponsesTurn,
  body: RelayRequest,
  response: NodeHttp.ServerResponse,
  responseId: string,
) {
  const { invocation } = turn;
  if (turn.tools === undefined) {
    turn.tools = toolsFrom(body);
    if (invocation === undefined) {
      sendResponse(response, responseId);
      return;
    }
    const tool = turn.tools.find(({ name }) => name === invocation.name);
    if (
      tool === undefined ||
      (tool.type === "custom") !== (typeof invocation.arguments === "string")
    ) {
      throw new Error(
        "This Codex version does not expose the requested tool with those arguments.",
      );
    }
    const common = {
      id: (tool.type === "custom" ? "ctc_" : "fc_") + invocation.callId,
      call_id: invocation.callId,
      name: invocation.name,
      status: "completed",
    };
    sendResponse(
      response,
      responseId,
      tool.type === "custom"
        ? { ...common, type: "custom_tool_call", input: invocation.arguments }
        : { ...common, type: "function_call", arguments: JSON.stringify(invocation.arguments) },
    );
    return;
  }

  if (invocation !== undefined) {
    const output = body.input?.find(
      (item) =>
        item.call_id === invocation.callId &&
        (item.type === "function_call_output" || item.type === "custom_tool_call_output"),
    );
    if (output?.output === undefined)
      throw new Error("Codex omitted the result of this tool call.");
    turn.output = output.output;
  }
  sendResponse(response, responseId);
}

export const makeCodexResponsesRelay = Effect.fn("makeCodexResponsesRelay")(function* () {
  const random = yield* SecureRandom.SecureRandom;
  const token = yield* random
    .randomBytes(32)
    .pipe(Effect.map((value) => Buffer.from(value).toString("base64url")));
  const active = new Map<string, CodexResponsesTurn>();
  let nextResponseId = 0;

  const server = yield* Effect.acquireRelease(
    Effect.callback<NodeHttp.Server, CodexResponsesRelayError>((resume) => {
      const socket = NodeHttp.createServer((request, response) => {
        if (request.method !== "POST" || request.url !== "/v1/responses") {
          fail(response, 404, "Unknown Codex Responses route.");
          return;
        }
        if (request.headers.authorization !== "Bearer " + token) {
          fail(response, 401, "Unknown Codex tool process.");
          return;
        }
        const id = request.headers["thread-id"];
        const turn = typeof id === "string" ? active.get(id) : undefined;
        if (turn === undefined) {
          fail(response, 409, "There is no active Codex tool call for this thread.");
          return;
        }
        void requestBody(request)
          .then((body) => routeTurn(turn, body, response, "resp_" + ++nextResponseId))
          .catch((error: unknown) => {
            const message = error instanceof Error ? error.message : String(error);
            turn.error = message;
            if (response.headersSent) response.destroy();
            else fail(response, 400, message);
          });
      });
      const onError = (cause: Error) =>
        resume(Effect.fail(new CodexResponsesRelayError({ message: cause.message, cause })));
      socket.once("error", onError);
      socket.listen(0, "127.0.0.1", () => {
        socket.off("error", onError);
        resume(Effect.succeed(socket));
      });
      return Effect.sync(() => {
        socket.close();
      });
    }),
    (socket) =>
      Effect.callback<void>((resume) => {
        socket.close(() => resume(Effect.void));
        socket.closeAllConnections();
      }),
  );
  return {
    url: "http://127.0.0.1:" + (server.address() as NodeNet.AddressInfo).port + "/v1",
    token,
    active,
  };
});
