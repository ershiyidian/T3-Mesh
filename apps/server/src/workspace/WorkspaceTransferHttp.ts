import * as Effect from "effect/Effect";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { layerPeerTransferAuthMiddleware } from "../mcp/McpHttpServer.ts";
import { requestUrl } from "../requestUrl.ts";
import * as Transfers from "./WorkspaceTransfer.ts";

const decodeFile = Schema.decodeUnknownOption(Transfers.WorkspaceTransferFile);
const decodeIdentity = Schema.decodeUnknownOption(Transfers.WorkspaceTransferIdentity);

const route = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const scope = yield* McpInvocationContext.McpInvocationContext;
  if (scope.client?.linked !== true) return HttpServerResponse.empty({ status: 403 });
  const url = Option.getOrUndefined(requestUrl(request));
  const file = decodeFile({
    projectId: url?.searchParams.get("projectId"),
    relativePath: url?.searchParams.get("relativePath"),
  });
  if (Option.isNone(file))
    return HttpServerResponse.text("Invalid project or relative path.", { status: 400 });
  const transfers = yield* Transfers.WorkspaceTransfer;
  const identityHeader = request.headers[Transfers.workspaceTransferOperationHeader];
  if (request.method === "GET" && identityHeader === undefined) {
    const body = yield* transfers.read(file.value);
    return HttpServerResponse.stream(body.stream, {
      contentType: "application/octet-stream",
      contentLength: body.byteLength,
      headers: {
        "cache-control": "no-store, no-transform",
        [Transfers.workspaceTransferLengthHeader]: String(body.byteLength),
      },
    });
  }

  const limits = McpInvocationContext.clientModeCeiling(scope.client);
  if (limits.runtimeMode !== "full-access" || limits.interactionMode !== "default") {
    return HttpServerResponse.text("The destination link needs full access to write files.", {
      status: 403,
    });
  }
  const identity = decodeIdentity(Buffer.from(identityHeader ?? "", "base64url").toString("utf8"));
  if (Option.isNone(identity)) {
    return HttpServerResponse.text("A transfer identity is required.", { status: 400 });
  }
  const caller = Transfers.encodeTransferKey([scope.requestNamespace, identity.value.caller]);
  const { requestId } = identity.value;
  const operation = Transfers.encodeTransferKey([
    file.value.projectId,
    file.value.relativePath,
    identity.value.operation,
  ]);
  if (request.method === "GET") {
    const saved = yield* transfers.receipt(caller, requestId, operation);
    return saved === undefined
      ? HttpServerResponse.empty({ status: 204 })
      : HttpServerResponse.jsonUnsafe(saved);
  }
  const byteLength = Transfers.transferByteLength(
    request.headers[Transfers.workspaceTransferLengthHeader],
  );
  if (byteLength === undefined)
    return HttpServerResponse.text("A file size is required.", { status: 400 });
  const bodyPull = yield* Stream.toPull(request.stream);
  const result = yield* transfers.receive(
    file.value,
    { caller, requestId, operation },
    { byteLength, stream: Stream.fromPull(Effect.succeed(bodyPull)) },
  );
  return HttpServerResponse.jsonUnsafe(result);
}).pipe(
  Effect.catch((error) => Effect.succeed(HttpServerResponse.text(error.message, { status: 400 }))),
);

export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const transfers = yield* Transfers.WorkspaceTransfer;
    const handle = route.pipe(Effect.provideService(Transfers.WorkspaceTransfer, transfers));
    return Layer.mergeAll(
      HttpRouter.add("GET", Transfers.workspaceFileTransferPath, handle),
      HttpRouter.add("PUT", Transfers.workspaceFileTransferPath, handle),
    ).pipe(Layer.provide(layerPeerTransferAuthMiddleware));
  }),
);
