import {
  type EnvironmentId,
  OrchestratorMcpClientRequestId,
  OrchestratorMcpEnvironmentTarget,
  OrchestratorMcpFailure,
  ProjectId,
  ProjectReadFileInput,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";

import { LINK_EXPIRES_AT_HEADER, MODE_LIMIT_HEADER } from "../mcp/McpInvocationContext.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as WorkspaceFileSystem from "./WorkspaceFileSystem.ts";

export const workspaceFileTransferPath = "/api/mesh/workspace-file";
export const workspaceTransferOperationHeader = "t3-workspace-transfer";
export const workspaceTransferLengthHeader = "t3-workspace-file-size";

export const WorkspaceTransferFile = Schema.Struct({
  projectId: ProjectId,
  relativePath: ProjectReadFileInput.fields.relativePath,
});
const WorkspaceTransferTarget = Schema.Struct({
  ...WorkspaceTransferFile.fields,
  environmentId: OrchestratorMcpEnvironmentTarget,
});
export const WorkspaceTransferInput = Schema.Struct({
  source: WorkspaceTransferTarget,
  destination: WorkspaceTransferTarget,
  clientRequestId: OrchestratorMcpClientRequestId,
});
export const WorkspaceTransferResult = Schema.Struct({
  relativePath: Schema.String,
  byteLength: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
});
export const WorkspaceTransferIdentity = Schema.fromJsonString(
  Schema.Struct({
    caller: Schema.NonEmptyString,
    requestId: Schema.NonEmptyString,
    operation: Schema.NonEmptyString,
  }),
);
export const encodeTransferKey = Schema.encodeSync(
  Schema.fromJsonString(Schema.Array(Schema.String)),
);
const encodeIdentity = Schema.encodeSync(WorkspaceTransferIdentity);
const transferIdentityHeader = (identity: typeof WorkspaceTransferIdentity.Type) =>
  HttpClientRequest.setHeader(
    workspaceTransferOperationHeader,
    Buffer.from(encodeIdentity(identity)).toString("base64url"),
  );
type WorkspaceTransferFile = typeof WorkspaceTransferFile.Type;
type WorkspaceTransferTarget = typeof WorkspaceTransferTarget.Type;
type WorkspaceTransferInput = typeof WorkspaceTransferInput.Type;
type WorkspaceTransferResult = typeof WorkspaceTransferResult.Type;

const failure = (message: string, code: OrchestratorMcpFailure["code"] = "invalid_request") =>
  new OrchestratorMcpFailure({ code, message });
const localFailure = (error: { readonly message: string }) => failure(error.message);
const transferFailure = (error: { readonly message: string }) =>
  failure(error.message, "orchestration_error");

interface TransferBody<E> {
  readonly byteLength: number;
  readonly stream: Stream.Stream<Uint8Array, E>;
}

export function transferByteLength(header: string | undefined) {
  if (header === undefined || !/^\d+$/u.test(header)) return undefined;
  const bytes = Number(header);
  return Number.isSafeInteger(bytes) ? bytes : undefined;
}

const decodeTransferResult = Schema.decodeUnknownEffect(WorkspaceTransferResult);

const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const projects = yield* ProjectService.ProjectService;
  const files = yield* WorkspaceFileSystem.WorkspaceFileSystem;
  const sql = yield* SqlClient.SqlClient;
  const links = yield* PeerLinks.PeerLinks;
  const http = HttpClient.withScope(yield* HttpClient.HttpClient);

  const workspaceRoot = Effect.fn("WorkspaceTransfer.workspaceRoot")(function* (
    projectId: ProjectId,
  ) {
    const project = yield* projects.getById(projectId).pipe(Effect.mapError(transferFailure));
    if (Option.isNone(project)) return yield* failure("The project was not found.");
    return project.value.workspaceRoot;
  });

  const read = Effect.fn("WorkspaceTransfer.read")(function* (file: WorkspaceTransferFile) {
    const cwd = yield* workspaceRoot(file.projectId);
    const target = yield* files
      .resolveProjectRead({ cwd, relativePath: file.relativePath })
      .pipe(Effect.mapError(localFailure));
    const stat = yield* fs.stat(target.realTargetPath).pipe(Effect.mapError(localFailure));
    if (stat.type !== "File" || stat.size > BigInt(Number.MAX_SAFE_INTEGER)) {
      return yield* failure("The transfer source must be a regular file.");
    }
    return {
      byteLength: Number(stat.size),
      stream: fs.stream(target.realTargetPath).pipe(Stream.mapError(transferFailure)),
    };
  });

  const receipt = (caller: string, requestId: string, operation: string) =>
    sql<{ relative_path: string; byte_length: number; operation: string; complete: number }>`
      SELECT relative_path, byte_length, operation, complete FROM workspace_transfer_receipts
      WHERE caller = ${caller} AND request_id = ${requestId}
    `.pipe(
      Effect.mapError(transferFailure),
      Effect.flatMap(([row]) => {
        if (row === undefined) return Effect.undefined;
        if (row.operation !== operation)
          return Effect.fail(failure("This clientRequestId already names a different transfer."));
        if (row.complete !== 1)
          return Effect.fail(
            failure(
              "This transfer is publishing or was interrupted during publication. Check the destination before starting a new transfer.",
            ),
          );
        return Effect.succeed({ relativePath: row.relative_path, byteLength: row.byte_length });
      }),
    );

  const receive = Effect.fn("WorkspaceTransfer.receive")(function* <
    E extends { readonly message: string },
  >(
    file: WorkspaceTransferFile,
    identity: { readonly caller: string; readonly requestId: string; readonly operation: string },
    body: TransferBody<E>,
  ) {
    const { caller, requestId, operation } = identity;
    const previous = yield* receipt(caller, requestId, operation);
    if (previous !== undefined) return previous;
    const cwd = yield* workspaceRoot(file.projectId);
    const target = yield* files
      .resolveProjectWrite({ cwd, relativePath: file.relativePath })
      .pipe(Effect.mapError(localFailure));
    const directory = path.dirname(target.realTargetPath);
    yield* fs.makeDirectory(directory, { recursive: true }).pipe(Effect.mapError(localFailure));
    const staging = yield* fs
      .makeTempFileScoped({ directory, prefix: ".t3-transfer-" })
      .pipe(Effect.mapError(localFailure));
    let bytes = 0;
    yield* body.stream.pipe(
      Stream.takeWhile((chunk) => {
        bytes += chunk.byteLength;
        return bytes <= body.byteLength;
      }),
      Stream.run(fs.sink(staging)),
      Effect.mapError(transferFailure),
    );
    if (bytes !== body.byteLength)
      return yield* failure(
        "The file stream ended with a different byte length. Retry the transfer with the same request ID.",
      );

    // Only the request that claims the receipt publishes. A disconnected client can retry safely.
    return yield* Effect.uninterruptible(
      Effect.gen(function* () {
        const claim = yield* sql<{ complete: number }>`
        INSERT INTO workspace_transfer_receipts (caller, request_id, operation, relative_path, byte_length)
        VALUES (${caller}, ${requestId}, ${operation}, ${target.relativePath}, ${bytes})
        ON CONFLICT (caller, request_id) DO NOTHING RETURNING complete
      `.pipe(Effect.mapError(transferFailure));
        if (claim.length === 0) {
          const saved = yield* receipt(caller, requestId, operation);
          return (
            saved ??
            (yield* failure("The other attempt failed to publish. Retry with the same request ID."))
          );
        }
        yield* fs.rename(staging, target.realTargetPath).pipe(
          Effect.mapError(localFailure),
          Effect.tapError(() =>
            sql`DELETE FROM workspace_transfer_receipts WHERE caller = ${caller} AND request_id = ${requestId}`.pipe(
              Effect.mapError(transferFailure),
            ),
          ),
        );
        yield* sql`UPDATE workspace_transfer_receipts SET complete = 1 WHERE caller = ${caller} AND request_id = ${requestId}`.pipe(
          Effect.mapError(transferFailure),
        );
        return { relativePath: target.relativePath, byteLength: bytes };
      }),
    );
  });

  const peerRequest = Effect.fn("WorkspaceTransfer.peerRequest")(function* (
    environmentId: EnvironmentId,
    file: WorkspaceTransferFile,
    method: "GET" | "PUT",
  ) {
    const peer = yield* links.resolve(environmentId).pipe(Effect.mapError(transferFailure));
    const url = new URL(workspaceFileTransferPath, peer.url);
    url.searchParams.set("projectId", file.projectId);
    url.searchParams.set("relativePath", file.relativePath);
    return HttpClientRequest.make(method)(url).pipe(
      HttpClientRequest.setHeaders({
        authorization: `Bearer ${peer.token}`,
        [MODE_LIMIT_HEADER]: "full-access/default",
      }),
    );
  });

  const executePeer = Effect.fn("WorkspaceTransfer.executePeer")(function* (
    environmentId: EnvironmentId,
    request: HttpClientRequest.HttpClientRequest,
  ) {
    const response = yield* http.execute(request).pipe(Effect.mapError(transferFailure));
    const expires = response.headers[LINK_EXPIRES_AT_HEADER];
    if (expires !== undefined) {
      const parsed = DateTime.make(expires);
      if (Option.isSome(parsed)) yield* links.recordExpiry(environmentId, parsed.value);
    }
    return response;
  });

  const remoteRead = Effect.fn("WorkspaceTransfer.remoteRead")(function* (
    file: WorkspaceTransferTarget,
    environmentId: EnvironmentId,
  ) {
    const request = yield* peerRequest(environmentId, file, "GET");
    const response = yield* executePeer(environmentId, request);
    if (response.status !== 200) {
      return yield* failure(
        `The source environment refused the file read (HTTP ${response.status}).`,
      );
    }
    const byteLength = transferByteLength(response.headers[workspaceTransferLengthHeader]);
    if (byteLength === undefined)
      return yield* failure("The source environment did not return the file size.");
    return { byteLength, stream: response.stream.pipe(Stream.mapError(transferFailure)) };
  });

  const copy = Effect.fn("WorkspaceTransfer.copy")(function* (
    input: WorkspaceTransferInput,
    context: {
      readonly environmentId: EnvironmentId;
      readonly namespace: string;
      readonly linkedEnvironments: boolean | undefined;
    },
  ) {
    const sourceEnvironment = input.source.environmentId ?? context.environmentId;
    const destinationEnvironment = input.destination.environmentId ?? context.environmentId;
    const readsHere = sourceEnvironment === context.environmentId;
    const writesHere = destinationEnvironment === context.environmentId;
    if ((!readsHere || !writesHere) && context.linkedEnvironments === false) {
      return yield* failure(PeerLinks.LINKED_ENVIRONMENTS_OFF, "capability_denied");
    }
    const operation = encodeTransferKey([
      sourceEnvironment,
      input.source.projectId,
      input.source.relativePath,
      destinationEnvironment,
      input.destination.projectId,
      input.destination.relativePath,
    ]);
    const identity = { caller: context.namespace, requestId: input.clientRequestId, operation };
    const readSource = readsHere ? read(input.source) : remoteRead(input.source, sourceEnvironment);
    if (writesHere) {
      const previous = yield* receipt(identity.caller, identity.requestId, identity.operation);
      if (previous !== undefined) return previous;
      return yield* receive(input.destination, identity, yield* readSource);
    }

    const source = yield* Effect.result(readSource);
    if (source._tag === "Failure") {
      // Retries can arrive after the source went offline or the file was removed.
      const saved = yield* Effect.gen(function* () {
        const request = yield* peerRequest(destinationEnvironment, input.destination, "GET");
        const response = yield* executePeer(
          destinationEnvironment,
          request.pipe(transferIdentityHeader(identity)),
        );
        if (response.status !== 200) return undefined;
        return yield* response.json.pipe(Effect.flatMap(decodeTransferResult));
      }).pipe(Effect.orElseSucceed(() => undefined));
      return saved ?? (yield* source.failure);
    }
    const body = source.success;
    const request = yield* peerRequest(destinationEnvironment, input.destination, "PUT");
    const response = yield* executePeer(
      destinationEnvironment,
      request.pipe(
        transferIdentityHeader(identity),
        // Fetch streams use chunked framing and remove the Content-Length request header.
        HttpClientRequest.setHeader(workspaceTransferLengthHeader, String(body.byteLength)),
        HttpClientRequest.bodyStream(body.stream, {
          contentLength: body.byteLength,
          contentType: "application/octet-stream",
        }),
      ),
    );
    if (response.status !== 200) {
      const detail = yield* response.text.pipe(Effect.mapError(transferFailure));
      return yield* failure(
        `The destination environment refused the transfer (HTTP ${response.status}). ${detail}`,
      );
    }
    return yield* response.json.pipe(
      Effect.flatMap(decodeTransferResult),
      Effect.mapError(transferFailure),
    );
  }, Effect.scoped);

  return { copy, read, receive, receipt };
});

export class WorkspaceTransfer extends Context.Service<
  WorkspaceTransfer,
  Effect.Success<typeof make>
>()("t3/workspace/WorkspaceTransfer") {}
export const layer = Layer.effect(WorkspaceTransfer, make);
