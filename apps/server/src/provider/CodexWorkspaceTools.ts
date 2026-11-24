import type { CodexAppServerClient } from "effect-codex-app-server/client";
import * as NodeStringDecoder from "node:string_decoder";
import * as NodeUtil from "node:util";
import {
  MESH_CODEX,
  type ProviderInstanceId,
  type WorkspaceProcessAction,
  type WorkspaceProcessSnapshot,
  type WorkspaceProcessStart,
  type WorkspaceSandbox,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Duration from "effect/Duration";
import * as FileSystem from "effect/FileSystem";
import * as RcRef from "effect/RcRef";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import type { CodexInstallation } from "./CodexInstallation.ts";
import { withCodexAppServerClient } from "./CodexProvider.ts";
import { ProviderDriverError } from "./Errors.ts";

type NativeClient = CodexAppServerClient["Service"];

const sandboxPolicy = (cwd: string, mode: typeof WorkspaceSandbox.Type) =>
  mode === "full-access"
    ? { type: "dangerFullAccess" as const }
    : {
        type: "workspaceWrite" as const,
        writableRoots: [cwd],
        networkAccess: false,
        excludeSlashTmp: true,
        excludeTmpdirEnvVar: true,
      };

const encodeRequestKey = Schema.encodeSync(Schema.fromJsonString(Schema.Array(Schema.String)));
const newOutput = () => ({
  text: "",
  truncated: false,
  decoder: new NodeStringDecoder.StringDecoder("utf8"),
});

interface WorkspaceProcess {
  readonly processId: string;
  readonly owner: string;
  readonly cwd: string;
  readonly input: WorkspaceProcessStart;
  readonly stdout: ReturnType<typeof newOutput>;
  readonly stderr: ReturnType<typeof newOutput>;
  phase: WorkspaceProcessSnapshot["phase"];
  exitCode: number | null;
  error: string | null;
  client?: NativeClient;
  onChange?: Deferred.Deferred<void>;
}

const signalChange = (process: WorkspaceProcess) => {
  if (process.onChange !== undefined) {
    Deferred.doneUnsafe(process.onChange, Effect.void);
    delete process.onChange;
  }
};

const snapshot = (
  process: WorkspaceProcess,
  stdoutCursor = 0,
  stderrCursor = 0,
): WorkspaceProcessSnapshot => ({
  processId: process.processId,
  phase: process.phase,
  stdout: process.stdout.text.slice(stdoutCursor),
  stderr: process.stderr.text.slice(stderrCursor),
  stdoutCursor: process.stdout.text.length,
  stderrCursor: process.stderr.text.length,
  stdoutTruncated: process.stdout.truncated,
  stderrTruncated: process.stderr.truncated,
  exitCode: process.exitCode,
  error: process.error,
});

export const makeCodexWorkspaceTools = Effect.fn("makeCodexWorkspaceTools")(function* (options: {
  readonly instanceId: ProviderInstanceId;
  readonly installation: CodexInstallation["Service"];
  readonly homePath: string;
}) {
  const serviceScope = yield* Scope.Scope;
  const random = yield* SecureRandom.SecureRandom;
  const platform = yield* HostProcess.Platform;
  const workingDirectory = yield* HostProcess.WorkingDirectory;
  const running = new Map<string, WorkspaceProcess>();
  const requestIds = new Map<string, WorkspaceProcess>();
  const errorFor = (detail: string, cause?: unknown) =>
    new ProviderDriverError({
      driver: MESH_CODEX.driver,
      instanceId: options.instanceId,
      detail,
      cause,
    });
  // Native process IDs expire with their App Server connection. A running command holds its lease.
  const connection = yield* RcRef.make({
    acquire: Effect.gen(function* () {
      const executable = yield* options.installation.acquire();
      const fs = yield* FileSystem.FileSystem;
      yield* fs.makeDirectory(options.homePath, { recursive: true });
      const { client } = yield* withCodexAppServerClient({
        binaryPath: executable.executablePath,
        homePath: options.homePath,
        cwd: workingDirectory,
        launchArgs: platform === "win32" ? "-c windows.sandbox=unelevated" : undefined,
      });
      yield* client.handleServerNotification("command/exec/outputDelta", (event) =>
        Effect.sync(() => {
          const process = running.get(event.processId);
          if (process?.client !== client) return;
          process.phase = "running";
          const output = process[event.stream];
          output.text += output.decoder.write(Buffer.from(event.deltaBase64, "base64"));
          output.truncated ||= event.capReached;
          signalChange(process);
        }),
      );
      return { client, executablePath: executable.executablePath };
    }).pipe(Effect.timeout("15 seconds")),
    idleTimeToLive: "1 minute",
  });
  const run = <A, E extends { readonly _tag: string; readonly message: string }>(
    send: (client: NativeClient, executablePath: string) => Effect.Effect<A, E>,
    deadline = Duration.seconds(15),
  ) =>
    RcRef.get(connection).pipe(
      Effect.flatMap((lease) =>
        send(lease.client, lease.executablePath).pipe(
          Effect.timeout(deadline),
          Effect.tapError((error) =>
            error._tag === "CodexAppServerRequestError"
              ? Effect.void
              : RcRef.invalidate(connection),
          ),
        ),
      ),
      Effect.scoped,
      Effect.mapError((cause) => errorFor(cause.message, cause)),
    );

  const runProcess = Effect.fn("CodexWorkspaceTools.runProcess")(function* (
    entry: WorkspaceProcess,
    requestKey: string,
  ) {
    const input = entry.input;
    const timeoutMs = input.timeoutMs ?? 300_000;
    const result = yield* run(
      (client) =>
        Effect.gen(function* () {
          if (entry.phase === "exited") return { exitCode: null, stdout: "", stderr: "" };
          entry.client = client;
          return yield* client.request("command/exec", {
            processId: entry.processId,
            cwd: entry.cwd,
            command: input.command,
            timeoutMs,
            outputBytesCap: input.outputBytesCap ?? 16_384,
            sandboxPolicy: sandboxPolicy(entry.cwd, input.sandbox ?? "full-access"),
            streamStdin: true,
            streamStdoutStderr: true,
            tty: input.tty ?? true,
            ...(input.size === undefined ? {} : { size: input.size }),
          });
        }),
      Duration.millis(timeoutMs + 5000),
    ).pipe(Effect.result);
    delete entry.client;
    entry.stdout.text += entry.stdout.decoder.end();
    entry.stderr.text += entry.stderr.decoder.end();
    if (result._tag === "Success") {
      entry.phase = "exited";
      entry.exitCode = result.success.exitCode;
      entry.stdout.text += result.success.stdout;
      entry.stderr.text += result.success.stderr;
    } else {
      entry.phase = "failed";
      entry.error = result.failure.detail;
    }
    signalChange(entry);
    yield* Effect.sleep("5 minutes");
    running.delete(entry.processId);
    requestIds.delete(requestKey);
  });

  const start = Effect.fn("CodexWorkspaceTools.startProcess")(function* (
    owner: string,
    cwd: string,
    input: WorkspaceProcessStart,
  ) {
    if (platform === "win32" && input.sandbox !== "full-access") {
      return yield* errorFor(
        "Codex on Windows supports streaming only with full access. Use t3_workspace_exec for a buffered command in the workspace sandbox.",
      );
    }
    if (input.tty === false && input.size !== undefined)
      return yield* errorFor("An initial size requires a terminal.");
    const processId = yield* random.uuidV4();
    const requestKey = encodeRequestKey([owner, input.clientRequestId]);
    const prior = requestIds.get(requestKey);
    if (prior !== undefined) {
      if (prior.cwd !== cwd || !NodeUtil.isDeepStrictEqual(prior.input, input)) {
        return yield* errorFor("This clientRequestId already names a different process.");
      }
      return snapshot(prior);
    }
    const entry: WorkspaceProcess = {
      processId,
      owner,
      cwd,
      input,
      phase: "starting",
      exitCode: null,
      error: null,
      stdout: newOutput(),
      stderr: newOutput(),
    };
    running.set(processId, entry);
    requestIds.set(requestKey, entry);
    yield* Effect.forkIn(runProcess(entry, requestKey).pipe(Effect.interruptible), serviceScope, {
      startImmediately: true,
    });
    return snapshot(entry);
  }, Effect.uninterruptible);

  const act = Effect.fn("CodexWorkspaceTools.actOnProcess")(function* (
    owner: string,
    processId: string,
    input: WorkspaceProcessAction,
  ) {
    const entry = running.get(processId);
    if (entry === undefined || entry.owner !== owner)
      return yield* errorFor(
        "This workspace process is unavailable. It may have ended or its environment restarted.",
      );
    const stdoutCursor = input.stdoutCursor ?? 0;
    const stderrCursor = input.stderrCursor ?? 0;
    if (input.action === "read") {
      if (
        (input.waitMs ?? 0) > 0 &&
        (entry.phase === "starting" || entry.phase === "running") &&
        stdoutCursor === entry.stdout.text.length &&
        stderrCursor === entry.stderr.text.length
      ) {
        entry.onChange ??= Deferred.makeUnsafe<void>();
        yield* Deferred.await(entry.onChange).pipe(
          Effect.timeoutOption(Duration.millis(input.waitMs ?? 0)),
        );
      }
      return snapshot(entry, stdoutCursor, stderrCursor);
    }
    if (entry.phase === "exited" || entry.phase === "failed") {
      if (input.action === "terminate") return snapshot(entry, stdoutCursor, stderrCursor);
      return yield* errorFor("This workspace process has already ended.");
    }
    const client = entry.client;
    if (client === undefined) {
      if (input.action !== "terminate")
        return yield* errorFor(
          "The workspace process is still starting. Read its status before sending input.",
        );
      entry.phase = "exited";
      signalChange(entry);
      return snapshot(entry, stdoutCursor, stderrCursor);
    }
    const command =
      input.action === "terminate"
        ? client.request("command/exec/terminate", { processId })
        : input.action === "resize"
          ? client.request("command/exec/resize", { processId, size: input.size })
          : client.request("command/exec/write", {
              processId,
              ...(input.text === undefined
                ? {}
                : { deltaBase64: Buffer.from(input.text).toString("base64") }),
              closeStdin: input.closeStdin ?? false,
            });
    yield* command.pipe(
      Effect.timeout("10 seconds"),
      Effect.mapError((cause) => errorFor(cause.message, cause)),
    );
    if (entry.phase === "starting") {
      entry.phase = "running";
      signalChange(entry);
    }
    return snapshot(entry, stdoutCursor, stderrCursor);
  });

  return {
    codexHome: options.homePath,
    nativeThreadPath: (threadId) =>
      run((client) => client.request("thread/read", { threadId, includeTurns: false })).pipe(
        Effect.map(({ thread }) => thread.path ?? null),
      ),
    read: (path) =>
      run((client) => client.request("fs/readFile", { path })).pipe(
        Effect.map((result) => result.dataBase64),
      ),
    write: (path, dataBase64) =>
      run((client) => client.request("fs/writeFile", { path, dataBase64 })).pipe(Effect.asVoid),
    listDirectory: (path) =>
      run((client) => client.request("fs/readDirectory", { path })).pipe(
        Effect.map((result) => result.entries),
      ),
    metadata: (path) => run((client) => client.request("fs/getMetadata", { path })),
    exec: (input) =>
      run(
        (client, executablePath) => {
          const { cwd, sandbox, timeoutMs, outputBytesCap } = input;
          // Codex's own Windows apply_patch launcher uses this entry point.
          const command =
            "patch" in input
              ? [executablePath, "--codex-run-as-apply-patch", input.patch]
              : input.command;
          return client.request("command/exec", {
            cwd,
            command,
            timeoutMs,
            ...(outputBytesCap === undefined ? {} : { outputBytesCap }),
            sandboxPolicy: sandboxPolicy(cwd, sandbox),
          });
        },
        Duration.millis(input.timeoutMs + 5000),
      ),
    processes: { start, act },
  } satisfies NonNullable<ProviderInstance["workspaceTools"]>;
});
