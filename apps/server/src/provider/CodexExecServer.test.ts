import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Deferred from "effect/Deferred";
import * as Digest from "effect/crypto/Digest";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as NodeOS from "node:os";
import * as NodeNet from "node:net";
import * as CodexExecServer from "./CodexExecServer.ts";
import * as CodexInstallation from "./CodexInstallation.ts";

interface SpawnRecord {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly env: Readonly<Record<string, unknown>> | undefined;
  readonly pid: number;
  readonly exitDeferred: Deferred.Deferred<ChildProcessSpawner.ExitCode>;
  readonly killedDeferred: Deferred.Deferred<void>;
  isKilled: boolean;
}

const makeStubInstallation = (input: {
  readonly executablePath: string;
  readonly version: string;
  readonly managedDirectory: string;
  readonly onLeaseChange?: (activeLeases: number) => void;
}) => {
  let activeLeases = 0;
  const executable: CodexInstallation.CodexExecutable = {
    executablePath: input.executablePath,
    source: "managed",
    version: input.version,
    managedVersionDirectory: input.managedDirectory,
  };
  const service: CodexInstallation.CodexInstallation["Service"] = {
    managedDirectory: input.managedDirectory,
    resolve: () => Effect.succeed(executable),
    acquire: () =>
      Effect.acquireRelease(
        Effect.sync(() => {
          activeLeases += 1;
          input.onLeaseChange?.(activeLeases);
          return executable;
        }),
        () =>
          Effect.sync(() => {
            activeLeases -= 1;
            input.onLeaseChange?.(activeLeases);
          }),
      ),
    compatibility: () => Effect.undefined,
    start: Effect.die("unused"),
    cancel: () => Effect.die("unused"),
    state: Effect.die("unused"),
    desiredState: Effect.die("unused"),
    reconcileDesiredVersion: () => Effect.die("unused"),
    changes: Stream.empty,
    checkForUpdate: Effect.void,
    remove: () => Effect.void,
  };
  return {
    service,
    getActiveLeases: () => activeLeases,
  };
};

const makeMockSpawner = (
  plan: ReadonlyArray<{
    readonly stdoutLines?: ReadonlyArray<string>;
    readonly exitImmediately?: number;
  }>,
) =>
  Effect.gen(function* () {
    const spawns: Array<SpawnRecord> = [];
    const spawnQueue = yield* Queue.unbounded<SpawnRecord>();
    let nextPid = 4100;
    const spawner = ChildProcessSpawner.make((command) =>
      Effect.gen(function* () {
        if (!ChildProcess.isStandardCommand(command)) {
          return yield* Effect.die("expected standard command");
        }
        const index = spawns.length;
        const spec = plan[index] ?? { stdoutLines: [`ws://127.0.0.1:${45000 + index}`] };
        const pid = nextPid++;
        const exitDeferred = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
        const killedDeferred = yield* Deferred.make<void>();
        const record: SpawnRecord = {
          command: command.command,
          args: command.args.map(String),
          env: command.options.env,
          pid,
          exitDeferred,
          killedDeferred,
          isKilled: false,
        };
        spawns.push(record);
        yield* Queue.offer(spawnQueue, record);
        if (spec.exitImmediately !== undefined) {
          yield* Deferred.succeed(
            exitDeferred,
            ChildProcessSpawner.ExitCode(spec.exitImmediately),
          ).pipe(Effect.ignore);
        }
        const encoder = new TextEncoder();
        const stdout = Stream.fromIterable(
          (spec.stdoutLines ?? []).map((line) => encoder.encode(`${line}\n`)),
        );
        return ChildProcessSpawner.makeHandle({
          pid: ChildProcessSpawner.ProcessId(pid),
          exitCode: Deferred.await(exitDeferred),
          isRunning: Deferred.isDone(exitDeferred).pipe(Effect.map((done) => !done)),
          kill: () =>
            Effect.gen(function* () {
              record.isKilled = true;
              yield* Deferred.succeed(killedDeferred, undefined).pipe(Effect.ignore);
              yield* Deferred.succeed(exitDeferred, ChildProcessSpawner.ExitCode(143)).pipe(
                Effect.ignore,
              );
            }),
          unref: Effect.succeed(Effect.void),
          stdin: Sink.drain,
          stdout,
          stderr: Stream.empty,
          all: stdout,
          getInputFd: () => Sink.drain,
          getOutputFd: () => Stream.empty,
        });
      }),
    );
    return { spawner, spawns, spawnQueue };
  });

const probeWebSocketUpgrade = (
  urlString: string,
  headers: Readonly<Record<string, string>>,
): Effect.Effect<{ readonly upgraded: boolean; readonly statusCode: number | null }> =>
  Effect.callback((resume) => {
    let settled = false;
    const finish = (result: { readonly upgraded: boolean; readonly statusCode: number | null }) => {
      if (settled) return;
      settled = true;
      resume(Effect.succeed(result));
    };
    const parsed = new URL(urlString);
    const socket = NodeNet.createConnection({
      host: parsed.hostname,
      port: Number(parsed.port),
    });
    let buffer = "";
    socket.once("connect", () => {
      const extraHeaders = Object.entries(headers)
        .map(([name, value]) => `${name}: ${value}\r\n`)
        .join("");
      socket.write(
        `GET ${parsed.pathname || "/"} HTTP/1.1\r\nHost: ${parsed.host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n${extraHeaders}\r\n`,
      );
    });
    socket.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
      const lineEnd = buffer.indexOf("\r\n");
      if (lineEnd === -1) return;
      const statusLine = buffer.slice(0, lineEnd);
      const match = /^HTTP\/\d+\.\d+\s+(\d{3})\b/u.exec(statusLine);
      const statusCode = match?.[1] ? Number.parseInt(match[1], 10) : null;
      socket.destroy();
      finish({ upgraded: statusCode === 101, statusCode });
    });
    socket.once("error", () => {
      finish({ upgraded: false, statusCode: null });
    });
    socket.once("close", () => {
      finish({ upgraded: false, statusCode: null });
    });
  });
const baseTestLayer = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);

it.layer(baseTestLayer)("CodexExecServer", (it) => {
  it.effect("parses only loopback WebSocket listen URLs", () =>
    Effect.sync(() => {
      expect(CodexExecServer.isLoopbackHost("127.0.0.1")).toBe(true);
      expect(CodexExecServer.isLoopbackHost("::1")).toBe(true);
      expect(CodexExecServer.isLoopbackHost("[::1]")).toBe(true);
      expect(CodexExecServer.isLoopbackHost("localhost")).toBe(true);
      expect(CodexExecServer.isLoopbackHost("0.0.0.0")).toBe(false);
      expect(CodexExecServer.isLoopbackHost("::")).toBe(false);
      expect(CodexExecServer.isLoopbackHost("192.168.1.5")).toBe(false);

      expect(CodexExecServer.parseCodexExecServerListenUrl("ws://127.0.0.1:45123")).toEqual({
        url: "ws://127.0.0.1:45123",
        host: "127.0.0.1",
        port: 45123,
      });
      expect(CodexExecServer.parseCodexExecServerListenUrl("ws://[::1]:45124")).toEqual({
        url: "ws://[::1]:45124",
        host: "::1",
        port: 45124,
      });
      expect(CodexExecServer.parseCodexExecServerListenUrl("ws://0.0.0.0:45123")).toBeNull();
      expect(CodexExecServer.parseCodexExecServerListenUrl("ws://127.0.0.1:0")).toBeNull();
      expect(CodexExecServer.parseCodexExecServerListenUrl("http://127.0.0.1:45123")).toBeNull();
      expect(
        CodexExecServer.parseCodexExecServerListenUrl("ws://user:pass@127.0.0.1:45123"),
      ).toBeNull();
    }),
  );

  it.effect("rejects non-loopback listenHost and disallowed extraArgs", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-exec-config-test-" });
      const { spawner } = yield* makeMockSpawner([]);
      const installation = makeStubInstallation({
        executablePath: "/mock/codex",
        version: "0.177.4",
        managedDirectory: tmpDir,
      });

      const provide = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
        effect.pipe(
          Effect.provideService(CodexInstallation.CodexInstallation, installation.service),
          Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        );

      const nonLoopback = yield* Effect.exit(
        provide(CodexExecServer.makeCodexExecServer({ listenHost: "0.0.0.0", codexHome: tmpDir })),
      );
      expect(Exit.isFailure(nonLoopback)).toBe(true);

      const badArgs = yield* Effect.exit(
        provide(
          CodexExecServer.makeCodexExecServer({
            codexHome: tmpDir,
            extraArgs: ["--listen=ws://0.0.0.0:9000"],
          }),
        ),
      );
      expect(Exit.isFailure(badArgs)).toBe(true);

      const badStdinClose = yield* Effect.exit(
        provide(
          CodexExecServer.makeCodexExecServer({
            codexHome: tmpDir,
            extraArgs: ["--exit-on-stdin-close"],
          }),
        ),
      );
      expect(Exit.isFailure(badStdinClose)).toBe(true);
    }),
  );

  it.effect("starts on demand, reuses across concurrent callers, and hashes capability token", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const digest = yield* Digest.Digest;
      const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-exec-reuse-test-" });
      const { spawner, spawns } = yield* makeMockSpawner([
        { stdoutLines: ["ws://127.0.0.1:46001"] },
        { stdoutLines: ["ws://127.0.0.1:46002"] },
      ]);
      const installation = makeStubInstallation({
        executablePath: "/mock/codex",
        version: "0.177.4",
        managedDirectory: tmpDir,
      });

      const service = yield* CodexExecServer.makeCodexExecServer({
        codexHome: tmpDir,
        concurrentRequests: 4,
      }).pipe(
        Effect.provideService(CodexInstallation.CodexInstallation, installation.service),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        Effect.provideService(HostProcess.Platform, "linux"),
        Effect.provideService(HostProcess.Environment, {
          PATH: "/usr/bin",
          T3CODE_CODEX_LAUNCH_ARGS: "--should-not-leak",
        }),
      );

      expect(yield* service.inspect).toEqual({ status: "stopped", restartCount: 0 });
      expect(spawns).toHaveLength(0);

      const [first, second, third] = yield* Effect.all(
        [service.ensureRunning, service.ensureRunning, service.ensureRunning],
        { concurrency: "unbounded" },
      );

      expect(spawns).toHaveLength(1);
      expect(first).toEqual(second);
      expect(second).toEqual(third);
      expect(first.url).toBe("ws://127.0.0.1:46001");
      expect(first.port).toBe(46001);
      expect(first.generation).toBe(1);
      expect(first.authBearerToken).toMatch(/^[0-9a-f]{64}$/u);
      expect(installation.getActiveLeases()).toBe(1);

      const expectedSha = Hex.encode(
        yield* digest
          .digest(Digest.sha256, new TextEncoder().encode(first.authBearerToken))
          .pipe(Effect.orDie),
      );
      expect(spawns[0]?.args).toEqual([
        "exec-server",
        "--listen",
        "ws://127.0.0.1:0",
        "--ws-auth",
        "capability-token",
        "--ws-token-sha256",
        expectedSha,
        "--concurrent-requests",
        "4",
      ]);
      expect(spawns[0]?.args.join(" ")).not.toContain(first.authBearerToken);
      expect(spawns[0]?.env?.CODEX_HOME).toBe(tmpDir);
      expect(spawns[0]?.env?.T3CODE_CODEX_LAUNCH_ARGS).toBeUndefined();

      const reused = yield* service.ensureRunning;
      expect(reused).toEqual(first);
      expect(spawns).toHaveLength(1);

      const restarted = yield* service.restart;
      expect(spawns).toHaveLength(2);
      expect(spawns[0]?.isKilled).toBe(true);
      expect(restarted.generation).toBe(2);
      expect(restarted.pid).not.toBe(first.pid);
      expect(restarted.authBearerToken).not.toBe(first.authBearerToken);
    }),
  );

  it.effect("cleans up child process and lease on stop and on scope close", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-exec-cleanup-test-" });
      const { spawner, spawns } = yield* makeMockSpawner([
        { stdoutLines: ["ws://127.0.0.1:46101"] },
        { stdoutLines: ["ws://127.0.0.1:46102"] },
      ]);
      const installation = makeStubInstallation({
        executablePath: "/mock/codex",
        version: "0.177.4",
        managedDirectory: tmpDir,
      });

      const innerScope = yield* Scope.make();
      const service = yield* CodexExecServer.makeCodexExecServer({
        codexHome: tmpDir,
      }).pipe(
        Scope.provide(innerScope),
        Effect.provideService(CodexInstallation.CodexInstallation, installation.service),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        Effect.provideService(HostProcess.Platform, "linux"),
      );

      const first = yield* service.ensureRunning;
      expect(first.pid).toBe(spawns[0]?.pid);
      expect(installation.getActiveLeases()).toBe(1);

      yield* service.stop;
      expect(spawns[0]?.isKilled).toBe(true);
      expect(installation.getActiveLeases()).toBe(0);
      expect(yield* service.inspect).toEqual({ status: "stopped", restartCount: 0 });
      expect(spawns).toHaveLength(1);

      const second = yield* service.ensureRunning;
      expect(second.pid).toBe(spawns[1]?.pid);
      expect(second.generation).toBe(2);
      expect(installation.getActiveLeases()).toBe(1);

      yield* Scope.close(innerScope, Exit.void);
      expect(spawns[1]?.isKilled).toBe(true);
      expect(installation.getActiveLeases()).toBe(0);
    }),
  );

  it.effect("restarts automatically on unexpected exit with backoff and cancels on stop", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-exec-restart-test-" });
      const { spawner, spawns, spawnQueue } = yield* makeMockSpawner([
        { stdoutLines: ["ws://127.0.0.1:46201"] },
        { stdoutLines: ["ws://127.0.0.1:46202"] },
        { stdoutLines: ["ws://127.0.0.1:46203"] },
      ]);
      const installation = makeStubInstallation({
        executablePath: "/mock/codex",
        version: "0.177.4",
        managedDirectory: tmpDir,
      });

      const service = yield* CodexExecServer.makeCodexExecServer({
        codexHome: tmpDir,
        restartBackoffBase: Duration.millis(500),
        restartBackoffMax: Duration.seconds(5),
        stableUptime: Duration.seconds(30),
      }).pipe(
        Effect.provideService(CodexInstallation.CodexInstallation, installation.service),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        Effect.provideService(HostProcess.Platform, "linux"),
      );

      const first = yield* service.ensureRunning;
      const spawn1 = yield* Queue.take(spawnQueue);
      expect(first.url).toBe("ws://127.0.0.1:46201");

      yield* Deferred.succeed(spawn1.exitDeferred, ChildProcessSpawner.ExitCode(1));
      const spawn2 = yield* Queue.take(spawnQueue);
      const afterFirstCrash = yield* service.changes.pipe(
        Stream.filter((status) => status.status === "running" && status.endpoint.generation === 2),
        Stream.runHead,
      );
      expect(afterFirstCrash._tag).toBe("Some");
      const second = yield* service.ensureRunning;
      expect(second.pid).toBe(spawn2.pid);
      expect(second.generation).toBe(2);
      expect(second.authBearerToken).not.toBe(first.authBearerToken);
      expect(installation.getActiveLeases()).toBe(1);

      yield* Deferred.succeed(spawn2.exitDeferred, ChildProcessSpawner.ExitCode(2));
      const restarting = yield* service.changes.pipe(
        Stream.filter((status) => status.status === "restarting" && status.restartCount === 2),
        Stream.runHead,
      );
      expect(restarting._tag).toBe("Some");
      expect(spawns).toHaveLength(2);

      yield* TestClock.adjust(Duration.zero);
      yield* TestClock.adjust(Duration.millis(500));
      const spawn3 = yield* Queue.take(spawnQueue);
      const afterSecondCrash = yield* service.changes.pipe(
        Stream.filter((status) => status.status === "running" && status.endpoint.generation === 3),
        Stream.runHead,
      );
      expect(afterSecondCrash._tag).toBe("Some");
      expect(spawn3.pid).not.toBe(spawn2.pid);

      yield* Deferred.succeed(spawn3.exitDeferred, ChildProcessSpawner.ExitCode(3));
      const restartingAgain = yield* service.changes.pipe(
        Stream.filter((status) => status.status === "restarting" && status.restartCount === 3),
        Stream.runHead,
      );
      expect(restartingAgain._tag).toBe("Some");

      yield* service.stop;
      yield* TestClock.adjust(Duration.seconds(10));
      expect(spawns).toHaveLength(3);
      expect(yield* service.inspect).toEqual({ status: "stopped", restartCount: 3 });
      expect(installation.getActiveLeases()).toBe(0);
    }),
  );

  it.effect(
    "fails startup cleanly and releases lease when child exits early or binds non-loopback",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-exec-fail-test-" });
        const { spawner, spawns } = yield* makeMockSpawner([
          { exitImmediately: 1 },
          { stdoutLines: ["ws://0.0.0.0:46301"] },
        ]);
        const installation = makeStubInstallation({
          executablePath: "/mock/codex",
          version: "0.177.4",
          managedDirectory: tmpDir,
        });

        const service = yield* CodexExecServer.makeCodexExecServer({
          codexHome: tmpDir,
          startupTimeout: Duration.millis(200),
        }).pipe(
          Effect.provideService(CodexInstallation.CodexInstallation, installation.service),
          Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
          Effect.provideService(HostProcess.Platform, "linux"),
        );

        const earlyExit = yield* Effect.exit(service.ensureRunning);
        expect(Exit.isFailure(earlyExit)).toBe(true);
        expect(installation.getActiveLeases()).toBe(0);
        expect(yield* service.inspect).toEqual({ status: "stopped", restartCount: 0 });

        const nonLoopbackExit = yield* Effect.exit(service.ensureRunning);
        expect(Exit.isFailure(nonLoopbackExit)).toBe(true);
        expect(spawns[1]?.isKilled).toBe(true);
        expect(installation.getActiveLeases()).toBe(0);
      }),
  );
});

it.live(
  "CodexExecServer runs real official 0.177.4 codex exec-server on loopback with capability token auth, reuse, restart, and cleanup",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const platform = yield* HostProcess.Platform;
      const env = yield* HostProcess.Environment;
      const executableName = platform === "win32" ? "codex.exe" : "codex";
      const candidateBinary =
        env.T3_CODEX_EXEC_SERVER_TEST_BIN ??
        path.join(NodeOS.homedir(), ".t3-mesh", "tools", "codex", "0.177.4", "bin", executableName);
      if (!env.T3_CODEX_EXEC_SERVER_TEST_BIN && !(yield* fs.exists(candidateBinary))) {
        return;
      }

      const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-codex-exec-live-" });
      const codexHome = path.join(tmpDir, "codex-home");
      const installation = makeStubInstallation({
        executablePath: candidateBinary,
        version: "0.177.4",
        managedDirectory: tmpDir,
      });

      const service = yield* CodexExecServer.makeCodexExecServer({
        codexHome,
        startupTimeout: Duration.seconds(10),
        restartBackoffBase: Duration.millis(100),
      }).pipe(Effect.provideService(CodexInstallation.CodexInstallation, installation.service));

      const endpoint = yield* service.ensureRunning;
      expect(endpoint.host).toBe("127.0.0.1");
      expect(endpoint.port).toBeGreaterThan(0);
      expect(endpoint.url).toBe(`ws://127.0.0.1:${endpoint.port}`);
      expect(installation.getActiveLeases()).toBe(1);

      const noAuth = yield* probeWebSocketUpgrade(endpoint.url, {});
      expect(noAuth.upgraded).toBe(false);
      expect(noAuth.statusCode).toBe(401);

      const wrongAuth = yield* probeWebSocketUpgrade(endpoint.url, {
        Authorization: "Bearer invalid-token",
      });
      expect(wrongAuth.upgraded).toBe(false);
      expect(wrongAuth.statusCode).toBe(401);

      const goodAuth = yield* probeWebSocketUpgrade(endpoint.url, {
        Authorization: `Bearer ${endpoint.authBearerToken}`,
      });
      expect(goodAuth.upgraded).toBe(true);
      expect(goodAuth.statusCode).toBe(101);

      const reused = yield* service.ensureRunning;
      expect(reused).toEqual(endpoint);

      const waitRestarted = yield* Effect.forkChild(
        service.changes.pipe(
          Stream.filter(
            (status) => status.status === "running" && status.endpoint.generation === 2,
          ),
          Stream.runHead,
        ),
      );
      process.kill(endpoint.pid);
      const restartedStatus = yield* Fiber.await(waitRestarted);
      expect(Exit.isSuccess(restartedStatus)).toBe(true);

      const restartedEndpoint = yield* service.ensureRunning;
      expect(restartedEndpoint.generation).toBe(2);
      expect(restartedEndpoint.pid).not.toBe(endpoint.pid);
      expect(restartedEndpoint.authBearerToken).not.toBe(endpoint.authBearerToken);

      const restartedAuth = yield* probeWebSocketUpgrade(restartedEndpoint.url, {
        Authorization: `Bearer ${restartedEndpoint.authBearerToken}`,
      });
      expect(restartedAuth.upgraded).toBe(true);
      expect(restartedAuth.statusCode).toBe(101);

      yield* service.stop;
      expect(yield* service.inspect).toEqual({ status: "stopped", restartCount: 1 });
      expect(installation.getActiveLeases()).toBe(0);
    }).pipe(Effect.scoped, Effect.provide(baseTestLayer)),
);
