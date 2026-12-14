import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import * as NetService from "@t3tools/shared/Net";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as TestConsole from "effect/testing/TestConsole";
import { Command } from "effect/cli";
import { FetchHttpClient } from "effect/http";

import { cli } from "../binCli.ts";
import {
  makePersistedServerRuntimeState,
  persistServerRuntimeState,
} from "../serverRuntimeState.ts";

const layerCliRuntime = Layer.mergeAll(
  NodeServices.layer,
  NodeCrypto.layer,
  NetService.layer,
  TestConsole.layer,
);

const runCli = (args: ReadonlyArray<string>) => Command.runWith(cli, { version: "0.0.0" })(args);

it.layer(layerCliRuntime)("checkpoint planned handoff CLI", (it) => {
  it.effect("executes planned handoff through the running server and prints result JSON", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-checkpoint-handoff-" });
      const runtimeStatePath = path.join(baseDir, "userdata", "server-runtime.json");
      yield* persistServerRuntimeState({
        path: runtimeStatePath,
        state: yield* makePersistedServerRuntimeState({
          config: { host: "127.0.0.1", devUrl: undefined },
          port: 3_773,
        }),
      });

      const calls: Array<{
        url: string;
        method: string;
        authorization: string | null;
        body: unknown;
      }> = [];
      const expected = {
        threadId: ThreadId.make("thread-1"),
        handoffId: "handoff-1",
        sourceEnvironmentId: EnvironmentId.make("env-source"),
        targetEnvironmentId: EnvironmentId.make("env-target"),
        writerGeneration: 3,
        sourceFinalSequence: 20,
        targetSnapshotSequence: 20,
        alreadyActivated: false,
      };
      const fetchFn: typeof globalThis.fetch = async (input, init) => {
        const request = input instanceof Request ? input : new Request(input, init);
        calls.push({
          url: request.url,
          method: request.method,
          authorization: request.headers.get("authorization"),
          body: await request.json(),
        });
        return Response.json(expected);
      };

      yield* runCli([
        "checkpoint",
        "handoff",
        "thread-1",
        "env-target",
        "project-target",
        "handoff-1",
        "--base-dir",
        baseDir,
      ]).pipe(Effect.provideService(FetchHttpClient.Fetch, fetchFn));

      expect(calls).toHaveLength(1);
      expect(calls[0]?.url).toBe("http://127.0.0.1:3773/api/mesh/continuation/handoff");
      expect(calls[0]?.method).toBe("POST");
      expect(calls[0]?.authorization).toMatch(/^Bearer /);
      expect(calls[0]?.body).toEqual({
        threadId: ThreadId.make("thread-1"),
        targetEnvironmentId: EnvironmentId.make("env-target"),
        targetProjectId: ProjectId.make("project-target"),
        handoffId: "handoff-1",
      });
      const lines = yield* TestConsole.logLines;
      expect(JSON.parse(String(lines.at(-1)))).toEqual(expected);
    }),
  );

  it.effect("aborts planned handoff through the running server", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-checkpoint-abort-" });
      const runtimeStatePath = path.join(baseDir, "userdata", "server-runtime.json");
      yield* persistServerRuntimeState({
        path: runtimeStatePath,
        state: yield* makePersistedServerRuntimeState({
          config: { host: "127.0.0.1", devUrl: undefined },
          port: 3_773,
        }),
      });

      const calls: Array<{
        url: string;
        method: string;
        authorization: string | null;
        body: unknown;
      }> = [];
      const fetchFn: typeof globalThis.fetch = async (input, init) => {
        const request = input instanceof Request ? input : new Request(input, init);
        calls.push({
          url: request.url,
          method: request.method,
          authorization: request.headers.get("authorization"),
          body: await request.json(),
        });
        return new Response(null, { status: 204 });
      };

      yield* runCli([
        "checkpoint",
        "abort-handoff",
        "thread-1",
        "handoff-1",
        "--base-dir",
        baseDir,
      ]).pipe(Effect.provideService(FetchHttpClient.Fetch, fetchFn));

      expect(calls).toHaveLength(1);
      expect(calls[0]?.url).toBe("http://127.0.0.1:3773/api/mesh/continuation/handoff/abort");
      expect(calls[0]?.method).toBe("POST");
      expect(calls[0]?.authorization).toMatch(/^Bearer /);
      expect(calls[0]?.body).toEqual({
        threadId: ThreadId.make("thread-1"),
        handoffId: "handoff-1",
      });
    }),
  );

  it.effect("fails without bypassing the server when no local server is running", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-checkpoint-offline-" });

      const executeFailure = yield* runCli([
        "checkpoint",
        "handoff",
        "thread-1",
        "env-target",
        "project-target",
        "handoff-1",
        "--base-dir",
        baseDir,
      ]).pipe(Effect.flip);
      expect(executeFailure).toMatchObject({
        _tag: "MeshContinuationError",
        message: "Start the local T3 Mesh server first.",
      });

      const abortFailure = yield* runCli([
        "checkpoint",
        "abort-handoff",
        "thread-1",
        "handoff-1",
        "--base-dir",
        baseDir,
      ]).pipe(Effect.flip);
      expect(abortFailure).toMatchObject({
        _tag: "MeshContinuationError",
        message: "Start the local T3 Mesh server first.",
      });
    }),
  );
});
