import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { Atom, AtomRegistry } from "effect/reactivity";

import { PrimaryConnectionTarget, type PreparedConnection } from "../connection/model.ts";
import * as EnvironmentRegistry from "../connection/registry.ts";
import * as EnvironmentSupervisor from "../connection/supervisor.ts";
import * as RpcHttp from "../rpc/http.ts";
import { createMeshCheckpointEnvironmentAtoms } from "./meshCheckpoints.ts";

const SOURCE_ENVIRONMENT_ID = EnvironmentId.make("env-source");
const TARGET_ENVIRONMENT_ID = EnvironmentId.make("env-target");
const TARGET_PROJECT_ID = ProjectId.make("project-target");
const THREAD_ID = ThreadId.make("thread-handoff");
const BASE_URL = "https://source.example.test";

function makeAtoms(fetchFn: typeof globalThis.fetch) {
  return Effect.gen(function* () {
    const target = new PrimaryConnectionTarget({
      environmentId: SOURCE_ENVIRONMENT_ID,
      label: "Source",
      httpBaseUrl: BASE_URL,
      wsBaseUrl: "wss://source.example.test/ws",
    });
    const prepared: PreparedConnection = {
      environmentId: SOURCE_ENVIRONMENT_ID,
      label: "Source",
      httpBaseUrl: BASE_URL,
      socketUrl: "wss://source.example.test/ws",
      httpAuthorization: { _tag: "Bearer", token: "mesh-bearer-token" },
      target,
    };
    const preparedRef = yield* SubscriptionRef.make(Option.some(prepared));
    const supervisor = {
      target,
      prepared: preparedRef,
    } as unknown as EnvironmentSupervisor.EnvironmentSupervisor["Service"];
    const registryService = {
      run: <A, E, R>(_environmentId: EnvironmentId, effect: Effect.Effect<A, E, R>) =>
        effect.pipe(Effect.provideService(EnvironmentSupervisor.EnvironmentSupervisor, supervisor)),
    } as unknown as EnvironmentRegistry.EnvironmentRegistry["Service"];
    const runtime = Atom.runtime(
      Layer.mergeAll(
        Layer.succeed(EnvironmentRegistry.EnvironmentRegistry, registryService),
        RpcHttp.layerRemoteHttpClient(fetchFn),
      ),
    );
    return {
      atoms: createMeshCheckpointEnvironmentAtoms(runtime),
      atomRegistry: AtomRegistry.make(),
    };
  });
}

describe("createMeshCheckpointEnvironmentAtoms planned handoff", () => {
  it.effect("executes planned handoff via EnvironmentHttpApi.meshContinuation", () =>
    Effect.gen(function* () {
      const calls: Array<{
        url: string;
        method: string;
        authorization: string | null;
        body: unknown;
      }> = [];
      const expected = {
        threadId: THREAD_ID,
        handoffId: "handoff-1",
        sourceEnvironmentId: SOURCE_ENVIRONMENT_ID,
        targetEnvironmentId: TARGET_ENVIRONMENT_ID,
        writerGeneration: 2,
        sourceFinalSequence: 14,
        targetSnapshotSequence: 14,
        alreadyActivated: false,
      };
      const { atoms, atomRegistry } = yield* makeAtoms(async (input, init) => {
        const request = input instanceof Request ? input : new Request(input, init);
        calls.push({
          url: request.url,
          method: request.method,
          authorization: request.headers.get("authorization"),
          body: await request.json(),
        });
        return Response.json(expected);
      });
      try {
        const result = yield* atoms.executePlannedHandoff.run(atomRegistry, {
          environmentId: SOURCE_ENVIRONMENT_ID,
          input: {
            threadId: THREAD_ID,
            targetEnvironmentId: TARGET_ENVIRONMENT_ID,
            targetProjectId: TARGET_PROJECT_ID,
            handoffId: "handoff-1",
          },
        });
        expect(result).toEqual(expected);
        expect(calls).toEqual([
          {
            url: `${BASE_URL}/api/mesh/continuation/handoff`,
            method: "POST",
            authorization: "Bearer mesh-bearer-token",
            body: {
              threadId: THREAD_ID,
              targetEnvironmentId: TARGET_ENVIRONMENT_ID,
              targetProjectId: TARGET_PROJECT_ID,
              handoffId: "handoff-1",
            },
          },
        ]);
      } finally {
        atomRegistry.dispose();
      }
    }),
  );

  it.effect("preserves MeshContinuationError from executePlannedHandoff", () =>
    Effect.gen(function* () {
      const { atoms, atomRegistry } = yield* makeAtoms(async () =>
        Response.json(
          { _tag: "MeshContinuationError", message: "Handoff conflict" },
          { status: 400 },
        ),
      );
      try {
        const failure = yield* atoms.executePlannedHandoff
          .run(atomRegistry, {
            environmentId: SOURCE_ENVIRONMENT_ID,
            input: {
              threadId: THREAD_ID,
              targetEnvironmentId: TARGET_ENVIRONMENT_ID,
              targetProjectId: TARGET_PROJECT_ID,
              handoffId: "handoff-conflict",
            },
          })
          .pipe(Effect.flip);
        expect(failure).toMatchObject({
          _tag: "MeshContinuationError",
          message: "Handoff conflict",
        });
      } finally {
        atomRegistry.dispose();
      }
    }),
  );

  it.effect("aborts planned handoff via EnvironmentHttpApi.meshContinuation", () =>
    Effect.gen(function* () {
      const calls: Array<{
        url: string;
        method: string;
        authorization: string | null;
        body: unknown;
      }> = [];
      const { atoms, atomRegistry } = yield* makeAtoms(async (input, init) => {
        const request = input instanceof Request ? input : new Request(input, init);
        calls.push({
          url: request.url,
          method: request.method,
          authorization: request.headers.get("authorization"),
          body: await request.json(),
        });
        return new Response(null, { status: 204 });
      });
      try {
        const result = yield* atoms.abortPlannedHandoff.run(atomRegistry, {
          environmentId: SOURCE_ENVIRONMENT_ID,
          input: {
            threadId: THREAD_ID,
            handoffId: "handoff-abort-1",
          },
        });
        expect(result).toBeUndefined();
        expect(calls).toEqual([
          {
            url: `${BASE_URL}/api/mesh/continuation/handoff/abort`,
            method: "POST",
            authorization: "Bearer mesh-bearer-token",
            body: {
              threadId: THREAD_ID,
              handoffId: "handoff-abort-1",
            },
          },
        ]);
      } finally {
        atomRegistry.dispose();
      }
    }),
  );

  it.effect("preserves MeshContinuationError from abortPlannedHandoff", () =>
    Effect.gen(function* () {
      const { atoms, atomRegistry } = yield* makeAtoms(async () =>
        Response.json(
          { _tag: "MeshContinuationError", message: "Nothing to abort" },
          { status: 400 },
        ),
      );
      try {
        const failure = yield* atoms.abortPlannedHandoff
          .run(atomRegistry, {
            environmentId: SOURCE_ENVIRONMENT_ID,
            input: {
              threadId: THREAD_ID,
              handoffId: "handoff-missing",
            },
          })
          .pipe(Effect.flip);
        expect(failure).toMatchObject({
          _tag: "MeshContinuationError",
          message: "Nothing to abort",
        });
      } finally {
        atomRegistry.dispose();
      }
    }),
  );
});
