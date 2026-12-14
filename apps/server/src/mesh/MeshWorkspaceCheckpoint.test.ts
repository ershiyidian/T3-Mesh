import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CheckpointRef,
  CheckpointScopeId,
  EnvironmentId,
  ProjectId,
  type ScopedProjectRef,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as MeshWorkspaceCheckpoint from "../orchestration-v2/MeshWorkspaceCheckpointService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as MeshWorkspaceCheckpointHost from "./MeshWorkspaceCheckpointHost.ts";
import {
  MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH,
  MESH_WORKSPACE_CHECKPOINT_DIFF_PATH,
} from "./MeshWorkspaceCheckpointProtocol.ts";
import * as MeshWorkspaceCheckpointTransport from "./MeshWorkspaceCheckpointTransport.ts";

const envHome = EnvironmentId.make("env-home-b3");
const envS1 = EnvironmentId.make("env-s1-b3");
const envS2 = EnvironmentId.make("env-s2-b3");
const homeProjectId = ProjectId.make("proj-home-b3");
const s1ProjectId = ProjectId.make("proj-s1-b3");
const missingProjectId = ProjectId.make("proj-missing-b3");

const layerCheckpointInfra = CheckpointStore.layer.pipe(
  Layer.provide(VcsDriverRegistry.layer),
  Layer.provideMerge(VcsProcess.layer),
  Layer.provideMerge(NodeCrypto.layer),
  Layer.provideMerge(NodeServices.layer),
);

const runGit = Effect.fn("MeshWorkspaceCheckpoint.test.runGit")(function* (
  cwd: string,
  args: ReadonlyArray<string>,
) {
  const vcs = yield* VcsProcess.VcsProcess;
  const result = yield* vcs.run({
    operation: "MeshWorkspaceCheckpoint.test.git",
    command: "git",
    cwd,
    args,
  });
  return result.stdout;
});

const initGitRepo = Effect.fn("MeshWorkspaceCheckpoint.test.initGitRepo")(function* (
  cwd: string,
  initialFiles: Readonly<Record<string, string>>,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  yield* fs.makeDirectory(cwd, { recursive: true });
  yield* runGit(cwd, ["init"]);
  yield* runGit(cwd, ["config", "user.email", "mesh-b3@example.test"]);
  yield* runGit(cwd, ["config", "user.name", "Mesh B3 Test"]);
  for (const [relativePath, content] of Object.entries(initialFiles)) {
    const fullPath = path.join(cwd, relativePath);
    yield* fs.makeDirectory(path.dirname(fullPath), { recursive: true });
    yield* fs.writeFileString(fullPath, content);
  }
  yield* runGit(cwd, ["add", "."]);
  yield* runGit(cwd, ["commit", "-m", "initial"]);
});

function makeProjectServiceLayer(roots: ReadonlyMap<ProjectId, string>) {
  return Layer.mock(ProjectService.ProjectService)({
    getById: (projectId) => {
      const workspaceRoot = roots.get(projectId);
      return Effect.succeed(
        workspaceRoot === undefined ? Option.none() : Option.some({ workspaceRoot } as never),
      );
    },
  });
}

function makeAuthLayer(
  tokens: Readonly<Record<string, { peerLink: boolean; access: "full-access" | "read-only" }>>,
) {
  return Layer.mock(EnvironmentAuth.EnvironmentAuth)({
    authenticateMcpClient: (request) => {
      const header = request.headers["authorization"] ?? "";
      const token = header.startsWith("Bearer ") ? header.slice(7).trim() : "";
      const entry = tokens[token];
      if (entry === undefined) {
        return Effect.fail(new Error("unauthorized") as never);
      }
      return Effect.succeed({
        peerLink: entry.peerLink,
        access: entry.access,
      } as never);
    },
  });
}

it.effect(
  "captures, diffs, and safely rolls back across local ProjectService and PeerLinks-authenticated remote host",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const rootDir = yield* fs.makeTempDirectoryScoped({ prefix: "mesh-b3-http-" });
      const homeCwd = path.join(rootDir, "home-repo");
      const s1Cwd = path.join(rootDir, "s1-repo");

      yield* initGitRepo(homeCwd, { "app.txt": "home-v0\n" });
      yield* initGitRepo(s1Cwd, { "app.txt": "s1-v0\n", "other.txt": "keep\n" });

      const peerToken = "peer-token-s1-full";
      const s1HostLayer = MeshWorkspaceCheckpointHost.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.mock(ServerEnvironment.ServerEnvironment)({
              getEnvironmentId: Effect.succeed(envS1),
            }),
            makeAuthLayer({ [peerToken]: { peerLink: true, access: "full-access" } }),
            makeProjectServiceLayer(new Map([[s1ProjectId, s1Cwd]])),
            layerCheckpointInfra,
          ),
        ),
      );

      const webApp = HttpRouter.toWebHandler(Layer.mergeAll(s1HostLayer, HttpServer.layerServices));

      try {
        const homeServiceLayer = MeshWorkspaceCheckpointTransport.layerService.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.mock(ServerEnvironment.ServerEnvironment)({
                getEnvironmentId: Effect.succeed(envHome),
              }),
              makeProjectServiceLayer(new Map([[homeProjectId, homeCwd]])),
              Layer.mock(PeerLinks.PeerLinks)({
                resolve: (environmentId) =>
                  environmentId === envS1
                    ? Effect.succeed({
                        link: {} as never,
                        url: "http://s1.mesh.test",
                        token: peerToken,
                      })
                    : Effect.fail(new Error(`Peer ${environmentId} offline`) as never),
              }),
              FetchHttpClient.layer.pipe(
                Layer.provide(
                  Layer.succeed(FetchHttpClient.Fetch, (input, init) =>
                    webApp.handler(new Request(input, init)),
                  ),
                ),
              ),
              layerCheckpointInfra,
              NodeCrypto.layer,
              SqlitePersistence.layerMemory,
            ),
          ),
        );

        const homeTarget: ScopedProjectRef = { environmentId: envHome, projectId: homeProjectId };
        const s1Target: ScopedProjectRef = { environmentId: envS1, projectId: s1ProjectId };
        const scopeId = CheckpointScopeId.make("scope-b3-e2e");

        yield* Effect.gen(function* () {
          const service = yield* MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointService;
          const baseline = yield* service.captureBaselines({
            scopeId,
            ordinalWithinScope: 0,
            targets: [homeTarget, s1Target],
          });
          assert.equal(baseline.outcome, "succeeded");

          yield* fs.writeFileString(path.join(homeCwd, "app.txt"), "home-v1\n");
          yield* fs.writeFileString(path.join(s1Cwd, "app.txt"), "s1-v1\n");

          const turn = yield* service.captureTurn({
            scopeId,
            ordinalWithinScope: 1,
            baselineOrdinalWithinScope: 0,
            targets: [homeTarget, s1Target],
          });
          assert.equal(turn.outcome, "succeeded");

          const diffBatch = yield* service.diffWorkspaces({
            scopeId,
            fromOrdinal: 0,
            toOrdinal: 1,
            targets: [homeTarget, s1Target],
          });
          assert.equal(diffBatch.outcome, "succeeded");
          const s1Diff = diffBatch.targets.find((entry) => entry.target.environmentId === envS1);
          assert.isDefined(s1Diff);
          assert.equal(s1Diff?.result.status, "ready");
          if (s1Diff?.result.status === "ready") {
            assert.include(s1Diff.result.patch, "+s1-v1");
          }

          yield* fs.writeFileString(path.join(s1Cwd, "other.txt"), "concurrent-user-edit\n");

          const partialRollback = yield* service.rollbackWorkspaces({
            scopeId,
            targetOrdinal: 0,
            expectedCurrentOrdinal: 1,
            targets: [homeTarget, s1Target],
          });
          assert.equal(partialRollback.outcome, "partial");
          assert.equal(
            partialRollback.targets.find((entry) => entry.target.environmentId === envHome)?.result
              .status,
            "restored",
          );
          assert.equal(
            partialRollback.targets.find((entry) => entry.target.environmentId === envS1)?.result
              .status,
            "conflict",
          );
          assert.equal(yield* fs.readFileString(path.join(homeCwd, "app.txt")), "home-v0\n");
          assert.equal(
            yield* fs.readFileString(path.join(s1Cwd, "other.txt")),
            "concurrent-user-edit\n",
          );

          const recordedRollback = yield* service.getRecordedRollback({
            scopeId,
            targetOrdinal: 0,
          });
          assert.equal(recordedRollback?.outcome, "partial");

          yield* fs.writeFileString(path.join(s1Cwd, "other.txt"), "keep\n");
          const cleanS1Rollback = yield* service.rollbackWorkspaces({
            scopeId,
            targetOrdinal: 0,
            expectedCurrentOrdinal: 1,
            targets: [s1Target],
            staleOrdinals: [1],
          });
          assert.equal(cleanS1Rollback.outcome, "succeeded");
          assert.equal(yield* fs.readFileString(path.join(s1Cwd, "app.txt")), "s1-v0\n");
        }).pipe(Effect.provide(homeServiceLayer));
      } finally {
        yield* Effect.promise(() => webApp.dispose());
      }
    }).pipe(Effect.provide(layerCheckpointInfra)),
);

it.effect(
  "enforces PeerLinks auth, read-only restrictions, and rejects foreign environment targets",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const rootDir = yield* fs.makeTempDirectoryScoped({ prefix: "mesh-b3-auth-" });
      const s1Cwd = path.join(rootDir, "s1-repo");
      yield* initGitRepo(s1Cwd, { "a.txt": "v0\n" });

      const s1HostLayer = MeshWorkspaceCheckpointHost.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.mock(ServerEnvironment.ServerEnvironment)({
              getEnvironmentId: Effect.succeed(envS1),
            }),
            makeAuthLayer({
              "peer-full": { peerLink: true, access: "full-access" },
              "peer-ro": { peerLink: true, access: "read-only" },
              "non-peer": { peerLink: false, access: "full-access" },
            }),
            makeProjectServiceLayer(new Map([[s1ProjectId, s1Cwd]])),
            layerCheckpointInfra,
          ),
        ),
      );
      const webApp = HttpRouter.toWebHandler(Layer.mergeAll(s1HostLayer, HttpServer.layerServices));

      try {
        const ref0 = CheckpointRef.make(
          "refs/t3/orchestration-v2/mesh-checkpoints/" + "a".repeat(43) + "/ordinal/0",
        );
        const baselineBody = JSON.stringify({
          target: { environmentId: envS1, projectId: s1ProjectId },
          checkpointRef: ref0,
        });

        const unauth = yield* Effect.promise(() =>
          webApp.handler(
            new Request(`http://s1.mesh.test${MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH}`, {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: baselineBody,
            }),
          ),
        );
        assert.equal(unauth.status, 401);

        const nonPeer = yield* Effect.promise(() =>
          webApp.handler(
            new Request(`http://s1.mesh.test${MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH}`, {
              method: "POST",
              headers: {
                authorization: "Bearer non-peer",
                "content-type": "application/json",
              },
              body: baselineBody,
            }),
          ),
        );
        assert.equal(nonPeer.status, 403);

        const readOnlyWrite = yield* Effect.promise(() =>
          webApp.handler(
            new Request(`http://s1.mesh.test${MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH}`, {
              method: "POST",
              headers: {
                authorization: "Bearer peer-ro",
                "content-type": "application/json",
              },
              body: baselineBody,
            }),
          ),
        );
        assert.equal(readOnlyWrite.status, 403);

        const readOnlyDiff = yield* Effect.promise(() =>
          webApp.handler(
            new Request(`http://s1.mesh.test${MESH_WORKSPACE_CHECKPOINT_DIFF_PATH}`, {
              method: "POST",
              headers: {
                authorization: "Bearer peer-ro",
                "content-type": "application/json",
              },
              body: JSON.stringify({
                target: { environmentId: envS1, projectId: s1ProjectId },
                fromCheckpointRef: ref0,
                toCheckpointRef: ref0,
              }),
            }),
          ),
        );
        assert.equal(readOnlyDiff.status, 200);

        const unmanaged = yield* Effect.promise(() =>
          webApp.handler(
            new Request(`http://s1.mesh.test${MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH}`, {
              method: "POST",
              headers: { authorization: "Bearer peer-full", "content-type": "application/json" },
              body: baselineBody.replace(ref0, "refs/heads/main"),
            }),
          ),
        );
        assert.equal(unmanaged.status, 400);
        const foreignEnv = yield* Effect.promise(() =>
          webApp.handler(
            new Request(`http://s1.mesh.test${MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH}`, {
              method: "POST",
              headers: {
                authorization: "Bearer peer-full",
                "content-type": "application/json",
              },
              body: JSON.stringify({
                target: { environmentId: envS2, projectId: s1ProjectId },
                checkpointRef: ref0,
              }),
            }),
          ),
        );
        assert.equal(foreignEnv.status, 400);

        const missingProj = yield* Effect.promise(() =>
          webApp.handler(
            new Request(`http://s1.mesh.test${MESH_WORKSPACE_CHECKPOINT_CAPTURE_BASELINE_PATH}`, {
              method: "POST",
              headers: {
                authorization: "Bearer peer-full",
                "content-type": "application/json",
              },
              body: JSON.stringify({
                target: { environmentId: envS1, projectId: missingProjectId },
                checkpointRef: ref0,
              }),
            }),
          ),
        );
        assert.equal(missingProj.status, 200);
        const missingPayload = (yield* Effect.promise(() => missingProj.json())) as {
          status: string;
        };
        assert.equal(missingPayload.status, "offline");
      } finally {
        yield* Effect.promise(() => webApp.dispose());
      }
    }).pipe(Effect.provide(layerCheckpointInfra)),
);
