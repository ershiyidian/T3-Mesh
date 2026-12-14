import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CheckpointScopeId,
  EnvironmentId,
  ProjectId,
  type ScopedProjectRef,
  type VcsError,
  VcsCheckpointStorageError,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Scope from "effect/Scope";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerConfig from "../config.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as MeshWorkspaceCheckpoint from "./MeshWorkspaceCheckpointService.ts";

const layerServerConfig = ServerConfig.ServerConfig.layerTest(process.cwd(), {
  prefix: "t3-mesh-workspace-checkpoint-test-",
});
const layerVcsProcessTest = VcsProcess.layer.pipe(
  Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);
const layerVcsDriverTest = VcsDriverRegistry.layer.pipe(Layer.provide(layerVcsProcessTest));
const layerCheckpointStoreTest = CheckpointStore.layer.pipe(
  Layer.provideMerge(layerVcsDriverTest),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);
const layerTest = layerCheckpointStoreTest.pipe(
  Layer.provideMerge(SqlitePersistence.layerMemory),
  Layer.provideMerge(layerVcsProcessTest),
  Layer.provideMerge(layerVcsDriverTest),
  Layer.provideMerge(layerServerConfig),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const envHome = EnvironmentId.make("env:home");
const envS1 = EnvironmentId.make("env:s1");
const envS2 = EnvironmentId.make("env:s2");
const envS3 = EnvironmentId.make("env:s3");
const envS4 = EnvironmentId.make("env:s4");

function makeTmpDir(
  prefix = "mesh-checkpoint-test-",
): Effect.Effect<string, PlatformError.PlatformError, FileSystem.FileSystem | Scope.Scope> {
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    return yield* fileSystem.makeTempDirectoryScoped({ prefix });
  });
}

function runCmd(
  cwd: string,
  command: string,
  args: ReadonlyArray<string>,
): Effect.Effect<string, VcsError, VcsProcess.VcsProcess> {
  return Effect.gen(function* () {
    const vcsProcess = yield* VcsProcess.VcsProcess;
    const result = yield* vcsProcess.run({
      operation: "MeshWorkspaceCheckpointService.test.cmd",
      command,
      cwd,
      args,
      timeoutMs: 10_000,
    });
    return result.stdout.trim();
  });
}

function initRepo(
  cwd: string,
  files: Record<string, string>,
): Effect.Effect<
  void,
  VcsError | PlatformError.PlatformError,
  VcsProcess.VcsProcess | FileSystem.FileSystem | Path.Path
> {
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    yield* fileSystem.makeDirectory(cwd, { recursive: true });
    yield* runCmd(cwd, "git", ["init"]);
    yield* runCmd(cwd, "git", ["config", "user.email", "test@test.com"]);
    yield* runCmd(cwd, "git", ["config", "user.name", "Test"]);
    for (const [relPath, contents] of Object.entries(files)) {
      yield* fileSystem.writeFileString(path.join(cwd, relPath), contents);
    }
    yield* runCmd(cwd, "git", ["add", "."]);
    yield* runCmd(cwd, "git", ["commit", "-m", "initial"]);
  });
}

function makeServiceLayer(
  cwds: ReadonlyMap<string, string | null>,
  offlineKeys: ReadonlySet<string> = new Set(),
) {
  return MeshWorkspaceCheckpoint.layer.pipe(
    Layer.provide(
      Layer.effect(
        MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointTransport,
        MeshWorkspaceCheckpoint.makeLocalWorkspaceCheckpointTarget({
          ownerEnvironmentId: envHome,
          resolveCwd: (ref) => {
            const key = MeshWorkspaceCheckpoint.scopedProjectKey(ref);
            if (offlineKeys.has(key)) {
              return Effect.fail(
                new MeshWorkspaceCheckpoint.WorkspaceTargetTransportError({
                  environmentId: ref.environmentId,
                  projectId: ref.projectId,
                  reason: "offline",
                  detail: `Node ${ref.environmentId} is offline.`,
                }),
              );
            }
            return Effect.succeed(cwds.get(key) ?? null);
          },
        }),
      ),
    ),
  );
}

it.layer(layerTest)("MeshWorkspaceCheckpointService", (it) => {
  it.effect(
    "tracks baselines, shell-command file mutations, diffs, and rollbacks independently for same-named repos on different nodes",
    () =>
      Effect.gen(function* () {
        const root = yield* makeTmpDir();
        const path = yield* Path.Path;
        const fileSystem = yield* FileSystem.FileSystem;
        const s1ApiCwd = path.join(root, "node-s1", "api");
        const s2ApiCwd = path.join(root, "node-s2", "api");
        yield* initRepo(s1ApiCwd, {
          "shared.txt": "s1-initial\n",
          "remove-me.txt": "to-be-removed\n",
        });
        yield* initRepo(s2ApiCwd, {
          "shared.txt": "s2-initial\n",
        });

        const s1Target: ScopedProjectRef = {
          environmentId: envS1,
          projectId: ProjectId.make("project:api"),
        };
        const s2Target: ScopedProjectRef = {
          environmentId: envS2,
          projectId: ProjectId.make("project:api"),
        };
        const scopeId = CheckpointScopeId.make("scope:multi-node-api");
        const cwds = new Map<string, string | null>([
          [MeshWorkspaceCheckpoint.scopedProjectKey(s1Target), s1ApiCwd],
          [MeshWorkspaceCheckpoint.scopedProjectKey(s2Target), s2ApiCwd],
        ]);

        yield* Effect.gen(function* () {
          const service = yield* MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointService;

          const baseline = yield* service.captureBaselines({
            scopeId,
            ordinalWithinScope: 0,
            targets: [s1Target, s2Target],
          });
          assert.equal(baseline.outcome, "succeeded");
          assert.equal(baseline.targets.length, 2);
          assert.equal(baseline.targets[0]?.result.status, "ready");
          assert.equal(baseline.targets[1]?.result.status, "ready");

          yield* runCmd(s1ApiCwd, process.execPath, [
            "-e",
            "const fs=require('node:fs');fs.writeFileSync('shared.txt','s1-from-cmd\\n');fs.writeFileSync('generated.txt','created-by-cmd\\n');fs.unlinkSync('remove-me.txt');",
          ]);
          yield* runCmd(s2ApiCwd, process.execPath, [
            "-e",
            "const fs=require('node:fs');fs.writeFileSync('shared.txt','s2-from-cmd\\n');fs.writeFileSync('s2-only.txt','hello\\n');",
          ]);

          const captured = yield* service.captureTurn({
            scopeId,
            ordinalWithinScope: 1,
            baselineOrdinalWithinScope: 0,
            targets: [s1Target, s2Target],
          });
          assert.equal(captured.outcome, "succeeded");
          const s1Capture = captured.targets[0]?.result;
          const s2Capture = captured.targets[1]?.result;
          assert.equal(s1Capture?.status, "ready");
          assert.equal(s2Capture?.status, "ready");
          if (s1Capture?.status === "ready") {
            assert.deepEqual(
              s1Capture.files.map((file) => file.path),
              ["generated.txt", "remove-me.txt", "shared.txt"],
            );
          }
          if (s2Capture?.status === "ready") {
            assert.deepEqual(
              s2Capture.files.map((file) => file.path),
              ["s2-only.txt", "shared.txt"],
            );
          }

          const diffs = yield* service.diffWorkspaces({
            scopeId,
            fromOrdinal: 0,
            toOrdinal: 1,
            targets: [s1Target, s2Target],
          });
          assert.equal(diffs.outcome, "succeeded");
          const s1Diff = diffs.targets[0]?.result;
          const s2Diff = diffs.targets[1]?.result;
          assert.equal(s1Diff?.status, "ready");
          assert.equal(s2Diff?.status, "ready");
          if (s1Diff?.status === "ready") {
            assert.include(s1Diff.patch, "+s1-from-cmd");
            assert.include(s1Diff.patch, "+created-by-cmd");
            assert.notInclude(s1Diff.patch, "s2-from-cmd");
          }
          if (s2Diff?.status === "ready") {
            assert.include(s2Diff.patch, "+s2-from-cmd");
            assert.notInclude(s2Diff.patch, "s1-from-cmd");
          }

          const store = yield* CheckpointStore.CheckpointStore;
          const blocked = yield* Effect.gen(function* () {
            const second = yield* MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointService;
            assert.deepEqual(yield* second.listScopeRecords(scopeId), {
              baselines: [baseline],
              captures: [captured],
            });
            return yield* second.rollbackWorkspaces({
              scopeId,
              targetOrdinal: 0,
              expectedCurrentOrdinal: 1,
              targets: [s1Target],
            });
          }).pipe(
            Effect.provide(Layer.fresh(makeServiceLayer(cwds))),
            Effect.provideService(CheckpointStore.CheckpointStore, {
              ...store,
              listAuthoredPaths: (args) =>
                args.toCheckpointRef.includes("/probe/")
                  ? Effect.fail(
                      new VcsCheckpointStorageError({
                        operation: "probe",
                        cwd: args.cwd,
                        stage: "isolate",
                        cause: new Error("unavailable"),
                      }),
                    )
                  : store.listAuthoredPaths(args),
            }),
          );
          assert.equal(blocked.targets[0]?.result.status, "error");
          assert.equal(
            yield* fileSystem.readFileString(path.join(s1ApiCwd, "shared.txt")),
            "s1-from-cmd\n",
          );
          const rollback = yield* service.rollbackWorkspaces({
            scopeId,
            targetOrdinal: 0,
            expectedCurrentOrdinal: 1,
            targets: [s1Target, s2Target],
            staleOrdinals: [1],
          });
          assert.equal(rollback.outcome, "succeeded");
          assert.equal(rollback.targets[0]?.result.status, "restored");
          assert.equal(rollback.targets[1]?.result.status, "restored");

          assert.equal(
            yield* fileSystem.readFileString(path.join(s1ApiCwd, "shared.txt")),
            "s1-initial\n",
          );
          assert.equal(
            yield* fileSystem.readFileString(path.join(s1ApiCwd, "remove-me.txt")),
            "to-be-removed\n",
          );
          assert.isFalse(yield* fileSystem.exists(path.join(s1ApiCwd, "generated.txt")));
          assert.equal(
            yield* fileSystem.readFileString(path.join(s2ApiCwd, "shared.txt")),
            "s2-initial\n",
          );
          assert.isFalse(yield* fileSystem.exists(path.join(s2ApiCwd, "s2-only.txt")));
        }).pipe(Effect.provide(makeServiceLayer(cwds)));
      }),
  );

  it.effect(
    "refuses to overwrite external concurrent edits on rollback and reports partial outcome per target",
    () =>
      Effect.gen(function* () {
        const root = yield* makeTmpDir();
        const path = yield* Path.Path;
        const fileSystem = yield* FileSystem.FileSystem;
        const s1Cwd = path.join(root, "s1", "api");
        const s2Cwd = path.join(root, "s2", "api");
        yield* initRepo(s1Cwd, { "app.ts": "export const v = 1;\n" });
        yield* initRepo(s2Cwd, { "app.ts": "export const v = 1;\n" });

        const s1Target: ScopedProjectRef = {
          environmentId: envS1,
          projectId: ProjectId.make("project:api-1"),
        };
        const s2Target: ScopedProjectRef = {
          environmentId: envS2,
          projectId: ProjectId.make("project:api-2"),
        };
        const scopeId = CheckpointScopeId.make("scope:concurrent-conflict");
        const cwds = new Map<string, string | null>([
          [MeshWorkspaceCheckpoint.scopedProjectKey(s1Target), s1Cwd],
          [MeshWorkspaceCheckpoint.scopedProjectKey(s2Target), s2Cwd],
        ]);

        yield* Effect.gen(function* () {
          const service = yield* MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointService;
          yield* service.captureBaselines({
            scopeId,
            ordinalWithinScope: 0,
            targets: [s1Target, s2Target],
          });

          yield* fileSystem.writeFileString(path.join(s1Cwd, "app.ts"), "export const v = 2;\n");
          yield* fileSystem.writeFileString(path.join(s2Cwd, "app.ts"), "export const v = 2;\n");
          yield* service.captureTurn({
            scopeId,
            ordinalWithinScope: 1,
            baselineOrdinalWithinScope: 0,
            targets: [s1Target, s2Target],
          });

          yield* fileSystem.writeFileString(path.join(s2Cwd, "app.ts"), "export const v = 999;\n");
          yield* fileSystem.writeFileString(
            path.join(s2Cwd, "user-concurrent.txt"),
            "do not overwrite\n",
          );

          const rollback = yield* service.rollbackWorkspaces({
            scopeId,
            targetOrdinal: 0,
            expectedCurrentOrdinal: 1,
            targets: [s1Target, s2Target],
          });
          assert.equal(rollback.outcome, "partial");
          assert.equal(rollback.targets[0]?.result.status, "restored");
          const s2Result = rollback.targets[1]?.result;
          assert.equal(s2Result?.status, "conflict");
          if (s2Result?.status === "conflict") {
            assert.deepEqual(s2Result.conflictingPaths, ["app.ts", "user-concurrent.txt"]);
            assert.isFalse(s2Result.headChanged);
          }

          assert.equal(
            yield* fileSystem.readFileString(path.join(s1Cwd, "app.ts")),
            "export const v = 1;\n",
          );
          assert.equal(
            yield* fileSystem.readFileString(path.join(s2Cwd, "app.ts")),
            "export const v = 999;\n",
          );
          assert.equal(
            yield* fileSystem.readFileString(path.join(s2Cwd, "user-concurrent.txt")),
            "do not overwrite\n",
          );
        }).pipe(Effect.provide(makeServiceLayer(cwds)));
      }),
  );

  it.effect("detects external HEAD commit drift and preserves untouched workspaces", () =>
    Effect.gen(function* () {
      const root = yield* makeTmpDir();
      const path = yield* Path.Path;
      const fileSystem = yield* FileSystem.FileSystem;
      const s1Cwd = path.join(root, "s1", "repo");
      const s2Cwd = path.join(root, "s2", "repo");
      yield* initRepo(s1Cwd, { "app.ts": "v1\n" });
      yield* initRepo(s2Cwd, { "keep.ts": "v1\n" });

      const s1Target: ScopedProjectRef = {
        environmentId: envS1,
        projectId: ProjectId.make("project:head-drift"),
      };
      const s2Target: ScopedProjectRef = {
        environmentId: envS2,
        projectId: ProjectId.make("project:untouched"),
      };
      const scopeId = CheckpointScopeId.make("scope:head-drift-and-untouched");
      const cwds = new Map<string, string | null>([
        [MeshWorkspaceCheckpoint.scopedProjectKey(s1Target), s1Cwd],
        [MeshWorkspaceCheckpoint.scopedProjectKey(s2Target), s2Cwd],
      ]);

      yield* Effect.gen(function* () {
        const service = yield* MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointService;
        yield* service.captureBaselines({
          scopeId,
          ordinalWithinScope: 0,
          targets: [s1Target, s2Target],
        });

        yield* fileSystem.writeFileString(path.join(s1Cwd, "app.ts"), "v2\n");
        yield* service.captureTurn({
          scopeId,
          ordinalWithinScope: 1,
          baselineOrdinalWithinScope: 0,
          targets: [s1Target, s2Target],
        });

        yield* runCmd(s1Cwd, "git", ["add", "app.ts"]);
        yield* runCmd(s1Cwd, "git", ["commit", "-m", "external user commit"]);
        yield* fileSystem.writeFileString(path.join(s2Cwd, "notes.txt"), "user note\n");

        const rollback = yield* service.rollbackWorkspaces({
          scopeId,
          targetOrdinal: 0,
          expectedCurrentOrdinal: 1,
          targets: [s1Target, s2Target],
        });
        assert.equal(rollback.outcome, "partial");
        const s1Result = rollback.targets[0]?.result;
        assert.equal(s1Result?.status, "conflict");
        if (s1Result?.status === "conflict") {
          assert.isTrue(s1Result.headChanged);
        }
        assert.equal(rollback.targets[1]?.result.status, "unchanged");
        assert.equal(yield* fileSystem.readFileString(path.join(s1Cwd, "app.ts")), "v2\n");
        assert.equal(
          yield* fileSystem.readFileString(path.join(s2Cwd, "notes.txt")),
          "user note\n",
        );
      }).pipe(Effect.provide(makeServiceLayer(cwds)));
    }),
  );

  it.effect(
    "surfaces non-git, disconnected disk, and offline node failures per target without blocking healthy targets",
    () =>
      Effect.gen(function* () {
        const root = yield* makeTmpDir();
        const path = yield* Path.Path;
        const fileSystem = yield* FileSystem.FileSystem;
        const healthyCwd = path.join(root, "healthy");
        const nonGitCwd = path.join(root, "plain-dir");
        const missingCwd = path.join(root, "disconnected-disk");
        yield* initRepo(healthyCwd, { "main.txt": "before\n" });
        yield* fileSystem.makeDirectory(nonGitCwd, { recursive: true });

        const healthyTarget: ScopedProjectRef = {
          environmentId: envS1,
          projectId: ProjectId.make("project:healthy"),
        };
        const nonGitTarget: ScopedProjectRef = {
          environmentId: envS2,
          projectId: ProjectId.make("project:non-git"),
        };
        const missingTarget: ScopedProjectRef = {
          environmentId: envS3,
          projectId: ProjectId.make("project:disconnected"),
        };
        const offlineTarget: ScopedProjectRef = {
          environmentId: envS4,
          projectId: ProjectId.make("project:offline"),
        };
        const targets = [healthyTarget, nonGitTarget, missingTarget, offlineTarget];
        const scopeId = CheckpointScopeId.make("scope:partial-failures");
        const cwds = new Map<string, string | null>([
          [MeshWorkspaceCheckpoint.scopedProjectKey(healthyTarget), healthyCwd],
          [MeshWorkspaceCheckpoint.scopedProjectKey(nonGitTarget), nonGitCwd],
          [MeshWorkspaceCheckpoint.scopedProjectKey(missingTarget), missingCwd],
        ]);
        const offlineKeys = new Set([MeshWorkspaceCheckpoint.scopedProjectKey(offlineTarget)]);

        yield* Effect.gen(function* () {
          const service = yield* MeshWorkspaceCheckpoint.MeshWorkspaceCheckpointService;
          const baseline = yield* service.captureBaselines({
            scopeId,
            ordinalWithinScope: 0,
            targets,
          });
          assert.equal(baseline.outcome, "partial");
          assert.deepEqual(
            baseline.targets.map((entry) => entry.result.status),
            ["ready", "not_git", "offline", "offline"],
          );

          yield* fileSystem.writeFileString(path.join(healthyCwd, "main.txt"), "after\n");
          const captured = yield* service.captureTurn({
            scopeId,
            ordinalWithinScope: 1,
            baselineOrdinalWithinScope: 0,
            targets,
          });
          assert.equal(captured.outcome, "partial");
          assert.deepEqual(
            captured.targets.map((entry) => entry.result.status),
            ["ready", "not_git", "offline", "offline"],
          );

          const rollback = yield* service.rollbackWorkspaces({
            scopeId,
            targetOrdinal: 0,
            expectedCurrentOrdinal: 1,
            targets,
          });
          assert.equal(rollback.outcome, "partial");
          assert.deepEqual(
            rollback.targets.map((entry) => entry.result.status),
            ["restored", "not_git", "offline", "offline"],
          );
          assert.equal(
            yield* fileSystem.readFileString(path.join(healthyCwd, "main.txt")),
            "before\n",
          );
        }).pipe(Effect.provide(makeServiceLayer(cwds, offlineKeys)));
      }),
  );
});
