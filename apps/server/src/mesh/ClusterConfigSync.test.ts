import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { EnvironmentId } from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Hex from "effect/encoding/Hex";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { HttpClient, HttpClientResponse } from "effect/http";
import * as CodexInstallation from "../provider/CodexInstallation.ts";
import * as ModelManifest from "../provider/ModelManifest.ts";
import { makeClusterConfigReconciler } from "./ClusterConfigReconciler.ts";
import {
  clusterConfigStatePath,
  getHubClusterFieldSyncState,
  mergeClusterFieldSyncState,
  readPersistedClusterConfigState,
  resetHubClusterFieldSyncStateForTests,
  type ClusterFieldSyncState,
} from "./ClusterConfigSync.ts";

const BASE_ARCHIVE = Buffer.from(
  "H4sIAAAAAAAC/+3W0W6DIBQGYB/FcD0sKNSkD7J7aom6tmAQtzXL3n3QZM3qdWVt+n8XoCckJp78wLY3q8bu9Ge2HBbUUp7nYD4H8s9zrNdSsCxnWQLT6JULn8ye09K9h/u2/c0/jSM9xqGzo0+bf3Gdf15WQiD/Kdy61/CA+z8dlO9Wrv2387+c5Z9VZY38p7BY0+Gh8t/sVauLt9Ga9Pnnop7ln1e4/6fxRQ7qZCf/qt3YW0M2OX/JyfvljbCCy3XBSaiGH9VqH4tKuaZbC6qG4aDpTrmP3sQV2nh3Gmxvzqsud0vyjaABAAAAAAAAAAAAAAAk8gOq19rvACgAAA==",
  "base64",
);
const TARGET_VERSION = "0.163.0";
const TARGET_ARCHIVE = Buffer.from(
  "H4sIAAAAAAACA+3WzY7CIBQF4D5Kw1oqtNQmPoh7rKStP9BQdMaYefcBE43T9RQ1nm8B7Q1Jk94cYN3peW026juZDvOqsrzO3nj2yofnUK9KwZKUJREcByet/2TymabuPby29S3/NIz0EIbWDC5u/sXf/PO8EAL5j+G/ew1vuP/TXrp2bpunnf/5KP+syCvkP4bJmg5vlf96JxuVbQej4+efi2qUf17g/h/Hhezl2RzdStmhM5osUz5Lyen+RljGF0XGiK/6H9UoF4pS2rpdCCr7fq/oRtqvTocVSjt77k2nr6vud0vyg6ABAAAAAAAAAAAAAABE8gvVbjvaACgAAA==",
  "base64",
);
const BASE_ASSET = {
  version: "0.156.1",
  target: "aarch64-apple-darwin",
  url: "https://github.com/openai/codex/releases/download/test/package.tar.gz",
  archiveBytes: BASE_ARCHIVE.length,
};
const TARGET_RELEASE_URL = `https://github.com/openai/codex/releases/download/rust-v${TARGET_VERSION}`;

const terminalState = (installation: CodexInstallation.CodexInstallation["Service"]) =>
  installation.changes.pipe(
    Stream.filter((state) => ["succeeded", "failed", "cancelled"].includes(state.phase)),
    Stream.runHead,
    Effect.map(Option.getOrThrow),
  );

const makeCodexHarness = Effect.fn("test.clusterConfig.makeCodex")(function* (input: {
  readonly baseDir: string;
  readonly responses?: Readonly<Record<string, () => Response>>;
  readonly downloadStatus?: number;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const testFs: FileSystem.FileSystem = {
    ...fs,
    stat: (targetPath) =>
      fs
        .stat(targetPath)
        .pipe(
          Effect.map((info) =>
            path.sep === "\\" && info.type === "File" ? { ...info, mode: info.mode | 0o111 } : info,
          ),
        ),
  };
  const digest = yield* Digest.Digest;
  const baseSha = Hex.encode(yield* digest.digest(Digest.sha256, BASE_ARCHIVE).pipe(Effect.orDie));
  const requestedUrls: Array<string> = [];
  const installation = yield* CodexInstallation.makeCodexInstallation({
    baseDir: input.baseDir,
    releaseAsset: { ...BASE_ASSET, sha256: baseSha },
    validate: () => Effect.void,
  }).pipe(
    Effect.provideService(FileSystem.FileSystem, testFs),
    Effect.provideService(ModelManifest.ModelManifest, {
      current: Effect.succeed(ModelManifest.BUNDLED_MODEL_MANIFEST),
      refresh: Effect.succeed(ModelManifest.BUNDLED_MODEL_MANIFEST),
      forceRefresh: Effect.succeed(ModelManifest.BUNDLED_MODEL_MANIFEST),
      refreshOnDemand: Effect.succeed(ModelManifest.BUNDLED_MODEL_MANIFEST),
      refreshInBackground: Effect.void,
    }),
    Effect.provideService(HostProcess.Platform, "darwin"),
    Effect.provideService(HostProcess.Architecture, "arm64"),
    Effect.provideService(HostProcess.Environment, { PATH: "" }),
    Effect.provideService(
      HttpClient.HttpClient,
      HttpClient.make((request) =>
        Effect.sync(() => {
          requestedUrls.push(request.url);
          const respond = input.responses?.[request.url];
          if (respond) return HttpClientResponse.fromWeb(request, respond());
          return Object.defineProperty(
            HttpClientResponse.fromWeb(
              request,
              new Response(null, { status: input.downloadStatus ?? 200 }),
            ),
            "stream",
            { value: Stream.succeed(BASE_ARCHIVE) },
          );
        }),
      ),
    ),
  );
  return { installation, requestedUrls };
});

const targetResponses = (checksum: string): Readonly<Record<string, () => Response>> => ({
  [`${TARGET_RELEASE_URL}/codex-package_SHA256SUMS`]: () =>
    new Response(`${checksum}  codex-package-aarch64-apple-darwin.tar.gz\n`),
  [`${TARGET_RELEASE_URL}/codex-package-aarch64-apple-darwin.tar.gz`]: () =>
    new Response(TARGET_ARCHIVE),
});

it.effect(
  "jumps directly to latest desired version after missing two offline config revisions and ignores stale rollbacks",
  () =>
    Effect.gen(function* () {
      resetHubClusterFieldSyncStateForTests();
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-cluster-config-sync-" });
      const homeId = EnvironmentId.make("env-home");
      const nodeId = EnvironmentId.make("env-s1");
      const digest = yield* Digest.Digest;
      const targetSha = Hex.encode(
        yield* digest.digest(Digest.sha256, TARGET_ARCHIVE).pipe(Effect.orDie),
      );
      const { installation, requestedUrls } = yield* makeCodexHarness({
        baseDir,
        responses: targetResponses(targetSha),
      });
      yield* installation.start;
      yield* terminalState(installation);

      const reconciler = yield* makeClusterConfigReconciler({
        baseDir,
        environmentId: nodeId,
        applySettingsFields: () => Effect.void,
        codexInstallation: installation,
      });

      const rev1: ClusterFieldSyncState = {
        version: 2,
        clusterId: "cluster-mesh",
        fields: {
          globalSystemPrompt: {
            value: "prompt-v1",
            clock: { rev: 1, nodeId: homeId },
            updatedAt: 10,
          },
          desiredCodexVersion: {
            value: "0.156.1",
            clock: { rev: 1, nodeId: homeId },
            updatedAt: 10,
          },
        },
      };
      const firstOutcome = yield* reconciler.reconcileIncoming(rev1);
      expect(firstOutcome.appliedFields).toContain("desiredCodexVersion");
      expect((yield* installation.resolve()).version).toBe("0.156.1");

      const rev3: ClusterFieldSyncState = {
        version: 2,
        clusterId: "cluster-mesh",
        fields: {
          globalSystemPrompt: {
            value: "prompt-v3",
            clock: { rev: 3, nodeId: homeId },
            updatedAt: 30,
          },
          desiredCodexVersion: {
            value: TARGET_VERSION,
            clock: { rev: 3, nodeId: homeId },
            updatedAt: 30,
          },
          egressPreferencesJson: {
            value: JSON.stringify({ preferredNode: "s2" }),
            clock: { rev: 3, nodeId: homeId },
            updatedAt: 30,
          },
        },
      };
      const thirdOutcome = yield* reconciler.reconcileIncoming(rev3);
      expect(thirdOutcome.failedFields).toEqual([]);
      expect(thirdOutcome.snapshot.applied?.fields.desiredCodexVersion?.value).toBe(TARGET_VERSION);
      expect(thirdOutcome.snapshot.applied?.fields.globalSystemPrompt?.value).toBe("prompt-v3");
      expect((yield* installation.resolve()).version).toBe(TARGET_VERSION);
      expect(requestedUrls.some((url) => url.includes("0.160.0"))).toBe(false);

      const staleOutcome = yield* reconciler.reconcileIncoming(rev1);
      expect(staleOutcome.appliedFields).toEqual([]);
      expect(staleOutcome.snapshot.desired?.fields.desiredCodexVersion?.value).toBe(TARGET_VERSION);
      expect(staleOutcome.snapshot.applied?.fields.desiredCodexVersion?.value).toBe(TARGET_VERSION);
      expect(staleOutcome.snapshot.desired?.fields.globalSystemPrompt?.value).toBe("prompt-v3");
      expect((yield* installation.resolve()).version).toBe(TARGET_VERSION);
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);

it.effect(
  "preserves previous working runtime on failed upgrade without reverting desired config and survives offline cold start",
  () =>
    Effect.gen(function* () {
      resetHubClusterFieldSyncStateForTests();
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-cluster-config-fallback-" });
      const homeId = EnvironmentId.make("env-home");
      const nodeId = EnvironmentId.make("env-s1");

      const initial = yield* makeCodexHarness({
        baseDir,
        responses: targetResponses("0".repeat(64)),
      });
      yield* initial.installation.start;
      yield* terminalState(initial.installation);
      const leaseScope = yield* Scope.make();
      const activeLease = yield* initial.installation.acquire().pipe(Scope.provide(leaseScope));
      expect(activeLease.version).toBe("0.156.1");

      const reconciler = yield* makeClusterConfigReconciler({
        baseDir,
        environmentId: nodeId,
        applySettingsFields: () => Effect.void,
        codexInstallation: initial.installation,
      });
      yield* reconciler.reconcileIncoming({
        version: 2,
        clusterId: "cluster-mesh",
        fields: {
          globalSystemPrompt: {
            value: "stable-prompt",
            clock: { rev: 1, nodeId: homeId },
            updatedAt: 1,
          },
          desiredCodexVersion: {
            value: "0.156.1",
            clock: { rev: 1, nodeId: homeId },
            updatedAt: 1,
          },
        },
      });

      const failedOutcome = yield* reconciler.reconcileIncoming({
        version: 2,
        clusterId: "cluster-mesh",
        fields: {
          desiredCodexVersion: {
            value: TARGET_VERSION,
            clock: { rev: 2, nodeId: homeId },
            updatedAt: 2,
          },
        },
      });
      expect(failedOutcome.failedFields).toHaveLength(1);
      expect(failedOutcome.failedFields[0]?.field).toBe("desiredCodexVersion");
      expect(failedOutcome.snapshot.desired?.fields.desiredCodexVersion?.value).toBe(
        TARGET_VERSION,
      );
      expect(failedOutcome.snapshot.applied?.fields.desiredCodexVersion?.value).toBe("0.156.1");
      expect((yield* initial.installation.resolve()).version).toBe("0.156.1");
      yield* Scope.close(leaseScope, Exit.void);

      resetHubClusterFieldSyncStateForTests();
      const offline = yield* makeCodexHarness({
        baseDir,
        downloadStatus: 503,
      });
      const offlineReconciler = yield* makeClusterConfigReconciler({
        baseDir,
        environmentId: nodeId,
        applySettingsFields: () => Effect.void,
        codexInstallation: offline.installation,
      });
      const loaded = yield* offlineReconciler.load();
      expect(loaded.applied?.fields.globalSystemPrompt?.value).toBe("stable-prompt");
      expect(loaded.applied?.fields.desiredCodexVersion?.value).toBe("0.156.1");
      expect(loaded.desired?.fields.desiredCodexVersion?.value).toBe(TARGET_VERSION);
      expect(loaded.lastApplyFailure?.field).toBe("desiredCodexVersion");
      expect(getHubClusterFieldSyncState()?.fields.desiredCodexVersion?.value).toBe(TARGET_VERSION);
      expect((yield* offline.installation.resolve()).version).toBe("0.156.1");

      const staged = yield* offlineReconciler.stageLocalEdit({
        clusterId: "cluster-mesh",
        globalSystemPrompt: "offline-local-edit",
      });
      expect(staged.snapshot.pendingPublish?.fields.globalSystemPrompt?.value).toBe(
        "offline-local-edit",
      );
      expect(staged.snapshot.applied?.fields.globalSystemPrompt?.value).toBe("offline-local-edit");
      expect((staged.snapshot.pendingPublish?.fields.globalSystemPrompt?.clock.rev ?? 0) > 2).toBe(
        true,
      );

      const failedFlush = yield* offlineReconciler.flushPendingPublish(() =>
        Effect.fail("home offline"),
      );
      expect(failedFlush.published).toBe(false);
      expect(failedFlush.snapshot.pendingPublish?.fields.globalSystemPrompt?.value).toBe(
        "offline-local-edit",
      );

      const first = yield* offlineReconciler.flushPendingPublish(() =>
        offlineReconciler
          .stageLocalEdit({ clusterId: "cluster-mesh", globalSystemPrompt: "during-publish" })
          .pipe(Effect.asVoid),
      );
      expect(first.snapshot.pendingPublish?.fields.globalSystemPrompt?.value).toBe(
        "during-publish",
      );
      const publishedStates: Array<ClusterFieldSyncState> = [];
      const flushed = yield* offlineReconciler.flushPendingPublish((state) =>
        Effect.sync(() => {
          publishedStates.push(state);
        }),
      );
      expect(flushed.published).toBe(true);
      expect(publishedStates).toHaveLength(1);
      expect(flushed.snapshot.pendingPublish).toBeNull();
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);

it.effect("rejects plaintext secrets in sealedCodexEnvelopes before persisting to disk", () =>
  Effect.gen(function* () {
    resetHubClusterFieldSyncStateForTests();
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-cluster-config-secrets-" });
    const nodeId = EnvironmentId.make("env-s1");
    const leakedKey = "sk-plaintext-secret-value-must-never-persist";

    const merged = mergeClusterFieldSyncState(null, {
      version: 2,
      clusterId: "cluster-mesh",
      fields: {
        globalSystemPrompt: { value: "safe-prompt", clock: { rev: 1, nodeId }, updatedAt: 1 },
        sealedCodexEnvelopes: {
          value: { [nodeId]: leakedKey },
          clock: { rev: 1, nodeId },
          updatedAt: 1,
        },
      },
    });
    expect(merged.next.fields.sealedCodexEnvelopes).toBeUndefined();
    expect(merged.next.fields.globalSystemPrompt?.value).toBe("safe-prompt");

    const reconciler = yield* makeClusterConfigReconciler({
      baseDir,
      environmentId: nodeId,
    });
    const outcome = yield* reconciler.reconcileIncoming({
      version: 2,
      clusterId: "cluster-mesh",
      fields: {
        globalSystemPrompt: { value: "safe-prompt", clock: { rev: 2, nodeId }, updatedAt: 2 },
        sealedCodexEnvelopes: {
          value: { [nodeId]: leakedKey },
          clock: { rev: 2, nodeId },
          updatedAt: 2,
        },
      },
    });
    expect(outcome.rejectedFields).toEqual(["sealedCodexEnvelopes"]);
    expect(outcome.snapshot.pendingFields).toContain("globalSystemPrompt");
    expect(outcome.appliedFields).toEqual([]);
    const persisted = yield* readPersistedClusterConfigState(baseDir);
    expect(persisted.desired?.fields.sealedCodexEnvelopes).toBeUndefined();
    const rawFile = yield* fs.readFileString(clusterConfigStatePath(baseDir, path));
    expect(rawFile).not.toContain(leakedKey);
  }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);
