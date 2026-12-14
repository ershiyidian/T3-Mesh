import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { EnvironmentId, MESH_CODEX, resolveMeshSourceInstance } from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as MeshCodexApi from "./MeshCodexApi.ts";

const makeNodeLayer = (baseDir: string) => {
  const baseLayer = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
  const configLayer = ServerConfig.ServerConfig.layerTest(baseDir, baseDir).pipe(
    Layer.provide(baseLayer),
  );
  const secretLayer = ServerSecretStore.layer.pipe(
    Layer.provide(Layer.mergeAll(configLayer, baseLayer)),
  );
  const settingsLayer = ServerSettings.layerTest();
  return Layer.mergeAll(baseLayer, configLayer, secretLayer, settingsLayer);
};

const readSavedCodexVars = Effect.gen(function* () {
  const settings = yield* ServerSettings.ServerSettingsService;
  const current = yield* settings.getSettings;
  const source = resolveMeshSourceInstance(MESH_CODEX, current.providerInstances);
  const apiKey = source.environment?.findLast((v) => v.name === "OPENAI_API_KEY")?.value ?? null;
  const baseUrl = source.environment?.findLast((v) => v.name === "OPENAI_BASE_URL")?.value ?? null;
  return { apiKey, baseUrl };
});

it.effect(
  "seals credentials without plaintext, reconciles recipient envelopes, and preserves working credentials on invalid envelopes",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const homeDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-mesh-api-home-" });
      const peerDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-mesh-api-peer-" });
      const homeId = EnvironmentId.make("env-home");
      const peerId = EnvironmentId.make("env-peer");
      const secretKey = "sk-test-mesh-codex-secret-987654";

      const homeLayer = makeNodeLayer(homeDir);
      const peerLayer = makeNodeLayer(peerDir);

      const peerRecipient = yield* MeshCodexApi.recipient(peerId).pipe(Effect.provide(peerLayer));
      const homeRecipient = yield* MeshCodexApi.recipient(homeId).pipe(Effect.provide(homeLayer));

      const envelopes = yield* Effect.gen(function* () {
        yield* MeshCodexApi.update(homeId, {
          operation: "save",
          baseUrl: "https://proxy.example.com/v1/",
          apiKey: Redacted.make(secretKey),
        });
        const savedHome = yield* readSavedCodexVars;
        expect(savedHome.apiKey).not.toContain(secretKey);
        expect(MeshCodexApi.isSealedCodexEnvelope(savedHome.apiKey)).toBe(true);
        return yield* MeshCodexApi.sealForRecipients(homeId, [homeRecipient, peerRecipient]);
      }).pipe(Effect.provide(homeLayer));

      expect(MeshCodexApi.isSealedCodexEnvelope(envelopes[peerId])).toBe(true);
      expect(envelopes[peerId]).not.toContain(secretKey);
      expect(MeshCodexApi.isSealedCodexEnvelope(secretKey)).toBe(false);
      expect(MeshCodexApi.isSealedCodexEnvelope("not-a-jwe")).toBe(false);

      yield* Effect.gen(function* () {
        const applied = yield* MeshCodexApi.reconcileClusterCodexEnvelopes(peerId, envelopes);
        expect(applied).toEqual({ status: "applied", baseUrl: "https://proxy.example.com/v1" });
        const saved = yield* readSavedCodexVars;
        expect(saved.baseUrl).toBe("https://proxy.example.com/v1");
        expect(saved.apiKey).not.toContain(secretKey);
        expect(typeof saved.apiKey).toBe("string");
        expect(yield* MeshCodexApi.resolveApiKey(peerId, String(saved.apiKey))).toBe(secretKey);

        const plaintextAttempt = yield* MeshCodexApi.reconcileClusterCodexEnvelopes(peerId, {
          [peerId]: secretKey,
        });
        expect(plaintextAttempt.status).toBe("failed");

        const wrongRecipientAttempt = yield* MeshCodexApi.reconcileClusterCodexEnvelopes(peerId, {
          [peerId]: envelopes[homeId]!,
        });
        expect(wrongRecipientAttempt.status).toBe("failed");

        const missingAttempt = yield* MeshCodexApi.reconcileClusterCodexEnvelopes(peerId, {
          [homeId]: envelopes[homeId]!,
        });
        expect(missingAttempt.status).toBe("preserved");

        const afterFailures = yield* readSavedCodexVars;
        expect(afterFailures.baseUrl).toBe("https://proxy.example.com/v1");
        expect(typeof afterFailures.apiKey).toBe("string");
        expect(yield* MeshCodexApi.resolveApiKey(peerId, String(afterFailures.apiKey))).toBe(
          secretKey,
        );
      }).pipe(Effect.provide(peerLayer));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
