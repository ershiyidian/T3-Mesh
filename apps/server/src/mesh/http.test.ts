import {
  AuthSessionId,
  AuthAccessWriteScope,
  AuthFilesystemWriteScope,
  AuthOrchestrationOperateScope,
  EnvironmentAuthenticatedAuth,
  EnvironmentAuthenticatedPrincipal,
  EnvironmentHttpApi,
  EnvironmentId,
  MessageId,
  ThreadId,
} from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import * as SqlClient from "effect/sql/SqlClient";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as NodeServices from "@effect/platform-node/NodeServices";

import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerRuntimeStartup from "../serverRuntimeStartup.ts";
import {
  configureClusterTrustRuntime,
  generateClusterRootCa,
  generateNodeKeyPair,
  issueNodeCertificate,
  issueRevocationList,
} from "./ClusterTrust.ts";
import * as Backups from "./MeshCheckpointBackups.ts";
import * as Continuation from "./MeshContinuationService.ts";
import * as MeshEventReplication from "./MeshEventReplication.ts";
import {
  buildDeliveryId,
  ingestHomeQaDelta,
  listHomeQaThreads,
  readHomeQaThread,
  readHomeQaThreadByLegacyRef,
  resolveClusterThreadRef,
} from "./MeshHomeQaArchive.ts";
import { MeshPlannedHandoff } from "./MeshPlannedHandoff.ts";
import * as MeshContinuationHttp from "./http.ts";

const authPrincipal = {
  sessionId: AuthSessionId.make("http-test-session"),
  subject: "tester",
  method: "bearer-access-token" as const,
  scopes: new Set(["orchestration:read" as const]),
};

function makeApiHandler(input: {
  readonly sql: SqlClient.SqlClient;
  readonly stateDir: string;
  writable?: boolean;
  planned?: MeshPlannedHandoff["Service"];
}) {
  const api = HttpApi.make("environment").add(EnvironmentHttpApi.groups.meshContinuation);
  const apiLayer = HttpApiBuilder.layer(api).pipe(
    Layer.provide(MeshContinuationHttp.layer),
    Layer.provide(input.planned ? Layer.succeed(MeshPlannedHandoff, input.planned) : Layer.empty),
    Layer.provide(HttpServer.layerServices),
    Layer.provide(
      Layer.succeed(EnvironmentAuthenticatedAuth, (effect) =>
        effect.pipe(
          Effect.provideService(
            EnvironmentAuthenticatedPrincipal,
            input.writable
              ? {
                  ...authPrincipal,
                  scopes: new Set([
                    AuthAccessWriteScope,
                    AuthFilesystemWriteScope,
                    AuthOrchestrationOperateScope,
                  ]),
                }
              : authPrincipal,
          ),
        ),
      ),
    ),
    Layer.provide(
      Layer.succeed(
        Continuation.MeshContinuationService,
        {} as Continuation.MeshContinuationService["Service"],
      ),
    ),
    Layer.provide(
      Layer.succeed(Backups.MeshCheckpointBackups, {} as Backups.MeshCheckpointBackups["Service"]),
    ),
    Layer.provide(
      Layer.succeed(ServerRuntimeStartup.ServerRuntimeStartup, {
        awaitCommandReady: Effect.void,
        markHttpListening: Effect.void,
        enqueueCommand: <A, E, R>(effect: Effect.Effect<A, E, R>) => effect,
      }),
    ),
    Layer.provide(
      Layer.succeed(ServerConfig.ServerConfig, {
        stateDir: input.stateDir,
        port: 3773,
      } as ServerConfig.ServerConfig["Service"]),
    ),
    Layer.provide(
      Layer.succeed(MeshEventReplication.MeshEventReplication, {
        readCachedThreadProjection: () => Effect.succeed(null),
        readCachedShellSnapshot: () =>
          Effect.succeed({
            schemaVersion: 1 as const,
            snapshotSequence: 0,
            projects: [],
            threads: [],
            archivedThreads: [],
          }),
        readHomeQaThread: (args: Parameters<typeof readHomeQaThread>[1]) =>
          readHomeQaThread(input.sql, args),
        readHomeQaThreadByLegacyRef: (args: Parameters<typeof readHomeQaThreadByLegacyRef>[1]) =>
          readHomeQaThreadByLegacyRef(input.sql, args),
        listHomeQaThreads: (args: Parameters<typeof listHomeQaThreads>[1]) =>
          listHomeQaThreads(input.sql, args),
      } as unknown as MeshEventReplication.MeshEventReplication["Service"]),
    ),
  );
  return HttpRouter.toWebHandler(apiLayer, { disableLogger: true });
}

it.layer(Layer.merge(SqlitePersistence.layerMemory, NodeServices.layer))(
  "mesh/http replicatedThreadSnapshot Home QA fallback",
  (it) => {
    it.effect("requires write scopes and fails closed when planned handoff is unavailable", () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const result = {
          threadId: ThreadId.make("t"),
          handoffId: "h",
          sourceEnvironmentId: EnvironmentId.make("a"),
          targetEnvironmentId: EnvironmentId.make("b"),
          writerGeneration: 1,
          sourceFinalSequence: 31,
          targetSnapshotSequence: 42,
          alreadyActivated: false,
        };
        const planned = MeshPlannedHandoff.of({
          execute: (input) =>
            Effect.sync(() => {
              expect(input.targetProjectId).toBe("p");
              return result;
            }),
          abort: (input) =>
            Effect.sync(() => {
              expect(input).toEqual({ threadId: "t", handoffId: "h" });
            }),
        });
        for (const mode of ["unavailable", "denied", "available"]) {
          const { handler, dispose } = makeApiHandler({
            sql,
            stateDir: "unused",
            writable: mode !== "denied",
            ...(mode === "unavailable" ? {} : { planned }),
          });
          try {
            for (const action of ["handoff", "handoff/abort"]) {
              const res = yield* Effect.promise(() =>
                handler(
                  new Request(`https://entry.example.test/api/mesh/continuation/${action}`, {
                    method: "POST",
                    headers: { "content-type": "application/json" },
                    body: JSON.stringify({
                      threadId: "t",
                      handoffId: "h",
                      targetEnvironmentId: "b",
                      targetProjectId: "p",
                    }),
                  }),
                  Context.empty() as never,
                ),
              );
              expect(res.status).toBe(
                mode === "unavailable"
                  ? 400
                  : mode === "denied"
                    ? 403
                    : action === "handoff"
                      ? 200
                      : 204,
              );
              if (res.status === 200)
                expect(yield* Effect.promise(() => res.json())).toEqual(result);
            }
          } finally {
            yield* Effect.promise(() => dispose());
          }
        }
      }),
    );
    it.effect(
      "serves origin-isolated read-only Home QA archive fallback without forging native resume and blocks revoked origins",
      () =>
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const stateDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-mesh-http-qa-" });
          const ca = generateClusterRootCa("cluster-http-qa");
          const selfId = EnvironmentId.make("env-http-entry");
          const originA = EnvironmentId.make("env-http-origin-a");
          const originB = EnvironmentId.make("env-http-origin-b");
          const revokedOrigin = EnvironmentId.make("env-http-revoked");
          const keys = generateNodeKeyPair();
          const crl = issueRevocationList({
            ca,
            clusterEpoch: 2,
            revokedEnvironmentIds: [revokedOrigin],
          });
          yield* fs.writeFileString(
            path.join(stateDir, "cluster-trust.json"),
            JSON.stringify({
              clusterId: ca.clusterId,
              selfEnvironmentId: selfId,
              nodeKeyPair: keys,
              caPublicKeyPem: ca.publicKeyPem,
              caPrivateKeyPem: null,
              certificate: issueNodeCertificate({
                ca,
                environmentId: selfId,
                nodePublicKeyPem: keys.publicKeyPem,
                maxAccess: "full-access",
              }),
              crl,
            }),
          );
          configureClusterTrustRuntime(stateDir, { environmentId: selfId, label: "entry" });

          const sharedRawThreadId = ThreadId.make("thread:shared-http");
          const refA = resolveClusterThreadRef({
            clusterId: ca.clusterId,
            originEnvironmentId: originA,
            originThreadId: sharedRawThreadId,
          });
          const refB = resolveClusterThreadRef({
            clusterId: ca.clusterId,
            logicalThreadId: ThreadId.make("logical:http-origin-b"),
            originEnvironmentId: originB,
            originThreadId: sharedRawThreadId,
          });
          const refRevoked = resolveClusterThreadRef({
            clusterId: ca.clusterId,
            originEnvironmentId: revokedOrigin,
            originThreadId: ThreadId.make("thread:revoked-1"),
          });

          yield* ingestHomeQaDelta(sql, {
            schemaVersion: 1,
            deliveryId: buildDeliveryId(refA, "message.upsert", 7, "m-a1"),
            kind: "message.upsert",
            threadRef: refA,
            sequence: 7,
            revision: 7,
            occurredAt: "2026-12-14T12:00:00.000Z",
            title: "Origin A Archive",
            message: {
              messageId: MessageId.make("m-a1"),
              role: "user",
              text: "Prompt A",
              createdAt: "2026-12-14T12:00:00.000Z",
              updatedAt: "2026-12-14T12:00:00.000Z",
              terminalStatus: null,
              editedAt: null,
              deletedAt: null,
              revision: 7,
            },
          });
          yield* ingestHomeQaDelta(sql, {
            schemaVersion: 1,
            deliveryId: buildDeliveryId(refA, "message.upsert", 8, "m-a2"),
            kind: "message.upsert",
            threadRef: refA,
            sequence: 8,
            revision: 8,
            occurredAt: "2026-12-14T12:00:05.000Z",
            terminalStatus: "completed",
            message: {
              messageId: MessageId.make("m-a2"),
              role: "assistant",
              text: "Answer A",
              createdAt: "2026-12-14T12:00:05.000Z",
              updatedAt: "2026-12-14T12:00:05.000Z",
              terminalStatus: "completed",
              editedAt: null,
              deletedAt: null,
              revision: 8,
            },
          });
          yield* ingestHomeQaDelta(sql, {
            schemaVersion: 1,
            deliveryId: buildDeliveryId(refB, "message.upsert", 9, "m-b1"),
            kind: "message.upsert",
            threadRef: refB,
            sequence: 9,
            revision: 9,
            occurredAt: "2026-12-14T12:01:00.000Z",
            title: "Origin B Archive",
            message: {
              messageId: MessageId.make("m-b1"),
              role: "user",
              text: "Prompt B",
              createdAt: "2026-12-14T12:01:00.000Z",
              updatedAt: "2026-12-14T12:01:00.000Z",
              terminalStatus: null,
              editedAt: null,
              deletedAt: null,
              revision: 9,
            },
          });
          yield* ingestHomeQaDelta(sql, {
            schemaVersion: 1,
            deliveryId: buildDeliveryId(refRevoked, "message.upsert", 10, "m-r1"),
            kind: "message.upsert",
            threadRef: refRevoked,
            sequence: 10,
            revision: 10,
            occurredAt: "2026-12-14T12:02:00.000Z",
            title: "Revoked Archive",
            message: {
              messageId: MessageId.make("m-r1"),
              role: "user",
              text: "Secret",
              createdAt: "2026-12-14T12:02:00.000Z",
              updatedAt: "2026-12-14T12:02:00.000Z",
              terminalStatus: null,
              editedAt: null,
              deletedAt: null,
              revision: 10,
            },
          });

          const { handler, dispose } = makeApiHandler({ sql, stateDir });
          try {
            const resA = yield* Effect.promise(() =>
              handler(
                new Request(
                  `https://entry.example.test/api/mesh/replication/threads/${encodeURIComponent(originA)}/${encodeURIComponent(sharedRawThreadId)}`,
                ),
                Context.empty() as never,
              ),
            );
            expect(resA.status).toBe(200);
            const bodyA = (yield* Effect.promise(() => resA.json())) as {
              snapshotSequence: number;
              projection: {
                thread: {
                  id: string;
                  title: string;
                  activeProviderThreadId: string | null;
                  forkedFrom: unknown;
                  recoveredFrom?: unknown;
                };
                providerSessions: Array<unknown>;
                providerThreads: Array<unknown>;
                runs: Array<unknown>;
                checkpoints: Array<unknown>;
                messages: Array<{ role: string; text: string }>;
              };
            };
            expect(bodyA.snapshotSequence).toBe(8);
            expect(bodyA.projection.thread.id).toBe(sharedRawThreadId);
            expect(bodyA.projection.thread.title).toBe("Origin A Archive");
            expect(bodyA.projection.thread.activeProviderThreadId).toBeNull();
            expect(bodyA.projection.thread.forkedFrom).toBeNull();
            expect(bodyA.projection.thread.recoveredFrom).toBeUndefined();
            expect(bodyA.projection.providerSessions).toEqual([]);
            expect(bodyA.projection.providerThreads).toEqual([]);
            expect(bodyA.projection.runs).toEqual([]);
            expect(bodyA.projection.checkpoints).toEqual([]);
            expect(bodyA.projection.messages.map((m) => m.text)).toEqual(["Prompt A", "Answer A"]);

            const crossOriginRes = yield* Effect.promise(() =>
              handler(
                new Request(
                  `https://entry.example.test/api/mesh/replication/threads/${encodeURIComponent(originA)}/${encodeURIComponent(refB.logicalThreadId)}`,
                ),
                Context.empty() as never,
              ),
            );
            expect(crossOriginRes.status).toBe(404);

            const revokedRes = yield* Effect.promise(() =>
              handler(
                new Request(
                  `https://entry.example.test/api/mesh/replication/threads/${encodeURIComponent(revokedOrigin)}/${encodeURIComponent(refRevoked.originThreadId)}`,
                ),
                Context.empty() as never,
              ),
            );
            expect(revokedRes.status).toBe(404);
          } finally {
            dispose();
          }
        }),
    );
  },
);
