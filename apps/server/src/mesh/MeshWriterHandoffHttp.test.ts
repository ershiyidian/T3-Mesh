import {
  readThreadAliasInTransaction,
  upsertThreadAliasInTransaction,
  applyWriterHandoffToThreadAlias,
} from "./MeshThreadAliasStore.ts";
import {
  AuthAccessWriteScope,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  CommandId,
  EnvironmentId,
  EventId,
  MESH_CODEX,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderThreadId,
  RunId,
  ThreadId,
  type OrchestrationV2AppThread,
} from "@t3tools/contracts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as SqlClient from "effect/sql/SqlClient";
import { describe, expect, it } from "@effect/vitest";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import { McpClientAuthenticator } from "../mcp/McpHttpServer.ts";
import {
  LINK_EXPIRES_AT_HEADER,
  MODE_LIMIT_HEADER,
  type McpInvocationScope,
} from "../mcp/McpInvocationContext.ts";
import * as McpSessionRegistry from "../mcp/McpSessionRegistry.ts";
import { PeerLinks } from "../peer/PeerLinks.ts";
import * as ApplicationEvents from "../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import {
  encodeDelegatedAssertionHeader,
  generateClusterRootCa,
  generateNodeKeyPair,
  issueNodeCertificate,
  issueRevocationList,
  MESH_DELEGATED_ASSERTION_HEADER,
  signDelegatedPrincipalAssertion,
  signPeerHmacDelegatedAssertion,
  type PersistedClusterTrustState,
} from "./ClusterTrust.ts";
import {
  type ReplicaBoundary,
  type ReplicaCandidateNode,
  type ReplicaT3HistoryRecord,
} from "./MeshSessionReplicaProtocol.ts";
import { sha256Hex } from "./MeshSessionReplicaRollout.ts";
import { makeMeshSessionReplicaService } from "./MeshSessionReplicaService.ts";
import { makeMeshSessionReplicaStore } from "./MeshSessionReplicaStore.ts";
import { clearThreadOwnershipFenceCacheForTests } from "./MeshThreadOwnershipFence.ts";
import {
  MESH_WRITER_HANDOFF_ABORT_PATH,
  MESH_WRITER_HANDOFF_ACTIVATE_PATH,
  MESH_WRITER_HANDOFF_STAGE_PATH,
  MESH_WRITER_HANDOFF_STATUS_PATH,
  makeLayerMeshWriterHandoffHttp,
  makePeerLinksWriterHandoffTransport,
} from "./MeshWriterHandoffHttp.ts";
import {
  MeshWriterHandoffError,
  MeshWriterHandoffService,
  makeMeshWriterHandoffService,
  type StageHandoffTargetRequest,
} from "./MeshWriterHandoffService.ts";
import type { WriterYieldRecord } from "./MeshWriterHandoffStore.ts";

const envA = EnvironmentId.make("env-handoff-a");
const envB = EnvironmentId.make("env-handoff-b");
const envC = EnvironmentId.make("env-handoff-c");
const envHome = EnvironmentId.make("env-handoff-home");
const projectA = ProjectId.make("proj-handoff-a");
const projectB = ProjectId.make("proj-handoff-b");
const threadPrimary = ThreadId.make("thread-handoff-http-1");
const threadAbort = ThreadId.make("thread-handoff-http-abort");
const nativeIdShared = "33333333-4444-4555-8666-777777777777";
const rolloutFilename = "rollout-2026-12-14T12-00-00-33333333-4444-4555-8666-777777777777.jsonl";
const encryptionKey = new Uint8Array(32).fill(11);

const testPeerTransferSupportLayer = Layer.mergeAll(
  Layer.succeed(McpSessionRegistry.McpSessionRegistry, {
    resolve: () => Effect.void,
  } as unknown as McpSessionRegistry.McpSessionRegistry["Service"]),
  Layer.succeed(ServerSettingsService, {
    managedPolicy: undefined,
    getSettings: Effect.succeed({ linkedEnvironmentsEnabled: true }),
  } as unknown as ServerSettingsService["Service"]),
);

let nextSeq = 0;

function makeRolloutContent(): string {
  const lines = [
    {
      type: "session_meta",
      payload: {
        id: nativeIdShared,
        cwd: "/data/s1/api",
        timestamp: "2026-12-14T12:00:00.000Z",
      },
    },
    {
      type: "turn_context",
      payload: { cwd: "/data/s1/api", turn: 1 },
    },
    {
      type: "response_item",
      payload: {
        type: "message",
        role: "user",
        content: [{ type: "input_text", text: "Handoff over HTTP." }],
      },
    },
    {
      type: "event_msg",
      payload: { type: "turn_complete", turn: 1 },
    },
  ];
  return `${lines.map((entry) => JSON.stringify(entry)).join("\n")}\n`;
}

function makeCandidates(): ReadonlyArray<ReplicaCandidateNode> {
  return [
    {
      environmentId: envA,
      role: "compute",
      online: true,
      fullAccess: true,
      hasNativeProvider: true,
      priority: 90,
    },
    {
      environmentId: envB,
      role: "compute",
      online: true,
      fullAccess: true,
      hasNativeProvider: true,
      priority: 85,
    },
  ];
}

function makeT3History(input: {
  readonly sourceEnvironmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly eventSequence: number;
  readonly runOrdinal: number;
  readonly runId: RunId;
}): ReplicaT3HistoryRecord {
  const boundary: ReplicaBoundary = {
    runId: input.runId,
    runOrdinal: input.runOrdinal,
    eventSequence: input.eventSequence,
    completedAt: 1_765_713_600_000 + input.runOrdinal * 1000,
  };
  return {
    version: 1,
    sourceEnvironmentId: input.sourceEnvironmentId,
    threadId: input.threadId,
    title: "HTTP handoff test thread",
    modelSelection: {
      instanceId: MESH_CODEX.instanceId,
      model: "gpt-5.4",
    },
    boundary,
    messages: [
      {
        id: "msg-user-1",
        role: "user",
        text: "Handoff over HTTP.",
        createdAt: 1_765_713_600_000,
      },
    ],
    projectionDigest: sha256Hex(new TextEncoder().encode(`${input.runId}:${input.eventSequence}`)),
    commandReceipts: [],
    pendingWork: [],
    workspaceBindings: [
      {
        environmentId: envA,
        projectId: projectA,
        cwd: "/data/s1/api",
        isPrimary: true,
      },
    ],
    attachmentDependencies: [],
  };
}

const seedThreadEvents = Effect.fn("test.seedThreadEvents")(function* (input: {
  readonly sql: SqlClient.SqlClient;
  readonly threadId: ThreadId;
  readonly commandId: CommandId;
}) {
  const now = DateTime.makeUnsafe("2026-12-14T12:00:00.000Z");
  const driver = ProviderDriverKind.make("codex");
  const payload: OrchestrationV2AppThread = {
    id: input.threadId,
    projectId: projectA,
    title: "HTTP handoff test thread",
    providerInstanceId: MESH_CODEX.instanceId,
    modelSelection: { instanceId: MESH_CODEX.instanceId, model: "gpt-5.4" },
    createdBy: "user",
    creationSource: "web",
    runtimeMode: "approval-required",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: ProviderThreadId.make("provider-http-1"),
    lineage: { rootThreadId: input.threadId, parentThreadId: null, relationshipToParent: null },
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
    deletedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: now,
  };
  const appended = yield* Effect.gen(function* () {
    const store = yield* ApplicationEvents.OrchestrationEventStore;
    return yield* store.appendAgentEvents({
      commandId: input.commandId,
      events: [
        {
          id: EventId.make(`evt-http-${++nextSeq}`),
          threadId: input.threadId,
          occurredAt: now,
          type: "thread.created",
          payload,
        },
        {
          id: EventId.make(`evt-http-${++nextSeq}`),
          threadId: input.threadId,
          occurredAt: now,
          type: "provider-thread.updated",
          payload: {
            id: ProviderThreadId.make("provider-http-1"),
            driver,
            providerInstanceId: MESH_CODEX.instanceId,
            providerSessionId: null,
            appThreadId: input.threadId,
            ownerNodeId: null,
            nativeThreadRef: { driver, nativeId: nativeIdShared, strength: "strong" },
            nativeConversationHeadRef: null,
            status: "idle",
            firstRunOrdinal: 1,
            lastRunOrdinal: 1,
            handoffIds: [],
            forkedFrom: null,
            pendingBackgroundTasks: [],
            contextUsage: null,
            nativeMetadata: null,
            goal: null,
            createdAt: now,
            updatedAt: now,
          },
        },
        {
          id: EventId.make(`evt-http-${++nextSeq}`),
          threadId: input.threadId,
          occurredAt: now,
          type: "message.updated",
          payload: {
            id: MessageId.make("msg-user-1"),
            threadId: input.threadId,
            runId: null,
            nodeId: null,
            role: "user",
            text: "Handoff over HTTP.",
            attachments: [],
            streaming: false,
            createdAt: now,
            updatedAt: now,
            createdBy: "user",
            creationSource: "web",
          },
        },
      ],
    });
  }).pipe(
    Effect.provide(ApplicationEvents.layer),
    Effect.provideService(SqlClient.SqlClient, input.sql),
  );
  const lastSeq = appended.at(-1)!.sequence;
  yield* input.sql`
    INSERT INTO orchestration_command_receipts (
      command_id,
      aggregate_kind,
      aggregate_id,
      command_type,
      accepted_at,
      result_sequence,
      status,
      error
    ) VALUES (
      ${input.commandId},
      'thread',
      ${input.threadId},
      'message.dispatch',
      '2026-12-14T12:00:00.000Z',
      ${lastSeq},
      'accepted',
      NULL
    )
  `;
  return lastSeq;
});

function makeClusterTrustPair() {
  const ca = generateClusterRootCa("cluster-handoff-http-test");
  const keyA = generateNodeKeyPair();
  const keyB = generateNodeKeyPair();
  const keyC = generateNodeKeyPair();
  const keyAuto = generateNodeKeyPair();
  const certA = issueNodeCertificate({
    ca,
    environmentId: envA,
    nodePublicKeyPem: keyA.publicKeyPem,
    maxAccess: "full-access",
  });
  const certB = issueNodeCertificate({
    ca,
    environmentId: envB,
    nodePublicKeyPem: keyB.publicKeyPem,
    maxAccess: "full-access",
  });
  const certC = issueNodeCertificate({
    ca,
    environmentId: envC,
    nodePublicKeyPem: keyC.publicKeyPem,
    maxAccess: "full-access",
  });
  const certAuto = issueNodeCertificate({
    ca,
    environmentId: envA,
    nodePublicKeyPem: keyAuto.publicKeyPem,
    maxAccess: "auto",
  });
  const trustA: PersistedClusterTrustState = {
    clusterId: ca.clusterId,
    selfEnvironmentId: envA,
    nodeKeyPair: keyA,
    caPublicKeyPem: ca.publicKeyPem,
    caPrivateKeyPem: null,
    certificate: certA,
    crl: null,
  };
  const trustB: PersistedClusterTrustState = {
    clusterId: ca.clusterId,
    selfEnvironmentId: envB,
    nodeKeyPair: keyB,
    caPublicKeyPem: ca.publicKeyPem,
    caPrivateKeyPem: null,
    certificate: certB,
    crl: null,
  };
  return { ca, keyA, keyB, keyC, keyAuto, certA, certB, certC, certAuto, trustA, trustB };
}

function makeAuthLayer(localEnvironmentId: EnvironmentId) {
  return Layer.succeed(McpClientAuthenticator, {
    authenticate: (request) => {
      const authHeader = request.headers.authorization ?? "";
      const token = authHeader.startsWith("Bearer ") ? authHeader.slice(7).trim() : "";
      if (
        ["tok-linked-full", "tok-linked-auto", "tok-linked-readonly", "tok-unlinked"].includes(
          token,
        )
      ) {
        return Effect.succeed({
          environmentId: localEnvironmentId,
          capabilities: new Set(),
          issuedAt: 0,
          requestNamespace: "writer-handoff",
          thread: undefined,
          client: {
            sessionId: `session-${token}`,
            label: "Peer",
            linked: token !== "tok-unlinked",
            access:
              token === "tok-linked-readonly"
                ? "read-only"
                : token === "tok-linked-auto"
                  ? "auto"
                  : "full-access",
            linkExpiresAt: DateTime.makeUnsafe("2027-01-01T00:00:00.000Z"),
          },
        } satisfies McpInvocationScope);
      }
      return Effect.undefined;
    },
  });
}

describe("MeshWriterHandoffHttp", () => {
  it.live(
    "completes stage, activate, status, idempotent re-activate, and pre-yield abort over trusted peer HTTP",
    () =>
      Effect.gen(function* () {
        clearThreadOwnershipFenceCacheForTests();
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-handoff-http-e2e-" });
        const trust = makeClusterTrustPair();

        const scope = yield* Effect.scope;
        const ctxA = yield* Layer.buildWithScope(
          SqlitePersistence.layerFromPath(path.join(root, "node-a.sqlite")).pipe(
            Layer.provide(NodeServices.layer),
          ),
          scope,
        );
        const ctxB = yield* Layer.buildWithScope(
          SqlitePersistence.layerFromPath(path.join(root, "node-b.sqlite")).pipe(
            Layer.provide(NodeServices.layer),
          ),
          scope,
        );
        const sqlA = Context.get(ctxA, SqlClient.SqlClient);
        const sqlB = Context.get(ctxB, SqlClient.SqlClient);

        const codexHomeA = path.join(root, "codex-a");
        const codexHomeB = path.join(root, "codex-b");
        const rolloutPathA = path.join(codexHomeA, "sessions", "2026", "12", "14", rolloutFilename);
        yield* fs.makeDirectory(path.dirname(rolloutPathA), { recursive: true });
        yield* fs.writeFileString(rolloutPathA, makeRolloutContent());

        const replicaStoreB = yield* makeMeshSessionReplicaStore({
          rootDir: path.join(root, "replica-b"),
          localEnvironmentId: envB,
          localRole: "compute",
          encryptionKey,
        });
        const replicaSenderA = yield* makeMeshSessionReplicaService({
          rootDir: path.join(root, "replica-a"),
          localEnvironmentId: envA,
          transport: {
            sendChunk: (_target, frame) => replicaStoreB.receiveChunk(frame),
            sendT3History: (_target, record) => replicaStoreB.receiveT3History(record),
          },
          chunkSizeBytes: 256,
        });

        const serviceB = yield* makeMeshWriterHandoffService({
          localEnvironmentId: envB,
          targetCodexHome: codexHomeB,
          replicaReceiver: replicaStoreB,
        }).pipe(Effect.provideService(SqlClient.SqlClient, sqlB));

        const targetWeb = HttpRouter.toWebHandler(
          makeLayerMeshWriterHandoffHttp({
            hasNativeProvider: Effect.succeed(true),
            localRole: "compute",
            getTrustState: () => trust.trustB,
          }).pipe(
            Layer.provide(Layer.succeed(MeshWriterHandoffService, serviceB)),
            Layer.provide(
              Layer.succeed(ServerEnvironmentIdentity, {
                getEnvironmentId: Effect.succeed(envB),
              } as unknown as ServerEnvironmentIdentity["Service"]),
            ),
            Layer.provide(testPeerTransferSupportLayer),
            Layer.provide(makeAuthLayer(envB)),
            Layer.provide(NodeServices.layer),
          ),
        );

        const recordedOutcomes: Array<{ readonly envId: string; readonly error: string | null }> =
          [];
        const recordedExpiries: Array<{ readonly envId: string }> = [];
        const peerLinksMock = {
          get: (envId: EnvironmentId) =>
            envId === envB
              ? Effect.succeedSome({
                  environmentId: envB,
                  label: "Node B",
                  urls: ["http://node-b.local"],
                  access: "full-access" as const,
                  linkedAt: DateTime.makeUnsafe("2026-12-14T00:00:00.000Z"),
                  expiresAt: DateTime.makeUnsafe("2027-01-01T00:00:00.000Z"),
                  lastReachedAt: null,
                  lastError: null,
                })
              : Effect.succeedNone,
          resolve: (envId: EnvironmentId) =>
            envId === envB
              ? Effect.succeed({ url: "http://node-b.local", token: "tok-linked-full" })
              : Effect.die("unknown peer"),
          recordOutcome: (envId: EnvironmentId, outcome: { readonly error: string | null }) =>
            Effect.sync(() => {
              recordedOutcomes.push({ envId, error: outcome.error });
            }),
          recordExpiry: (envId: EnvironmentId) =>
            Effect.sync(() => {
              recordedExpiries.push({ envId });
            }),
        } as unknown as PeerLinks["Service"];

        const customFetch: typeof globalThis.fetch = async (input, init) => {
          const req = input instanceof Request ? input : new Request(String(input), init);
          const res = await targetWeb.handler(req);
          const headers = new Headers(res.headers);
          headers.set(LINK_EXPIRES_AT_HEADER, "2027-01-01T00:00:00.000Z");
          return new Response(await res.arrayBuffer(), {
            status: res.status,
            headers,
          });
        };

        try {
          const transportA = yield* makePeerLinksWriterHandoffTransport({
            localEnvironmentId: envA,
            getTrustState: () => trust.trustA,
          }).pipe(
            Effect.provide(
              Layer.mergeAll(
                Layer.succeed(PeerLinks, peerLinksMock),
                FetchHttpClient.layer.pipe(
                  Layer.provide(Layer.succeed(FetchHttpClient.Fetch, customFetch)),
                ),
              ),
            ),
          );

          const serviceA = yield* makeMeshWriterHandoffService({
            localEnvironmentId: envA,
            targetCodexHome: codexHomeA,
            replicaSender: replicaSenderA,
            transport: transportA,
          }).pipe(Effect.provideService(SqlClient.SqlClient, sqlA));

          yield* seedThreadEvents({
            sql: sqlA,
            threadId: threadPrimary,
            commandId: CommandId.make("cmd-http-1"),
          });

          const initial = applyWriterHandoffToThreadAlias(null, {
            threadId: threadPrimary,
            role: "target",
            state: "activated",
            sourceEnvironmentId: envC,
            targetEnvironmentId: envA,
            writerGeneration: 0,
            updatedAt: 1,
          });
          yield* upsertThreadAliasInTransaction(sqlA, initial);
          const completed = yield* serviceA.executePlannedHandoff({
            handoffId: "handoff-http-1",
            threadId: threadPrimary,
            projectId: projectB,
            targetEnvironmentId: envB,
            nativeThreadId: nativeIdShared,
            rolloutFilePath: rolloutPathA,
            candidates: makeCandidates(),
            buildT3History: (latestSeq) =>
              Effect.succeed(
                makeT3History({
                  sourceEnvironmentId: envA,
                  threadId: threadPrimary,
                  eventSequence: latestSeq,
                  runOrdinal: 1,
                  runId: RunId.make("run-http-1"),
                }),
              ),
          });
          expect(completed.handoffId).toBe("handoff-http-1");
          expect(completed.targetEnvironmentId).toBe(envB);
          expect(completed.alreadyActivated).toBe(false);
          expect(
            recordedOutcomes.some((entry) => entry.envId === envB && entry.error === null),
          ).toBe(true);
          expect(recordedExpiries.some((entry) => entry.envId === envB)).toBe(true);

          const statusAfter = yield* transportA.queryStatus(envB, { threadId: threadPrimary });
          const targetAlias = yield* readThreadAliasInTransaction(sqlB, threadPrimary);
          expect(targetAlias?.logicalThreadId).toBe(initial.logicalThreadId);
          expect(targetAlias?.legacyRefs).toHaveLength(3);
          expect(statusAfter.hasNativeProvider).toBe(true);
          expect(statusAfter.localEnvironmentId).toBe(envB);
          expect(statusAfter.isHomeRejected).toBe(false);
          expect(statusAfter.record?.state).toBe("activated");
          expect(statusAfter.record?.handoffId).toBe("handoff-http-1");

          const sourceRecord = yield* serviceA.getHandoffRecord(threadPrimary);
          const duplicateAck = yield* transportA.activateTarget(envB, sourceRecord!.yieldProof!);
          expect(duplicateAck.alreadyActivated).toBe(true);

          const unrelatedAssertionC = encodeDelegatedAssertionHeader(
            signDelegatedPrincipalAssertion({
              originPrivateKeyPem: trust.keyC.privateKeyPem,
              originCertificate: trust.certC,
              targetEnvironmentId: envB,
              principalSessionId: "writer-handoff:c",
              principalSubject: `node:${envC}`,
              delegatedScopes: [
                AuthOrchestrationReadScope,
                AuthOrchestrationOperateScope,
                AuthAccessWriteScope,
              ],
            }),
          );
          const unrelatedStatusRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(
                `http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}?threadId=${encodeURIComponent(threadPrimary)}`,
                {
                  headers: {
                    authorization: "Bearer tok-linked-full",
                    [MODE_LIMIT_HEADER]: "full-access/default",
                    [MESH_DELEGATED_ASSERTION_HEADER]: unrelatedAssertionC,
                  },
                },
              ),
            ),
          );
          expect(unrelatedStatusRes.status).toBe(403);

          const abortAfterActivate = yield* Effect.result(
            transportA.abortTarget(envB, {
              handoffId: "handoff-http-1",
              threadId: threadPrimary,
              sourceEnvironmentId: envA,
              writerGeneration: 1,
            }),
          );
          expect(Result.isFailure(abortAfterActivate)).toBe(true);
          if (Result.isFailure(abortAfterActivate)) {
            expect(abortAfterActivate.failure.code).toBe("cannot_abort_after_yield");
          }

          const badYieldActivate = yield* Effect.result(
            transportA.activateTarget(envB, {
              ...sourceRecord!.yieldProof!,
              handoffId: "handoff-http-wrong-id",
            }),
          );
          expect(Result.isFailure(badYieldActivate)).toBe(true);
          if (Result.isFailure(badYieldActivate)) {
            expect(badYieldActivate.failure.code).toBe("missing_or_invalid_yield_proof");
          }

          const serviceAAbort = yield* makeMeshWriterHandoffService({
            localEnvironmentId: envA,
            targetCodexHome: codexHomeA,
            replicaSender: replicaSenderA,
            transport: transportA,
            onStageReached: (stage) =>
              stage === "after_target_stage"
                ? Effect.fail(
                    new MeshWriterHandoffError({
                      stage: "stage_target",
                      code: "fault_injected",
                      reason: "Stop before yield for abort test.",
                    }),
                  )
                : Effect.void,
          }).pipe(Effect.provideService(SqlClient.SqlClient, sqlA));

          yield* seedThreadEvents({
            sql: sqlA,
            threadId: threadAbort,
            commandId: CommandId.make("cmd-http-abort"),
          });

          const stopped = yield* Effect.result(
            serviceAAbort.executePlannedHandoff({
              handoffId: "handoff-http-abort-1",
              threadId: threadAbort,
              projectId: projectB,
              targetEnvironmentId: envB,
              nativeThreadId: nativeIdShared,
              rolloutFilePath: rolloutPathA,
              candidates: makeCandidates(),
              buildT3History: (latestSeq) =>
                Effect.succeed(
                  makeT3History({
                    sourceEnvironmentId: envA,
                    threadId: threadAbort,
                    eventSequence: latestSeq,
                    runOrdinal: 1,
                    runId: RunId.make("run-http-abort-1"),
                  }),
                ),
            }),
          );
          expect(Result.isFailure(stopped)).toBe(true);

          const aborted = yield* serviceAAbort.abortPlannedHandoff({
            threadId: threadAbort,
            handoffId: "handoff-http-abort-1",
          });
          expect(aborted.aborted).toBe(true);
          const statusAborted = yield* transportA.queryStatus(envB, { threadId: threadAbort });
          expect(statusAborted.record?.state).toBe("aborted");
        } finally {
          yield* Effect.promise(() => targetWeb.dispose());
        }
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.live(
    "enforces strict peer auth, full-access/default, source/target binding, CRL revocation, and fail-closed verification",
    () =>
      Effect.gen(function* () {
        clearThreadOwnershipFenceCacheForTests();
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-handoff-http-sec-" });
        const trust = makeClusterTrustPair();
        let activeTrustB: PersistedClusterTrustState | null = trust.trustB;

        const scope = yield* Effect.scope;
        const ctxB = yield* Layer.buildWithScope(
          SqlitePersistence.layerFromPath(path.join(root, "node-b.sqlite")).pipe(
            Layer.provide(NodeServices.layer),
          ),
          scope,
        );
        const sqlB = Context.get(ctxB, SqlClient.SqlClient);
        const serviceB = yield* makeMeshWriterHandoffService({
          localEnvironmentId: envB,
        }).pipe(Effect.provideService(SqlClient.SqlClient, sqlB));

        const targetWeb = HttpRouter.toWebHandler(
          makeLayerMeshWriterHandoffHttp({
            localRole: "compute",
            getTrustState: () => activeTrustB,
          }).pipe(
            Layer.provide(Layer.succeed(MeshWriterHandoffService, serviceB)),
            Layer.provide(
              Layer.succeed(ServerEnvironmentIdentity, {
                getEnvironmentId: Effect.succeed(envB),
              } as unknown as ServerEnvironmentIdentity["Service"]),
            ),
            Layer.provide(testPeerTransferSupportLayer),
            Layer.provide(makeAuthLayer(envB)),
            Layer.provide(NodeServices.layer),
          ),
        );

        const homeWeb = HttpRouter.toWebHandler(
          makeLayerMeshWriterHandoffHttp({
            localRole: "home",
            isHomeNode: true,
            getTrustState: () => trust.trustB,
          }).pipe(
            Layer.provide(Layer.succeed(MeshWriterHandoffService, serviceB)),
            Layer.provide(
              Layer.succeed(ServerEnvironmentIdentity, {
                getEnvironmentId: Effect.succeed(envHome),
              } as unknown as ServerEnvironmentIdentity["Service"]),
            ),
            Layer.provide(testPeerTransferSupportLayer),
            Layer.provide(makeAuthLayer(envHome)),
            Layer.provide(NodeServices.layer),
          ),
        );

        const validAssertionA = encodeDelegatedAssertionHeader(
          signDelegatedPrincipalAssertion({
            originPrivateKeyPem: trust.keyA.privateKeyPem,
            originCertificate: trust.certA,
            targetEnvironmentId: envB,
            principalSessionId: "writer-handoff:a",
            principalSubject: `node:${envA}`,
            delegatedScopes: [
              AuthOrchestrationReadScope,
              AuthOrchestrationOperateScope,
              AuthAccessWriteScope,
            ],
          }),
        );
        const validAssertionC = encodeDelegatedAssertionHeader(
          signDelegatedPrincipalAssertion({
            originPrivateKeyPem: trust.keyC.privateKeyPem,
            originCertificate: trust.certC,
            targetEnvironmentId: envB,
            principalSessionId: "writer-handoff:c",
            principalSubject: `node:${envC}`,
            delegatedScopes: [
              AuthOrchestrationReadScope,
              AuthOrchestrationOperateScope,
              AuthAccessWriteScope,
            ],
          }),
        );
        const wrongTargetAssertion = encodeDelegatedAssertionHeader(
          signDelegatedPrincipalAssertion({
            originPrivateKeyPem: trust.keyA.privateKeyPem,
            originCertificate: trust.certA,
            targetEnvironmentId: envC,
            principalSessionId: "writer-handoff:a",
            principalSubject: `node:${envA}`,
            delegatedScopes: [
              AuthOrchestrationReadScope,
              AuthOrchestrationOperateScope,
              AuthAccessWriteScope,
            ],
          }),
        );
        const autoCertAssertion = encodeDelegatedAssertionHeader(
          signDelegatedPrincipalAssertion({
            originPrivateKeyPem: trust.keyAuto.privateKeyPem,
            originCertificate: trust.certAuto,
            targetEnvironmentId: envB,
            principalSessionId: "writer-handoff:a",
            principalSubject: `node:${envA}`,
            delegatedScopes: [
              AuthOrchestrationReadScope,
              AuthOrchestrationOperateScope,
              AuthAccessWriteScope,
            ],
          }),
        );
        const hmacAssertion = encodeDelegatedAssertionHeader(
          signPeerHmacDelegatedAssertion({
            clusterId: trust.ca.clusterId,
            originEnvironmentId: envA,
            targetEnvironmentId: envB,
            peerBearerToken: "tok-linked-full",
            principalSessionId: "writer-handoff:a",
            principalSubject: `node:${envA}`,
            delegatedScopes: [
              AuthOrchestrationReadScope,
              AuthOrchestrationOperateScope,
              AuthAccessWriteScope,
            ],
          }),
        );
        const homeTargetAssertion = encodeDelegatedAssertionHeader(
          signDelegatedPrincipalAssertion({
            originPrivateKeyPem: trust.keyA.privateKeyPem,
            originCertificate: trust.certA,
            targetEnvironmentId: envHome,
            principalSessionId: "writer-handoff:a",
            principalSubject: `node:${envA}`,
            delegatedScopes: [
              AuthOrchestrationReadScope,
              AuthOrchestrationOperateScope,
              AuthAccessWriteScope,
            ],
          }),
        );

        const sampleYield: WriterYieldRecord = {
          handoffId: "handoff-sec-1",
          threadId: threadPrimary,
          sourceEnvironmentId: envA,
          targetEnvironmentId: envB,
          writerGeneration: 1,
          boundary: {
            runId: RunId.make("run-sec-1"),
            runOrdinal: 1,
            eventSequence: 3,
            completedAt: 1_765_713_600_000,
          },
          sourceFinalSequence: 3,
          yieldedAt: 1_765_713_601_000,
        };

        try {
          const unauthRes = yield* Effect.promise(() =>
            targetWeb.handler(new Request(`http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}`)),
          );
          expect(unauthRes.status).toBe(401);

          const unlinkedRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-unlinked",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: validAssertionA,
                },
              }),
            ),
          );
          expect(unlinkedRes.status).toBe(403);

          const readonlyRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-readonly",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: validAssertionA,
                },
              }),
            ),
          );
          expect(readonlyRes.status).toBe(403);

          const autoAccessRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-auto",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: validAssertionA,
                },
              }),
            ),
          );
          expect(autoAccessRes.status).toBe(403);

          const planModeRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-full",
                  [MODE_LIMIT_HEADER]: "full-access/plan",
                  [MESH_DELEGATED_ASSERTION_HEADER]: validAssertionA,
                },
              }),
            ),
          );
          expect(planModeRes.status).toBe(403);

          const missingAssertionRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-full",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                },
              }),
            ),
          );
          expect(missingAssertionRes.status).toBe(403);

          const hmacRejectedRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-full",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: hmacAssertion,
                },
              }),
            ),
          );
          expect(hmacRejectedRes.status).toBe(403);

          const autoCertRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-full",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: autoCertAssertion,
                },
              }),
            ),
          );
          expect(autoCertRes.status).toBe(403);

          const wrongTargetRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-full",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: wrongTargetAssertion,
                },
              }),
            ),
          );
          expect(wrongTargetRes.status).toBe(403);

          const forgedSourceActivateRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_ACTIVATE_PATH}`, {
                method: "POST",
                headers: {
                  authorization: "Bearer tok-linked-full",
                  "content-type": "application/json",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: validAssertionC,
                },
                body: JSON.stringify(sampleYield),
              }),
            ),
          );
          expect(forgedSourceActivateRes.status).toBe(403);

          const forgedSourceAbortRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_ABORT_PATH}`, {
                method: "POST",
                headers: {
                  authorization: "Bearer tok-linked-full",
                  "content-type": "application/json",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: validAssertionC,
                },
                body: JSON.stringify({
                  handoffId: "handoff-sec-1",
                  threadId: threadPrimary,
                  sourceEnvironmentId: envA,
                  targetEnvironmentId: envB,
                  writerGeneration: 1,
                }),
              }),
            ),
          );
          expect(forgedSourceAbortRes.status).toBe(403);

          const wrongBodyTargetRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_ACTIVATE_PATH}`, {
                method: "POST",
                headers: {
                  authorization: "Bearer tok-linked-full",
                  "content-type": "application/json",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: validAssertionA,
                },
                body: JSON.stringify({ ...sampleYield, targetEnvironmentId: envC }),
              }),
            ),
          );
          expect(wrongBodyTargetRes.status).toBe(403);

          const unknownTakeoverRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request("http://node-b.local/api/mesh/writer-handoffs/execute", {
                method: "POST",
              }),
            ),
          );
          expect(unknownTakeoverRes.status).toBe(404);

          const homeRes = yield* Effect.promise(() =>
            homeWeb.handler(
              new Request(`http://home.local${MESH_WRITER_HANDOFF_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-full",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: homeTargetAssertion,
                },
              }),
            ),
          );
          expect(homeRes.status).toBe(403);
          const homeBody = (yield* Effect.promise(() => homeRes.json())) as {
            isHomeRejected?: boolean;
          };
          expect(homeBody.isHomeRejected).toBe(true);

          activeTrustB = null;
          const unverifiableRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-full",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: validAssertionA,
                },
              }),
            ),
          );
          expect(unverifiableRes.status).toBe(403);

          activeTrustB = {
            ...trust.trustB,
            crl: issueRevocationList({
              ca: trust.ca,
              clusterEpoch: 2,
              revokedEnvironmentIds: [envA],
            }),
          };
          const revokedRes = yield* Effect.promise(() =>
            targetWeb.handler(
              new Request(`http://node-b.local${MESH_WRITER_HANDOFF_STATUS_PATH}`, {
                headers: {
                  authorization: "Bearer tok-linked-full",
                  [MODE_LIMIT_HEADER]: "full-access/default",
                  [MESH_DELEGATED_ASSERTION_HEADER]: validAssertionA,
                },
              }),
            ),
          );
          expect(revokedRes.status).toBe(403);
        } finally {
          yield* Effect.promise(() => targetWeb.dispose());
          yield* Effect.promise(() => homeWeb.dispose());
        }
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.live(
    "blocks sender transport before network I/O for Home, revoked, read-only, expired, unverifiable cert, and misrouted target",
    () =>
      Effect.gen(function* () {
        const trust = makeClusterTrustPair();
        const envReadOnly = EnvironmentId.make("env-handoff-readonly");
        const envExpired = EnvironmentId.make("env-handoff-expired");
        const envRevoked = EnvironmentId.make("env-handoff-revoked");

        let fetchCalls = 0;
        const countingFetch: typeof globalThis.fetch = async () => {
          fetchCalls += 1;
          return new Response("unexpected", { status: 500 });
        };

        const peerLinksMock = {
          get: (envId: EnvironmentId) => {
            if (envId === envHome || envId === envRevoked || envId === envB) {
              return Effect.succeedSome({
                environmentId: envId,
                label: envId,
                urls: [`http://${envId}.local`],
                access: "full-access" as const,
                linkedAt: DateTime.makeUnsafe("2026-12-14T00:00:00.000Z"),
                expiresAt: DateTime.makeUnsafe("2027-01-01T00:00:00.000Z"),
                lastReachedAt: null,
                lastError: null,
              });
            }
            if (envId === envReadOnly) {
              return Effect.succeedSome({
                environmentId: envReadOnly,
                label: "RO",
                urls: ["http://ro.local"],
                access: "read-only" as const,
                linkedAt: DateTime.makeUnsafe("2026-12-14T00:00:00.000Z"),
                expiresAt: DateTime.makeUnsafe("2027-01-01T00:00:00.000Z"),
                lastReachedAt: null,
                lastError: null,
              });
            }
            if (envId === envExpired) {
              return Effect.succeedSome({
                environmentId: envExpired,
                label: "Expired",
                urls: ["http://expired.local"],
                access: "full-access" as const,
                linkedAt: DateTime.makeUnsafe("2020-01-01T00:00:00.000Z"),
                expiresAt: DateTime.makeUnsafe("2020-01-02T00:00:00.000Z"),
                lastReachedAt: null,
                lastError: null,
              });
            }
            return Effect.succeedNone;
          },
          resolve: (envId: EnvironmentId) =>
            Effect.succeed({ url: `http://${envId}.local`, token: "tok-linked-full" }),
          recordOutcome: () => Effect.void,
          recordExpiry: () => Effect.void,
        } as unknown as PeerLinks["Service"];

        let senderTrust: PersistedClusterTrustState | null = {
          ...trust.trustA,
          crl: issueRevocationList({
            ca: trust.ca,
            clusterEpoch: 3,
            revokedEnvironmentIds: [envRevoked],
          }),
        };

        const transport = yield* makePeerLinksWriterHandoffTransport({
          localEnvironmentId: envA,
          homeEnvironmentIds: [envHome],
          getTrustState: () => senderTrust,
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              Layer.succeed(PeerLinks, peerLinksMock),
              FetchHttpClient.layer.pipe(
                Layer.provide(Layer.succeed(FetchHttpClient.Fetch, countingFetch)),
              ),
            ),
          ),
        );

        const sampleStage = (targetEnvironmentId: EnvironmentId): StageHandoffTargetRequest => ({
          handoffId: "handoff-guard-1",
          threadId: threadPrimary,
          projectId: projectB,
          sourceEnvironmentId: envA,
          targetEnvironmentId,
          writerGeneration: 1,
          sourceFinalSequence: 3,
          boundary: {
            runId: RunId.make("run-guard-1"),
            runOrdinal: 1,
            eventSequence: 3,
            completedAt: 1_765_713_600_000,
          },
          t3History: makeT3History({
            sourceEnvironmentId: envA,
            threadId: threadPrimary,
            eventSequence: 3,
            runOrdinal: 1,
            runId: RunId.make("run-guard-1"),
          }),
          commandReceipts: [],
        });

        expect(
          Result.isFailure(
            yield* Effect.result(transport.stageTarget(envHome, sampleStage(envHome))),
          ),
        ).toBe(true);
        expect(
          Result.isFailure(
            yield* Effect.result(transport.stageTarget(envRevoked, sampleStage(envRevoked))),
          ),
        ).toBe(true);
        expect(
          Result.isFailure(
            yield* Effect.result(transport.stageTarget(envReadOnly, sampleStage(envReadOnly))),
          ),
        ).toBe(true);
        expect(
          Result.isFailure(
            yield* Effect.result(transport.stageTarget(envExpired, sampleStage(envExpired))),
          ),
        ).toBe(true);
        expect(
          Result.isFailure(yield* Effect.result(transport.stageTarget(envB, sampleStage(envC)))),
        ).toBe(true);

        senderTrust = null;
        expect(
          Result.isFailure(yield* Effect.result(transport.stageTarget(envB, sampleStage(envB)))),
        ).toBe(true);
        expect(fetchCalls).toBe(0);

        senderTrust = trust.trustA;
        let postedCount = 0;
        const misroutedFetch: typeof globalThis.fetch = async (input, init) => {
          const req = input instanceof Request ? input : new Request(String(input), init);
          if (req.method === "POST") postedCount += 1;
          return new Response(
            JSON.stringify({
              ok: true,
              localEnvironmentId: envC,
              isHomeRejected: false,
              record: null,
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        };

        const misroutedTransport = yield* makePeerLinksWriterHandoffTransport({
          localEnvironmentId: envA,
          getTrustState: () => senderTrust,
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              Layer.succeed(PeerLinks, peerLinksMock),
              FetchHttpClient.layer.pipe(
                Layer.provide(Layer.succeed(FetchHttpClient.Fetch, misroutedFetch)),
              ),
            ),
          ),
        );

        const misroutedResult = yield* Effect.result(
          misroutedTransport.stageTarget(envB, sampleStage(envB)),
        );
        expect(Result.isFailure(misroutedResult)).toBe(true);
        expect(postedCount).toBe(0);
      }),
  );

  it("exports expected writer handoff HTTP route constants", () => {
    expect(MESH_WRITER_HANDOFF_STAGE_PATH).toBe("/api/mesh/writer-handoffs/stage");
    expect(MESH_WRITER_HANDOFF_ACTIVATE_PATH).toBe("/api/mesh/writer-handoffs/activate");
    expect(MESH_WRITER_HANDOFF_ABORT_PATH).toBe("/api/mesh/writer-handoffs/abort");
    expect(MESH_WRITER_HANDOFF_STATUS_PATH).toBe("/api/mesh/writer-handoffs/status");
  });
});
