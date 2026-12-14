import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CodexSettings,
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  ProviderSessionId,
  RunAttemptId,
  RunId,
  ThreadId,
  type ModelSelection,
  type OrchestrationV2AppThread,
  type OrchestrationV2ProviderThread,
} from "@t3tools/contracts";
import * as Digest from "effect/crypto/Digest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type * as CodexClient from "effect-codex-app-server/client";
import type * as CodexError from "effect-codex-app-server/errors";
import type * as CodexRpc from "effect-codex-app-server/rpc";
import type * as CodexSchema from "effect-codex-app-server/schema";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderReplayHarness from "../testkit/ProviderReplayHarness.ts";
import * as CodexAdapterV2 from "./CodexAdapterV2.ts";
import {
  compileCodexMeshEnvironments,
  extractRawToolEnvironmentAttribution,
  makeCodexMeshEnvironmentRegistry,
  makeCodexToolEnvironmentAttributionTracker,
  readMeshEnvironments,
  sanitizeExecServerUrl,
  scrubBearerToken,
  type CodexMeshEnvironmentTarget,
} from "./CodexMeshEnvironments.ts";

const DEFAULT_CODEX_SETTINGS = Schema.decodeSync(CodexSettings)({});

const TEST_MODEL_SELECTION: ModelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
  options: [{ id: "reasoningEffort", value: "medium" }],
};

const TEST_RUNTIME_POLICY: ProviderAdapter.ProviderAdapterV2RuntimePolicy = {
  cwd: "/srv/api",
  runtimeMode: "full-access",
  interactionMode: "default",
};

interface RecordedRequest {
  readonly method: string;
  readonly payload: unknown;
}

interface FakeCodexClientHarness {
  readonly client: CodexClient.CodexAppServerClient["Service"];
  readonly requests: Array<RecordedRequest>;
  readonly emitNotification: <M extends CodexRpc.ServerNotificationMethod>(
    method: M,
    payload: CodexRpc.ServerNotificationParamsByMethod[M],
  ) => Effect.Effect<void>;
}

function makeFakeCodexClient(options?: {
  readonly nativeThreadId?: string;
  readonly turnIds?: ReadonlyArray<string>;
  readonly failEnvironmentAdd?: (
    payload: CodexRpc.ClientRequestParamsByMethod["environment/add"],
  ) => Error | undefined;
}): FakeCodexClientHarness {
  const requests: Array<RecordedRequest> = [];
  const notificationHandlers = new Map<
    string,
    (payload: unknown) => Effect.Effect<void, CodexError.CodexAppServerError>
  >();
  let turnIndex = 0;
  const nativeThreadId = options?.nativeThreadId ?? "codex-mesh-thread-1";
  const turnIds = options?.turnIds ?? ["turn-1", "turn-2", "turn-3"];

  const makeThreadObject = (id: string, cwd: string) => ({
    id,
    preview: "",
    ephemeral: false,
    modelProvider: "openai",
    createdAt: 1782622440,
    updatedAt: 1782622440,
    status: { type: "idle" as const },
    path: null,
    cwd,
    cliVersion: "0.177.4",
    source: "appServer",
    agentNickname: null,
    agentRole: null,
    gitInfo: null,
    name: null,
    turns: [],
  });

  const makeTurnObject = (id: string) => ({
    id,
    items: [],
    itemsView: "notLoaded",
    status: "inProgress",
    error: null,
    startedAt: 1782622440,
    completedAt: null,
    durationMs: null,
  });

  const handleRequest = (method: string, payload: unknown) =>
      Effect.gen(function* () {
        requests.push({ method, payload });
        if (method === "initialize") {
          return { userAgent: "codex-app-server/0.177.4" };
        }
        if (method === "environment/add") {
          const failure = options?.failEnvironmentAdd?.(
            payload as CodexRpc.ClientRequestParamsByMethod["environment/add"],
          );
          if (failure !== undefined) {
            return yield* Effect.fail(failure);
          }
          return {};
        }
        if (method === "thread/start") {
          const params = payload as { readonly cwd?: string };
          return {
            thread: makeThreadObject(nativeThreadId, params.cwd ?? "/srv/api"),
            model: "gpt-5.4",
            modelProvider: "openai",
            serviceTier: null,
            cwd: params.cwd ?? "/srv/api",
            approvalPolicy: "never",
            approvalsReviewer: "user",
            sandbox: { type: "dangerFullAccess" },
            reasoningEffort: "medium",
          };
        }
        if (method === "thread/resume") {
          const params = payload as { readonly threadId: string; readonly cwd?: string };
          return {
            thread: makeThreadObject(params.threadId, params.cwd ?? "/srv/api"),
            model: "gpt-5.4",
            modelProvider: "openai",
            serviceTier: null,
            cwd: params.cwd ?? "/srv/api",
            approvalPolicy: "never",
            approvalsReviewer: "user",
            sandbox: { type: "dangerFullAccess" },
            reasoningEffort: "medium",
          };
        }
        if (method === "turn/start") {
          const id = turnIds[turnIndex++] ?? `turn-${turnIndex}`;
          return { turn: makeTurnObject(id) };
        }
        if (method === "config/read") {
          return { config: {}, origins: {}, layers: null };
        }
        if (method === "thread/name/set") {
          return {};
        }
        return {};
      });

  const client = {
    raw: {
      request: handleRequest,
    } as unknown as CodexClient.CodexAppServerClient["Service"]["raw"],
    awaitTermination: Effect.never,
    request: handleRequest as CodexClient.CodexAppServerClient["Service"]["request"],
    notify: (() => Effect.void) as CodexClient.CodexAppServerClient["Service"]["notify"],
    handleServerRequest: (() => Effect.void) as CodexClient.CodexAppServerClient["Service"]["handleServerRequest"],
    handleServerNotification: ((method: string, handler: (payload: unknown) => Effect.Effect<void, CodexError.CodexAppServerError>) =>
      Effect.sync(() => {
        notificationHandlers.set(method, handler);
      })) as CodexClient.CodexAppServerClient["Service"]["handleServerNotification"],
    handleUnknownServerRequest: () => Effect.void,
    handleUnknownServerNotification: () => Effect.void,
  } satisfies CodexClient.CodexAppServerClient["Service"];

  return {
    client,
    requests,
    emitNotification: (method, payload) =>
      Effect.gen(function* () {
        const handler = notificationHandlers.get(method);
        if (handler !== undefined) {
          yield* handler(payload).pipe(Effect.orDie);
        }
      }),
  };
}

function makeTestAppThread(input: {
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
  readonly withAdditionalWorkspaces?: boolean;
}): OrchestrationV2AppThread {
  return {
    createdBy: "user",
    creationSource: "web",
    id: input.threadId,
    projectId: ProjectId.make("project-mesh"),
    title: "Mesh Thread",
    providerInstanceId: CodexAdapterV2.CODEX_DEFAULT_INSTANCE_ID,
    modelSelection: TEST_MODEL_SELECTION,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: input.providerThread.id,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: input.threadId,
    },
    forkedFrom: null,
    createdAt: input.now,
    updatedAt: input.now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
    ...(input.withAdditionalWorkspaces === true
      ? {
          additionalWorkspaces: [
            {
              projectId: ProjectId.make("project-mesh-2"),
              environmentId: "s2",
            },
          ],
        }
      : {}),
  };
}

function makeTestTurnInput(input: {
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
  readonly attemptId: RunAttemptId;
  readonly text: string;
  readonly withAdditionalWorkspaces?: boolean;
  readonly meshEnvironments?: ReadonlyArray<CodexMeshEnvironmentTarget>;
}): ProviderAdapter.ProviderAdapterV2TurnInput {
  return {
    appThread: makeTestAppThread({
      threadId: input.threadId,
      providerThread: input.providerThread,
      now: input.now,
      ...(input.withAdditionalWorkspaces === true ? { withAdditionalWorkspaces: true } : {}),
    }),
    threadId: input.threadId,
    runId: RunId.make(`run-${input.attemptId}`),
    runOrdinal: 1,
    providerTurnOrdinal: 1,
    attemptId: input.attemptId,
    rootNodeId: NodeId.make(`node-${input.attemptId}`),
    providerThread: input.providerThread,
    message: {
      createdBy: "user",
      creationSource: "web",
      messageId: MessageId.make(`message-${input.attemptId}`),
      text: input.text,
      attachments: [],
    },
    modelSelection: TEST_MODEL_SELECTION,
    runtimePolicy: TEST_RUNTIME_POLICY,
    ...(input.meshEnvironments === undefined ? {} : { meshEnvironments: input.meshEnvironments }),
  } as ProviderAdapter.ProviderAdapterV2TurnInput;
}

const TEST_ENV_LAYER = Layer.mergeAll(
  IdAllocator.layer,
  McpProviderSessions.layer,
  NodeServices.layer,
  NodeCrypto.layer,
);

describe("CodexMeshEnvironments helpers", () => {
  it.effect("returns undefined for single-machine omitted or empty targets", () =>
    Effect.gen(function* () {
      assert.isUndefined(yield* compileCodexMeshEnvironments(undefined));
      assert.isUndefined(yield* compileCodexMeshEnvironments([]));
      assert.isUndefined(readMeshEnvironments({}));
      assert.deepStrictEqual(readMeshEnvironments({ meshEnvironments: [] }), []);
    }),
  );

  it.effect("groups multiple directories on the same node and preserves identical paths on distinct nodes", () =>
    Effect.gen(function* () {
      const compiled = yield* compileCodexMeshEnvironments([
        {
          environmentId: "s1",
          cwd: "/srv/api",
          execServerUrl: "ws://10.0.0.1:4100/exec",
          authBearerToken: "secret-s1",
        },
        {
          environmentId: "s1",
          cwd: "/srv/shared",
          execServerUrl: "ws://10.0.0.1:4100/exec",
          authBearerToken: "secret-s1",
        },
        {
          environmentId: "s2",
          cwd: "/srv/api",
          execServerUrl: "ws://10.0.0.2:4100/exec",
          authBearerToken: "secret-s2",
        },
        {
          environmentId: "local",
          cwd: "/srv/local",
        },
      ]);

      assert.isDefined(compiled);
      assert.deepStrictEqual(compiled.turnEnvironments, [
        {
          environmentId: "s1",
          cwd: "/srv/api",
          runtimeWorkspaceRoots: ["/srv/api", "/srv/shared"],
        },
        {
          environmentId: "s2",
          cwd: "/srv/api",
        },
        {
          environmentId: "local",
          cwd: "/srv/local",
        },
      ]);
      assert.isTrue(compiled.localEnvironmentIds.has("local"));
      assert.isTrue(compiled.remoteEnvironmentIds.has("s1"));
      assert.isTrue(compiled.remoteEnvironmentIds.has("s2"));
      assert.lengthOf(compiled.registrations, 2);
      const serialized = JSON.stringify(compiled.turnEnvironments);
      assert.notInclude(serialized, "secret-s1");
      assert.notInclude(serialized, "secret-s2");
      assert.notInclude(serialized, "execServerUrl");
    }),
  );

  it.effect("switches default environment order when caller reorders targets", () =>
    Effect.gen(function* () {
      const first = yield* compileCodexMeshEnvironments([
        { environmentId: "s1", cwd: "/srv/api", execServerUrl: "ws://10.0.0.1:4100/exec" },
        { environmentId: "s2", cwd: "/srv/api", execServerUrl: "ws://10.0.0.2:4100/exec" },
      ]);
      const second = yield* compileCodexMeshEnvironments([
        { environmentId: "s2", cwd: "/srv/api", execServerUrl: "ws://10.0.0.2:4100/exec" },
        { environmentId: "s1", cwd: "/srv/api", execServerUrl: "ws://10.0.0.1:4100/exec" },
      ]);
      assert.equal(first?.turnEnvironments[0]?.environmentId, "s1");
      assert.equal(second?.turnEnvironments[0]?.environmentId, "s2");
    }),
  );

  it.effect("rejects invalid or conflicting environment bindings without leaking secrets", () =>
    Effect.gen(function* () {
      const missingEnvId = yield* compileCodexMeshEnvironments([
        { environmentId: "   ", cwd: "/srv/api" },
      ]).pipe(Effect.flip);
      assert.equal(missingEnvId._tag, "ProviderAdapterProtocolError");

      const conflictingAuth = yield* compileCodexMeshEnvironments([
        {
          environmentId: "s1",
          cwd: "/srv/a",
          execServerUrl: "ws://10.0.0.1:4100/exec",
          authBearerToken: "token-alpha-999",
        },
        {
          environmentId: "s1",
          cwd: "/srv/b",
          execServerUrl: "ws://10.0.0.1:4100/exec",
          authBearerToken: "token-beta-888",
        },
      ]).pipe(Effect.flip);
      assert.equal(conflictingAuth._tag, "ProviderAdapterProtocolError");
      assert.notInclude(conflictingAuth.detail, "token-alpha-999");
      assert.notInclude(conflictingAuth.detail, "token-beta-888");
    }),
  );

  it.effect("scrubs bearer tokens and URL credentials from registration errors", () =>
    Effect.gen(function* () {
      const secretToken = "top-secret-bearer-xyz";
      const secretUrl = "wss://user:pass@mesh.example.com:443/exec?token=query-secret";
      assert.equal(sanitizeExecServerUrl(secretUrl), "wss://mesh.example.com/exec");
      assert.equal(scrubBearerToken(`bad ${secretToken}`, secretToken), "bad [REDACTED]");

      const fake = makeFakeCodexClient({
        failEnvironmentAdd: () =>
          new Error(`handshake failed for ${secretUrl} with bearer ${secretToken}`),
      });
      const registry = yield* makeCodexMeshEnvironmentRegistry(fake.client);
      const compiled = yield* compileCodexMeshEnvironments([
        {
          environmentId: "s1",
          cwd: "/srv/api",
          execServerUrl: secretUrl,
          authBearerToken: secretToken,
        },
      ]);
      assert.isDefined(compiled);
      const failure = yield* registry.ensureRegistered(compiled).pipe(Effect.flip);
      assert.equal(failure._tag, "ProviderAdapterProtocolError");
      assert.notInclude(failure.detail, secretToken);
      assert.notInclude(failure.detail, "user:pass");
      assert.notInclude(failure.detail, "query-secret");
      assert.include(failure.detail, "wss://mesh.example.com/exec");
    }),
  );

  it.effect("extracts exact raw tool attribution and never guesses unknown values", () =>
    Effect.gen(function* () {
      const tracker = makeCodexToolEnvironmentAttributionTracker();
      const allowed = new Set(["s1", "s2"]);

      assert.deepStrictEqual(
        extractRawToolEnvironmentAttribution({
          type: "function_call",
          call_id: "call-1",
          name: "view_image",
          arguments: JSON.stringify({ path: "/srv/api/a.png", environment_id: "s1" }),
        }),
        { callId: "call-1", environmentId: "s1" },
      );
      assert.deepStrictEqual(
        extractRawToolEnvironmentAttribution({
          type: "custom_tool_call",
          call_id: "call-2",
          name: "apply_patch",
          input: JSON.stringify({ environmentId: "s2" }),
        }),
        { callId: "call-2", environmentId: "s2" },
      );
      assert.isUndefined(
        extractRawToolEnvironmentAttribution({
          type: "function_call",
          call_id: "call-3",
          name: "view_image",
          arguments: JSON.stringify({ path: "/srv/api/a.png" }),
        }),
      );

      tracker.recordFromRawResponseItem({
        threadId: "t1",
        turnId: "turn-1",
        item: {
          type: "function_call",
          call_id: "call-1",
          name: "view_image",
          arguments: JSON.stringify({ path: "/srv/api/a.png", environment_id: "s1" }),
        },
      });
      tracker.recordFromRawResponseItem({
        threadId: "t1",
        turnId: "turn-1",
        item: {
          type: "function_call",
          call_id: "call-unlisted",
          name: "view_image",
          arguments: JSON.stringify({ path: "/srv/api/a.png", environment_id: "s99" }),
        },
      });
      tracker.recordExplicit("turn-1", "cmd-1", "s2");

      assert.equal(tracker.resolve("turn-1", "call-1", allowed), "s1");
      assert.equal(tracker.resolve("turn-1", "cmd-1", allowed), "s2");
      assert.isUndefined(tracker.resolve("turn-1", "call-unlisted", allowed));
      assert.isUndefined(tracker.resolve("turn-1", "unknown-call", allowed));

      tracker.clearTurn("turn-1");
      assert.isUndefined(tracker.resolve("turn-1", "call-1", allowed));
    }),
  );

  it.effect("omits redundant MCP additional-workspace hint when native meshEnvironments are active", () =>
    Effect.gen(function* () {
      const nativeParams = yield* CodexAdapterV2.buildCodexTurnStartParams({
        nativeThreadId: "thread-native",
        codexInput: [{ type: "text", text: "Check both nodes", text_elements: [] }],
        runtimePolicy: TEST_RUNTIME_POLICY,
        modelSelection: TEST_MODEL_SELECTION,
        hasT3Mcp: true,
        hasAdditionalWorkspaces: true,
        meshEnvironments: [
          { environmentId: "s1", cwd: "/srv/api" },
          { environmentId: "s2", cwd: "/srv/api" },
        ],
      });
      assert.deepStrictEqual(nativeParams.environments, [
        { environmentId: "s1", cwd: "/srv/api" },
        { environmentId: "s2", cwd: "/srv/api" },
      ]);
      assert.isUndefined(nativeParams.additionalContext?.t3_code_workspaces);

      const singleMachineParams = yield* CodexAdapterV2.buildCodexTurnStartParams({
        nativeThreadId: "thread-single",
        codexInput: [{ type: "text", text: "Check additional workspace", text_elements: [] }],
        runtimePolicy: TEST_RUNTIME_POLICY,
        modelSelection: TEST_MODEL_SELECTION,
        hasT3Mcp: true,
        hasAdditionalWorkspaces: true,
      });
      assert.isUndefined(singleMachineParams.environments);
      assert.isDefined(singleMachineParams.additionalContext?.t3_code_workspaces);
    }),
  );
});

describe("CodexAdapterV2 native multi-environment integration", () => {
  it.effect(
    "registers environments once per connection, binds thread/start and turn/start, attributes same-path images, and never guesses unknown attribution",
    () =>
      Effect.gen(function* () {
        const fake = makeFakeCodexClient({
          nativeThreadId: "native-mesh-thread",
          turnIds: ["native-turn-1"],
        });
        const adapter = yield* CodexAdapterV2.makeCodexAdapterV2({
          instanceId: CodexAdapterV2.CODEX_DEFAULT_INSTANCE_ID,
          settings: DEFAULT_CODEX_SETTINGS,
          environment: {},
          clientFactory: {
            open: () => Effect.succeed(fake.client),
          },
          digest: yield* Digest.Digest,
          fileSystem: yield* FileSystem.FileSystem,
          idAllocator: yield* IdAllocator.IdAllocatorV2,
          serverConfig: yield* ProviderReplayHarness.makeReplayServerConfig("mesh-multi-env").pipe(
            Effect.orDie,
          ),
        });

        const threadId = ThreadId.make("app-thread-mesh-1");
        const meshTargets: ReadonlyArray<CodexMeshEnvironmentTarget> = [
          {
            environmentId: "s1",
            cwd: "/srv/api",
            execServerUrl: "ws://10.0.0.1:4100/exec",
            authBearerToken: "secret-token-s1",
          },
          {
            environmentId: "s2",
            cwd: "/srv/api",
            execServerUrl: "ws://10.0.0.2:4100/exec",
            authBearerToken: "secret-token-s2",
          },
          {
            environmentId: "local",
            cwd: "/srv/api",
          },
        ];

        const runtime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("session-mesh-1"),
          modelSelection: TEST_MODEL_SELECTION,
          runtimePolicy: TEST_RUNTIME_POLICY,
          meshEnvironments: meshTargets,
        } as ProviderAdapter.ProviderAdapterV2OpenSessionInput);

        const events: Array<ProviderAdapter.ProviderAdapterV2Event> = [];
        const terminal = yield* Deferred.make<void>();
        const eventFiber = yield* Stream.runForEach(runtime.events, (event) =>
          Effect.sync(() => {
            events.push(event);
          }).pipe(
            Effect.andThen(
              event.type === "turn.terminal"
                ? Deferred.succeed(terminal, undefined).pipe(Effect.asVoid)
                : Effect.void,
            ),
          ),
        ).pipe(Effect.forkScoped);

        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection: TEST_MODEL_SELECTION,
          runtimePolicy: TEST_RUNTIME_POLICY,
        });

        yield* runtime.startTurn(
          makeTestTurnInput({
            threadId,
            providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-mesh-1"),
            text: "Inspect charts on s1 and s2",
            withAdditionalWorkspaces: true,
            meshEnvironments: meshTargets,
          }),
        );

        const envAdds = fake.requests.filter((entry) => entry.method === "environment/add");
        assert.lengthOf(envAdds, 2);
        assert.deepStrictEqual(
          envAdds.map((entry) => (entry.payload as { environmentId: string }).environmentId),
          ["s1", "s2"],
        );

        const threadStart = fake.requests.find((entry) => entry.method === "thread/start");
        assert.isDefined(threadStart);
        assert.deepStrictEqual(
          (threadStart.payload as { environments?: unknown }).environments,
          [
            { environmentId: "s1", cwd: "/srv/api" },
            { environmentId: "s2", cwd: "/srv/api" },
            { environmentId: "local", cwd: "/srv/api" },
          ],
        );

        const turnStart = fake.requests.find((entry) => entry.method === "turn/start");
        assert.isDefined(turnStart);
        const turnStartPayload = turnStart.payload as {
          environments?: unknown;
          additionalContext?: Record<string, unknown>;
        };
        assert.deepStrictEqual(turnStartPayload.environments, [
          { environmentId: "s1", cwd: "/srv/api" },
          { environmentId: "s2", cwd: "/srv/api" },
          { environmentId: "local", cwd: "/srv/api" },
        ]);
        assert.isUndefined(turnStartPayload.additionalContext?.t3_code_workspaces);
        assert.notInclude(JSON.stringify(turnStartPayload), "secret-token-s1");
        assert.notInclude(JSON.stringify(turnStartPayload), "secret-token-s2");

        yield* fake.emitNotification("rawResponseItem/completed", {
          threadId: "native-mesh-thread",
          turnId: "native-turn-1",
          item: {
            type: "function_call",
            call_id: "img-s1",
            name: "view_image",
            arguments: JSON.stringify({ path: "/srv/api/chart.png", environment_id: "s1" }),
          },
        });
        yield* fake.emitNotification("rawResponseItem/completed", {
          threadId: "native-mesh-thread",
          turnId: "native-turn-1",
          item: {
            type: "function_call",
            call_id: "img-s2",
            name: "view_image",
            arguments: JSON.stringify({ path: "/srv/api/chart.png", environment_id: "s2" }),
          },
        });
        yield* fake.emitNotification("rawResponseItem/completed", {
          threadId: "native-mesh-thread",
          turnId: "native-turn-1",
          item: {
            type: "function_call",
            call_id: "img-local",
            name: "view_image",
            arguments: JSON.stringify({ path: "/srv/api/chart.png", environment_id: "local" }),
          },
        });

        for (const itemId of ["img-s1", "img-s2", "img-local", "img-unknown"]) {
          yield* fake.emitNotification("item/completed", {
            threadId: "native-mesh-thread",
            turnId: "native-turn-1",
            item: {
              type: "imageView",
              id: itemId,
              path: "/srv/api/chart.png",
            },
            completedAtMs: 2,
          });
        }

        yield* fake.emitNotification("turn/completed", {
          threadId: "native-mesh-thread",
          turn: {
            id: "native-turn-1",
            items: [],
            itemsView: "notLoaded",
            status: "completed",
            error: null,
            startedAt: 1782622440,
            completedAt: 1782622450,
            durationMs: null,
          } as CodexSchema.V2TurnCompletedNotification["turn"],
        });

        yield* Deferred.await(terminal);
        yield* Fiber.interrupt(eventFiber);

        const imageItems = events.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "dynamic_tool"
            ? [event.turnItem]
            : [],
        );
        assert.lengthOf(imageItems, 4);

        const byInputEnv = new Map<string, (typeof imageItems)[number]>();
        let unknownItem: (typeof imageItems)[number] | undefined;
        for (const item of imageItems) {
          const input = item.input as { path?: string; environmentId?: string } | undefined;
          if (input?.environmentId !== undefined) {
            byInputEnv.set(input.environmentId, item);
          } else {
            unknownItem = item;
          }
        }

        assert.isDefined(byInputEnv.get("s1"));
        assert.isUndefined(byInputEnv.get("s1")?.viewedImagePath);
        assert.isDefined(byInputEnv.get("s2"));
        assert.isUndefined(byInputEnv.get("s2")?.viewedImagePath);
        assert.isDefined(byInputEnv.get("local"));
        assert.equal(byInputEnv.get("local")?.viewedImagePath, "/srv/api/chart.png");
        assert.isDefined(unknownItem);
        assert.isUndefined(unknownItem?.viewedImagePath);
        assert.isUndefined((unknownItem?.input as { environmentId?: string } | undefined)?.environmentId);
      }).pipe(Effect.scoped, Effect.provide(TEST_ENV_LAYER)),
  );

  it.effect(
    "rebuilds environment registration on reconnect, omits environments on thread/resume, rebinds on turn/start, and invalidates on disconnect",
    () =>
      Effect.gen(function* () {
        const connections: Array<FakeCodexClientHarness> = [];
        const adapter = yield* CodexAdapterV2.makeCodexAdapterV2({
          instanceId: CodexAdapterV2.CODEX_DEFAULT_INSTANCE_ID,
          settings: DEFAULT_CODEX_SETTINGS,
          environment: {},
          clientFactory: {
            open: () =>
              Effect.sync(() => {
                const fake = makeFakeCodexClient({
                  nativeThreadId: "native-resume-thread",
                  turnIds: ["turn-after-resume-1", "turn-after-disconnect-2"],
                });
                connections.push(fake);
                return fake.client;
              }),
          },
          digest: yield* Digest.Digest,
          fileSystem: yield* FileSystem.FileSystem,
          idAllocator: yield* IdAllocator.IdAllocatorV2,
          serverConfig: yield* ProviderReplayHarness.makeReplayServerConfig("mesh-resume").pipe(
            Effect.orDie,
          ),
        });

        const threadId = ThreadId.make("app-thread-resume");
        const meshTargets: ReadonlyArray<CodexMeshEnvironmentTarget> = [
          {
            environmentId: "s1",
            cwd: "/srv/api",
            execServerUrl: "ws://10.0.0.1:4100/exec",
            authBearerToken: "token-1",
          },
          {
            environmentId: "s2",
            cwd: "/srv/api",
            execServerUrl: "ws://10.0.0.2:4100/exec",
            authBearerToken: "token-2",
          },
        ];

        const firstRuntime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("session-1"),
          modelSelection: TEST_MODEL_SELECTION,
          runtimePolicy: TEST_RUNTIME_POLICY,
          meshEnvironments: meshTargets,
        } as ProviderAdapter.ProviderAdapterV2OpenSessionInput);

        const providerThread = yield* firstRuntime.ensureThread({
          threadId,
          modelSelection: TEST_MODEL_SELECTION,
          runtimePolicy: TEST_RUNTIME_POLICY,
        });
        assert.lengthOf(
          connections[0]!.requests.filter((entry) => entry.method === "environment/add"),
          2,
        );

        const secondRuntime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("session-2"),
          modelSelection: TEST_MODEL_SELECTION,
          runtimePolicy: TEST_RUNTIME_POLICY,
          meshEnvironments: meshTargets,
        } as ProviderAdapter.ProviderAdapterV2OpenSessionInput);

        const secondConnection = connections[1]!;
        const resumedThread = yield* secondRuntime.resumeThread({
          threadId,
          providerThread,
          modelSelection: TEST_MODEL_SELECTION,
          runtimePolicy: TEST_RUNTIME_POLICY,
        });

        const resumeCall = secondConnection.requests.find((entry) => entry.method === "thread/resume");
        assert.isDefined(resumeCall);
        assert.isFalse("environments" in (resumeCall.payload as Record<string, unknown>));
        assert.lengthOf(
          secondConnection.requests.filter((entry) => entry.method === "environment/add"),
          0,
        );

        yield* secondRuntime.startTurn(
          makeTestTurnInput({
            threadId,
            providerThread: resumedThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-resume-1"),
            text: "Continue after resume",
            meshEnvironments: meshTargets,
          }),
        );

        assert.lengthOf(
          secondConnection.requests.filter((entry) => entry.method === "environment/add"),
          2,
        );
        const turnStartAfterResume = secondConnection.requests.find(
          (entry) => entry.method === "turn/start",
        );
        assert.isDefined(turnStartAfterResume);
        assert.deepStrictEqual(
          (turnStartAfterResume.payload as { environments?: unknown }).environments,
          [
            { environmentId: "s1", cwd: "/srv/api" },
            { environmentId: "s2", cwd: "/srv/api" },
          ],
        );

        yield* secondConnection.emitNotification("thread/environment/disconnected", {
          threadId: "native-resume-thread",
          environmentId: "s2",
        });

        yield* secondRuntime.startTurn(
          makeTestTurnInput({
            threadId,
            providerThread: resumedThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-resume-2"),
            text: "Reconnect s2 only",
            meshEnvironments: meshTargets,
          }),
        );

        const secondConnectionAdds = secondConnection.requests.filter(
          (entry) => entry.method === "environment/add",
        );
        assert.lengthOf(secondConnectionAdds, 3);
        assert.equal(
          (secondConnectionAdds[2]!.payload as { environmentId: string }).environmentId,
          "s2",
        );
      }).pipe(Effect.scoped, Effect.provide(TEST_ENV_LAYER)),
  );

  it.effect("preserves single-machine behavior when meshEnvironments is omitted", () =>
    Effect.gen(function* () {
      const fake = makeFakeCodexClient({
        nativeThreadId: "native-single-thread",
        turnIds: ["native-single-turn"],
      });
      const adapter = yield* CodexAdapterV2.makeCodexAdapterV2({
        instanceId: CodexAdapterV2.CODEX_DEFAULT_INSTANCE_ID,
        settings: DEFAULT_CODEX_SETTINGS,
        environment: {},
        clientFactory: {
          open: () => Effect.succeed(fake.client),
        },
        digest: yield* Digest.Digest,
        fileSystem: yield* FileSystem.FileSystem,
        idAllocator: yield* IdAllocator.IdAllocatorV2,
        serverConfig: yield* ProviderReplayHarness.makeReplayServerConfig("single-machine").pipe(
          Effect.orDie,
        ),
      });

      const threadId = ThreadId.make("app-thread-single");
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("session-single"),
        modelSelection: TEST_MODEL_SELECTION,
        runtimePolicy: TEST_RUNTIME_POLICY,
      });

      const events: Array<ProviderAdapter.ProviderAdapterV2Event> = [];
      const terminal = yield* Deferred.make<void>();
      const eventFiber = yield* Stream.runForEach(runtime.events, (event) =>
        Effect.sync(() => {
          events.push(event);
        }).pipe(
          Effect.andThen(
            event.type === "turn.terminal"
              ? Deferred.succeed(terminal, undefined).pipe(Effect.asVoid)
              : Effect.void,
          ),
        ),
      ).pipe(Effect.forkScoped);

      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection: TEST_MODEL_SELECTION,
        runtimePolicy: TEST_RUNTIME_POLICY,
      });

      yield* runtime.startTurn(
        makeTestTurnInput({
          threadId,
          providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("attempt-single-1"),
          text: "Show single-machine image",
        }),
      );

      assert.lengthOf(
        fake.requests.filter((entry) => entry.method === "environment/add"),
        0,
      );
      const threadStart = fake.requests.find((entry) => entry.method === "thread/start");
      const turnStart = fake.requests.find((entry) => entry.method === "turn/start");
      assert.isFalse("environments" in (threadStart!.payload as Record<string, unknown>));
      assert.isFalse("environments" in (turnStart!.payload as Record<string, unknown>));

      yield* fake.emitNotification("item/completed", {
        threadId: "native-single-thread",
        turnId: "native-single-turn",
        item: {
          type: "imageView",
          id: "single-img",
          path: "/srv/api/single.png",
        },
        completedAtMs: 2,
      });
      yield* fake.emitNotification("turn/completed", {
        threadId: "native-single-thread",
        turn: {
          id: "native-single-turn",
          items: [],
          itemsView: "notLoaded",
          status: "completed",
          error: null,
          startedAt: 1782622440,
          completedAt: 1782622450,
          durationMs: null,
        } as CodexSchema.V2TurnCompletedNotification["turn"],
      });

      yield* Deferred.await(terminal);
      yield* Fiber.interrupt(eventFiber);

      const imageItems = events.flatMap((event) =>
        event.type === "turn_item.updated" && event.turnItem.type === "dynamic_tool"
          ? [event.turnItem]
          : [],
      );
      assert.lengthOf(imageItems, 1);
      assert.equal(imageItems[0]?.viewedImagePath, "/srv/api/single.png");
    }).pipe(Effect.scoped, Effect.provide(TEST_ENV_LAYER)),
  );
});
