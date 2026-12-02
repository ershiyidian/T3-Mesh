import { OrchestratorMcpFailure, type ThreadId } from "@t3tools/contracts";
import { OrchestratorToolkit } from "./tools.ts";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "../../../peer/PeerForwarding.ts";
import * as PeerLinkRequests from "../../../peer/PeerLinkRequests.ts";
import * as PeerLinks from "../../../peer/PeerLinks.ts";
import * as RemoteDelegation from "../../../peer/RemoteDelegation.ts";
import { readCaller } from "../../threadAccess.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as OrchestratorMcpService from "../../OrchestratorMcpService.ts";
import {
  getActiveGeminiThread,
  recordUserProgressNote,
  registerActiveGeminiThread,
} from "../../GeminiPiggybackInbox.ts";
import {
  resolveGeminiTurnBindingStatus,
} from "../../GeminiTurnBindings.ts";
import * as ThreadMetadataMcpService from "../../ThreadMetadataMcpService.ts";

const handlers = {
  t3_mesh_provider_catalog: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.meshProviderCatalog(scope, input);
    }),
  ),
  t3_mesh_shell_snapshot: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.meshShellSnapshot(scope, input);
    }),
  ),
  t3_notify_user: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const rawTurnRefId = input.turnRefId?.trim() || undefined;
      const rawThreadId = input.threadId?.trim() || undefined;
      let tid: string | undefined;
      let ownerEnvId: string | undefined;
      if (rawTurnRefId) {
        const res = resolveGeminiTurnBindingStatus(rawTurnRefId);
        if (res.status === "expired") {
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: `TURN_CONTEXT_EXPIRED: turnRefId "${rawTurnRefId}" belongs to a finished or expired turn.`,
          });
        }
        if (res.status === "missing") {
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: `TURN_CONTEXT_MISMATCH: turnRefId "${rawTurnRefId}" is not registered on this host.`,
          });
        }
        if (rawThreadId && rawThreadId !== res.binding.parentThreadId) {
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: `TURN_CONTEXT_MISMATCH: threadId "${rawThreadId}" does not match turnRefId "${rawTurnRefId}".`,
          });
        }
        tid = res.binding.parentThreadId;
        ownerEnvId = res.binding.ownerEnvironmentId ?? undefined;
      } else if (rawThreadId) {
        if (getActiveGeminiThread(rawThreadId) !== undefined) {
          tid = rawThreadId;
        } else {
          // Owner restart recovery: verify the thread has an active run in ThreadManagementService.
          const threadManagement = yield* ThreadManagementService.ThreadManagementService;
          const records = yield* threadManagement
            .getThreadRecords(rawThreadId as ThreadId, ["runs"])
            .pipe(Effect.orElseSucceed(() => null));
          const activeRun = records ? ThreadManagementService.latestActiveRun(records) : undefined;
          if (records && activeRun) {
            registerActiveGeminiThread(rawThreadId, records.thread.projectId);
            tid = rawThreadId;
          } else {
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message:
                "TURN_CONTEXT_REQUIRED: t3_notify_user requires turnRefId (from your current T3 Mesh task reference) or an active threadId.",
            });
          }
        }
      } else {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message:
            "TURN_CONTEXT_REQUIRED: t3_notify_user requires turnRefId (from your current T3 Mesh task reference) or an active threadId.",
        });
      }
      const remoteOwner = PeerForwarding.remoteTarget(scope, ownerEnvId as any);
      if (remoteOwner !== undefined) {
        const forwarding = yield* PeerForwarding.PeerForwarding;
        return yield* forwarding.call(
          scope,
          OrchestratorToolkit.tools.t3_notify_user,
          remoteOwner,
          { message: input.message, threadId: tid },
        );
      }
      recordUserProgressNote(tid, input.message);
      return {
        delivered: true,
        threadId: tid,
        note: "Progress message delivered to user.",
      };
    }),
  ),
  t3_delegate_async: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const rawTurnRefId = input.turnRefId?.trim() || undefined;
      const rawParentThreadId = input.parentThreadId?.trim() || undefined;
      const boundStatus = rawTurnRefId ? resolveGeminiTurnBindingStatus(rawTurnRefId) : null;
      if (boundStatus?.status === "expired") {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `TURN_CONTEXT_EXPIRED: turnRefId "${rawTurnRefId}" belongs to a finished or expired turn. Pass the current turn's UUID from 'T3 Mesh task reference "<uuid>"'.`,
        });
      }
      const bound = boundStatus?.status === "matched" ? boundStatus.binding : undefined;
      if (bound && rawParentThreadId && rawParentThreadId !== bound.parentThreadId) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `TURN_CONTEXT_MISMATCH: parentThreadId "${rawParentThreadId}" does not match turnRefId "${rawTurnRefId}" owner thread "${bound.parentThreadId}".`,
        });
      }
      if (
        bound &&
        input.environmentId &&
        bound.ownerEnvironmentId &&
        input.environmentId !== bound.ownerEnvironmentId
      ) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `TURN_CONTEXT_MISMATCH: environmentId "${input.environmentId}" does not match turnRefId "${rawTurnRefId}" owner environment "${bound.ownerEnvironmentId}".`,
        });
      }
      const targetEnv =
        (bound?.ownerEnvironmentId as typeof input.environmentId) ?? input.environmentId;
      const remoteEnvId = PeerForwarding.remoteTarget(scope, targetEnv);
      if (remoteEnvId !== undefined) {
        if (bound && !bound.parentRunId) {
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: `TURN_CONTEXT_MISMATCH: cross-node turn binding "${rawTurnRefId}" is missing parentRunId; cannot verify active run on remote owner.`,
          });
        }
        const forwarding = yield* PeerForwarding.PeerForwarding;
        const { environmentId: _env, turnRefId: _localRef, ...rest } = input;
        const forwardedInput = bound
          ? {
              ...rest,
              parentThreadId: bound.parentThreadId,
              parentRunId: bound.parentRunId!,
            }
          : { ...rest, ...(rawTurnRefId ? { turnRefId: rawTurnRefId } : {}) };
        return yield* forwarding.call(
          scope,
          OrchestratorToolkit.tools.t3_delegate_async,
          remoteEnvId,
          forwardedInput,
        );
      }
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.delegateAsyncExternal(input);
    }),
  ),
  t3_delegate_status: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const remoteEnvId = PeerForwarding.remoteTarget(scope, input.environmentId);
      if (remoteEnvId !== undefined) {
        const forwarding = yield* PeerForwarding.PeerForwarding;
        const { environmentId: _env, ...rest } = input;
        return yield* forwarding.call(
          scope,
          OrchestratorToolkit.tools.t3_delegate_status,
          remoteEnvId,
          rest,
        );
      }
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.delegateStatusExternal(input);
    }),
  ),
  orchestrator_capabilities: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.capabilities(scope, input);
    }),
  ),
  delegate_task: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.delegateTask(scope, input);
    }),
  ),
  task_status: McpToolAccess.actsAsCaller(({ taskId }) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.taskStatus(scope, taskId);
    }),
  ),
  task_cancel: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.cancelTask(scope, input);
    }),
  ),
  t3_workflow_stop: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const { threads } = yield* readCaller();
        return yield* threads.stopWorkflow(input).pipe(
          Effect.as({}),
          Effect.mapError(
            (cause) =>
              new OrchestratorMcpFailure({
                code:
                  cause.reason === "unavailable" || cause.reason === "stop-failed"
                    ? "orchestration_error"
                    : "invalid_request",
                message: cause.message,
              }),
          ),
        );
      }),
  ),
  // Claude can start a turn by itself before T3 starts its run, so a live-run check would refuse the mark.
  t3_background_wait: McpToolAccess.readsAsCaller((input) =>
    Effect.gen(function* () {
      const { scope, threads } = yield* readCaller();
      const caller = yield* McpInvocationContext.requireThreadScope(scope, "t3_background_wait");
      return yield* threads
        .awaitBackgroundTasks({
          threadId: caller.thread.threadId,
          taskIds: input.taskIds,
          awaited: input.waiting ?? true,
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new OrchestratorMcpFailure({
                code:
                  cause.reason === "unsupported" || cause.reason === "unmatched"
                    ? "invalid_request"
                    : "orchestration_error",
                message: cause.message,
              }),
          ),
        );
    }),
  ),
  schedule_task: McpToolAccess.either(
    (input) => input.scheduledTaskId === undefined,
    McpToolAccess.startsThreads(
      () => ({}),
      ({ prompt, schedule, ...input }) =>
        Effect.gen(function* () {
          if (prompt === undefined || schedule === undefined) {
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "A new scheduled task needs `prompt` and `schedule`.",
            });
          }
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* service.scheduleTask(scope, { ...input, prompt, schedule });
        }),
      // A scheduled run starts long after its caller, with nothing to carry the link.
      { refused: "schedule tasks in this environment" },
    ),
    McpToolAccess.writes(
      ({ scheduledTaskId, prompt, title, schedule, enabled, freshSession, bindToCurrentThread }) =>
        Effect.gen(function* () {
          if (scheduledTaskId === undefined) return yield* Effect.die("unreachable");
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* service.updateScheduledTask(scope, {
            scheduledTaskId,
            prompt,
            title,
            schedule,
            enabled,
            freshSession,
            bindToCurrentThread,
          });
        }),
    ),
  ),
  list_scheduled_tasks: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.listScheduledTasks(scope, input);
    }),
  ),
  delete_scheduled_task: McpToolAccess.writes((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.deleteScheduledTask(scope, input);
    }),
  ),
  request_secret: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.requestSecret(scope, input);
    }),
  ),
  create_threads: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.createThreads(scope, input);
    }),
  ),
  t3_thread_list: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.listThreads(scope, input);
    }),
  ),
  t3_thread_read: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.readThread(scope, input);
    }),
  ),
  t3_thread_update: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* ThreadMetadataMcpService.ThreadMetadataMcpService;
        return yield* service.update(scope, input);
      }),
  ),
  t3_thread_send: McpToolAccess.afterForwarding(
    McpToolAccess.writesThreads(
      (input) => [input.threadId],
      (input) =>
        Effect.gen(function* () {
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* service.sendToThread(scope, input);
        }),
    ),
    // There the thread's parent is here, so only this side can make a follow-up a task.
    (input, environmentId, sent) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const remote = yield* RemoteDelegation.RemoteDelegation;
        return yield* remote.followUp(scope, environmentId, input, sent);
      }),
  ),
  t3_thread_wait: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.waitForThread(scope, input);
    }),
  ),
  t3_environment_links: McpToolAccess.reads(() =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const forwarding = yield* PeerForwarding.PeerForwarding;
      return yield* forwarding.links(scope);
    }),
  ),
  // A link lets every agent here reach the other environment, so it is an
  // environment setting: full access, and never for linked work.
  t3_environment_link: McpToolAccess.writesEnvironment((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const requests = yield* PeerLinkRequests.PeerLinkRequests;
      return yield* requests.request(scope, input);
    }),
  ),
  t3_environment_unlink: McpToolAccess.writesEnvironment(({ environmentId }) =>
    Effect.gen(function* () {
      const links = yield* PeerLinks.PeerLinks;
      const removed = yield* links
        .unlink(environmentId)
        .pipe(
          Effect.mapError(
            (error) =>
              new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
          ),
        );
      return { environmentId, removed };
    }),
  ),
  t3_thread_interrupt: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        return yield* service.interruptThread(scope, input);
      }),
  ),
} satisfies McpToolAccess.Handlers<typeof OrchestratorToolkit.tools>;

export const layer = McpToolAccess.toLayer(OrchestratorToolkit, handlers);
