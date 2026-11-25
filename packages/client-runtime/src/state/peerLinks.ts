import { EnvironmentId, type PeerLinkSummary, WS_METHODS } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import { AsyncResult, Atom } from "effect/reactivity";

import type { EnvironmentRegistry } from "../connection/registry.ts";
import { createEnvironmentRpcCommand, createEnvironmentRpcQueryAtomFamily } from "./runtime.ts";

export function createPeerLinkEnvironmentAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | R, E>,
) {
  const list = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "environment-data:peer-links:list",
    tag: WS_METHODS.peerLinksList,
    // Listing probes every linked environment, so a list stays fresh briefly.
    staleTimeMs: 10_000,
  });
  const projectRoutes = Atom.family((hostKey: string) =>
    Atom.make((get) => {
      const hosts =
        hostKey.length > 0 ? hostKey.split(",").map((id) => EnvironmentId.make(id)) : [];
      const routes = new Map<
        EnvironmentId,
        { readonly via: EnvironmentId; readonly link: PeerLinkSummary }
      >();
      for (const via of hosts) {
        const response = get(list({ environmentId: via, input: {} }));
        const links = AsyncResult.getOrElse(response, () => null)?.links ?? [];
        for (const link of links) {
          if (
            link.status === "reachable" &&
            link.access === "full-access" &&
            !routes.has(link.environmentId)
          ) {
            routes.set(link.environmentId, { via, link });
          }
        }
      }
      return routes;
    }),
  );
  return {
    list,
    projectRoutes,
    browseProjects: createEnvironmentRpcQueryAtomFamily(runtime, {
      label: "environment-data:peer-projects:browse",
      tag: WS_METHODS.peerProjectsBrowse,
    }),
    readProject: createEnvironmentRpcQueryAtomFamily(runtime, {
      label: "environment-data:peer-projects:read",
      tag: WS_METHODS.peerProjectsRead,
      staleTimeMs: 10_000,
    }),
    createProject: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:peer-projects:create",
      tag: WS_METHODS.peerProjectsCreate,
      onSuccess: ({ environmentId }, registry) =>
        Effect.sync(() =>
          registry.refresh(list({ environmentId, input: { includeWorkspaces: true } })),
        ),
    }),
    registerProject: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:peer-projects:register",
      tag: WS_METHODS.peerProjectsRegister,
      onSuccess: ({ environmentId }, registry) =>
        Effect.sync(() =>
          registry.refresh(list({ environmentId, input: { includeWorkspaces: true } })),
        ),
    }),
    link: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:peer-links:link",
      tag: WS_METHODS.peerLinksLink,
      onSuccess: ({ environmentId }, registry) =>
        Effect.sync(() => registry.refresh(list({ environmentId, input: {} }))),
    }),
    // Leaves the list alone: a batch refreshes it once, when it ends (`runLinkBatch`).
    linkInBatch: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:peer-links:link-in-batch",
      tag: WS_METHODS.peerLinksLink,
    }),
    unlink: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:peer-links:unlink",
      tag: WS_METHODS.peerLinksUnlink,
      onSuccess: ({ environmentId }, registry) =>
        Effect.sync(() => registry.refresh(list({ environmentId, input: {} }))),
    }),
    // An agent's link card. One answer per card at a time.
    answerRequest: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:peer-links:answer-request",
      tag: WS_METHODS.peerLinksAnswerRequest,
      concurrency: {
        mode: "singleFlight",
        key: ({ environmentId, input }) =>
          JSON.stringify([environmentId, input.threadId, input.turnItemId]),
      },
      onSuccess: ({ environmentId }, registry) =>
        Effect.sync(() => registry.refresh(list({ environmentId, input: {} }))),
    }),
  };
}

const EXPIRY_WARNING_DAYS = 5;

export type PeerLinkHealth =
  | { readonly kind: "reachable"; readonly expiresInDays: number | null }
  | { readonly kind: "unreachable"; readonly detail: string | null }
  | { readonly kind: "failing"; readonly detail: string }
  | { readonly kind: "expired" };

/**
 * Listing only checks that the peer answers, so a link whose last call failed
 * (the peer revoked it, say) is `failing` with the recorded reason; the next
 * successful call clears it.
 */
export function peerLinkHealth(link: PeerLinkSummary, now: DateTime.Utc): PeerLinkHealth {
  if (link.status === "expired" || DateTime.isLessThanOrEqualTo(link.expiresAt, now)) {
    return { kind: "expired" };
  }
  if (link.status === "unreachable") return { kind: "unreachable", detail: link.lastError };
  if (link.lastError !== null) return { kind: "failing", detail: link.lastError };
  const days = Math.ceil(Duration.toDays(DateTime.distance(now, link.expiresAt)));
  return { kind: "reachable", expiresInDays: days <= EXPIRY_WARNING_DAYS ? days : null };
}
