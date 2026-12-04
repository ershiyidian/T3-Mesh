import {
  IsoDateTime,
  type MeshNodeDescriptor,
  type MeshProviderRoute,
  type ServerProvider,
  WS_METHODS,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import type { Atom } from "effect/reactivity";

import type { EnvironmentRegistry } from "../connection/registry.ts";
import {
  createEnvironmentRpcQueryAtomFamily,
  createEnvironmentRpcSubscriptionAtomFamily,
} from "./runtime.ts";

export function createMeshNodeEnvironmentAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | R, E>,
) {
  const list = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "environment-data:mesh:nodes:list",
    tag: WS_METHODS.meshNodesList,
    staleTimeMs: 3_000,
    refreshIntervalMs: 5_000,
  });

  const viewSnapshot = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "environment-data:mesh:view:snapshot",
    tag: WS_METHODS.meshViewSnapshot,
    staleTimeMs: 2_000,
    refreshIntervalMs: 5_000,
  });

  const subscribeView = createEnvironmentRpcSubscriptionAtomFamily(runtime, {
    label: "environment-data:mesh:view:stream",
    tag: WS_METHODS.subscribeMeshView,
  });

  const providerCatalog = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "environment-data:mesh:provider-catalog:list",
    tag: WS_METHODS.meshProviderCatalogList,
    staleTimeMs: 10_000,
    refreshIntervalMs: 30_000,
  });

  return {
    list,
    viewSnapshot,
    subscribeView,
    providerCatalog,
  };
}

export function sortMeshNodes(
  nodes: ReadonlyArray<MeshNodeDescriptor>,
): ReadonlyArray<MeshNodeDescriptor> {
  const presenceRank = (presence: MeshNodeDescriptor["presence"]) =>
    presence === "online" ? 0 : presence === "asleep-pushable" ? 1 : 2;
  return [...nodes].sort((a, b) => {
    const rankDiff = presenceRank(a.presence) - presenceRank(b.presence);
    if (rankDiff !== 0) return rankDiff;
    if (a.kind !== b.kind) return a.kind === "server" ? -1 : 1;
    return a.label.localeCompare(b.label);
  });
}

function isLocalProviderReady(provider: ServerProvider): boolean {
  return (
    provider.enabled &&
    provider.installed &&
    provider.status === "ready" &&
    provider.auth.status === "authenticated" &&
    provider.models.length > 0
  );
}

/**
 * Merges cluster-wide ready `MeshProviderRoute` entries into a node's local provider list so that
 * providers installed on capable peer nodes (such as Codex) are transparently available everywhere.
 */
export function mergeMeshProviderRoutesIntoServerProviders(
  localProviders: ReadonlyArray<ServerProvider>,
  routes: ReadonlyArray<MeshProviderRoute>,
): ReadonlyArray<ServerProvider> {
  if (routes.length === 0) return localProviders;

  const mergedById = new Map<string, ServerProvider>();
  for (const provider of localProviders) {
    mergedById.set(provider.instanceId, provider);
  }

  let changed = false;
  for (const route of routes) {
    if (
      !route.installed ||
      route.authenticated !== "yes" ||
      route.status !== "ready" ||
      route.models.length === 0
    ) {
      continue;
    }
    const existing = mergedById.get(route.providerInstanceId);
    if (existing && isLocalProviderReady(existing)) {
      continue;
    }
    const checkedAt = IsoDateTime.make(
      DateTime.formatIso(DateTime.makeUnsafe(route.observedAt)),
    );
    mergedById.set(route.providerInstanceId, {
      ...(existing ?? {}),
      instanceId: route.providerInstanceId,
      driver: route.provider,
      badgeLabel: existing?.badgeLabel ?? "Mesh",
      enabled: true,
      installed: true,
      version: existing?.version ?? null,
      status: "ready",
      auth: { status: "authenticated" },
      checkedAt,
      models: route.models,
      slashCommands: existing?.slashCommands ?? [],
      skills: existing?.skills ?? [],
    });
    changed = true;
  }

  return changed ? [...mergedById.values()] : localProviders;
}
