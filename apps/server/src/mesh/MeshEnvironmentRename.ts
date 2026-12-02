// @effect-diagnostics globalDate:off
import type { EnvironmentId, LamportClock } from "@t3tools/contracts";
import type { ClusterRoster } from "./ClusterRoster.ts";

export interface EnvironmentRenameResult {
  readonly environmentId: EnvironmentId;
  readonly displayName: string;
  readonly mode: "local" | "remote-synced" | "offline-alias";
  readonly nameClock: LamportClock;
}

export interface EnvironmentRenameDeps {
  readonly selfEnvironmentId: EnvironmentId;
  readonly roster: ClusterRoster;
  readonly persistLocalDisplayName: (displayName: string) => Promise<void>;
  readonly persistPeerAlias: (environmentId: EnvironmentId, alias: string, rev: number) => Promise<void>;
  readonly sendRemoteRename: (
    environmentId: EnvironmentId,
    displayName: string,
    clock: LamportClock,
  ) => Promise<boolean>;
}

/**
 * Renames either the local node or any peer node in the cluster:
 * - Local node: persists to settings.json and bumps Lamport clock for Gossip broadcast.
 * - Online peer: pushes rename to target node and updates roster immediately.
 * - Offline peer: saves local_alias immediately so UI reflects the custom name right away
 *   and reconciles automatically once the peer reconnects.
 */
export async function renameEnvironmentNode(
  deps: EnvironmentRenameDeps,
  input: { readonly environmentId: EnvironmentId; readonly displayName: string },
): Promise<EnvironmentRenameResult> {
  const trimmed = input.displayName.trim();
  if (!trimmed) {
    throw new Error("Environment display name cannot be empty.");
  }

  const existing = deps.roster.getNode(input.environmentId);
  const nextRev = (existing?.beacon.nameClock.rev ?? 0) + 1;
  const nextClock: LamportClock = { rev: nextRev, nodeId: deps.selfEnvironmentId };

  if (input.environmentId === deps.selfEnvironmentId) {
    await deps.persistLocalDisplayName(trimmed);
    if (existing) {
      deps.roster.mergeBeacon({
        ...existing.beacon,
        displayName: trimmed,
        nameClock: nextClock,
        seenAt: Date.now(),
      });
    }
    return { environmentId: input.environmentId, displayName: trimmed, mode: "local", nameClock: nextClock };
  }

  const synced = await deps.sendRemoteRename(input.environmentId, trimmed, nextClock).catch(() => false);
  if (synced && existing) {
    deps.roster.mergeBeacon({
      ...existing.beacon,
      displayName: trimmed,
      nameClock: nextClock,
      seenAt: Date.now(),
    });
    await deps.persistPeerAlias(input.environmentId, trimmed, nextRev);
    return {
      environmentId: input.environmentId,
      displayName: trimmed,
      mode: "remote-synced",
      nameClock: nextClock,
    };
  }

  await deps.persistPeerAlias(input.environmentId, trimmed, nextRev);
  deps.roster.setLocalAlias(input.environmentId, trimmed);
  return {
    environmentId: input.environmentId,
    displayName: trimmed,
    mode: "offline-alias",
    nameClock: nextClock,
  };
}
