import type { EnvironmentId, HostResourcesSnapshot } from "@t3tools/contracts";

export type MeshNodeStatus = "reachable" | "offline" | "expired" | "checking";

export interface MeshNodeEnvironment {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly direct: boolean;
  readonly resources?: HostResourcesSnapshot;
  readonly status: MeshNodeStatus;
}

export interface MeshNodeLink {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly status: "reachable" | "offline" | "expired";
  readonly lastError?: string | null;
  readonly resources?: HostResourcesSnapshot;
}

export interface MeshNodeLinkSnapshot {
  readonly links: ReadonlyArray<MeshNodeLink>;
  readonly pending: boolean;
}

export function buildMeshNodeList(
  environments: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly label: string;
    readonly connected: boolean;
    readonly resources?: HostResourcesSnapshot;
  }>,
  snapshots: ReadonlyArray<MeshNodeLinkSnapshot>,
): ReadonlyArray<MeshNodeEnvironment> {
  const waitingForLinks = snapshots.every(
    (snapshot) => snapshot.pending && snapshot.links.length === 0,
  );
  const nodes = new Map<EnvironmentId, MeshNodeEnvironment>(
    environments.map((environment) => [
      environment.environmentId,
      {
        environmentId: environment.environmentId,
        label: environment.label,
        direct: environment.connected,
        status: environment.connected ? "reachable" : waitingForLinks ? "checking" : "offline",
        ...(environment.resources === undefined ? {} : { resources: environment.resources }),
      },
    ]),
  );

  for (const snapshot of snapshots) {
    for (const link of snapshot.links) {
      const current = nodes.get(link.environmentId);
      if (current?.direct && link.resources === undefined) continue;
      const linkStatus = link.status === "reachable" && link.lastError ? "offline" : link.status;
      const status = current?.direct
        ? "reachable"
        : current?.status === "reachable" || linkStatus === "reachable"
          ? "reachable"
          : current?.status === "expired" || linkStatus === "expired"
            ? "expired"
            : linkStatus;
      nodes.set(link.environmentId, {
        environmentId: link.environmentId,
        label: current?.label ?? link.label,
        direct: current?.direct ?? false,
        status,
        ...((link.resources ?? current?.resources)
          ? { resources: link.resources ?? current?.resources }
          : {}),
      });
    }
  }

  return [...nodes.values()].sort((a, b) =>
    a.status !== b.status
      ? a.status === "reachable"
        ? -1
        : b.status === "reachable"
          ? 1
          : a.label.localeCompare(b.label)
      : a.label.localeCompare(b.label),
  );
}

export function formatGigabytes(bytes: number): string {
  const gigabytes = bytes / 1_073_741_824;
  return gigabytes >= 100 ? `${Math.round(gigabytes)}` : gigabytes.toFixed(1);
}

export function resourcePercent(value: number): number {
  return Math.max(0, Math.min(100, Math.round(value)));
}

export function resourceTone(value: number): "success" | "warning" | "danger" {
  return value >= 90 ? "danger" : value >= 75 ? "warning" : "success";
}

export function usedMemory(data: HostResourcesSnapshot): number {
  return Math.max(0, data.totalMemoryBytes - data.availableMemoryBytes);
}
