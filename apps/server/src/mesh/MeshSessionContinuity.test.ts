import { EnvironmentId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";
import {
  mergeClusterServiceConfig,
  selectDefaultSessionReplicas,
  type ClusterServiceConfigSnapshot,
} from "./ClusterConfigSync.ts";

describe("ClusterConfigSync & Session-Only Failover (Step 4)", () => {
  it("selects K=2 healthy full-access standby peers prioritizing high-availability nodes", () => {
    const selfId = EnvironmentId.make("env-g20");
    const gwId = EnvironmentId.make("env-gw");
    const desktopId = EnvironmentId.make("env-desktop");
    const s1Id = EnvironmentId.make("env-s1");
    const roId = EnvironmentId.make("env-ro");
    const offId = EnvironmentId.make("env-off");

    const replicas = selectDefaultSessionReplicas({
      selfEnvironmentId: selfId,
      preferredNodes: [gwId, desktopId],
      replicaCount: 2,
      candidates: [
        { environmentId: selfId, online: true, fullAccess: true, priority: 100 },
        { environmentId: s1Id, online: true, fullAccess: true, priority: 90 },
        { environmentId: desktopId, online: true, fullAccess: true, priority: 80 },
        { environmentId: gwId, online: true, fullAccess: true, priority: 70 },
        { environmentId: roId, online: true, fullAccess: false, priority: 99 },
        { environmentId: offId, online: false, fullAccess: true, priority: 99 },
      ],
    });
    expect(replicas).toEqual([desktopId, gwId]);
  });

  it("merges global systemPrompt and sealed Codex credentials deterministically via Lamport clock", () => {
    const gwId = EnvironmentId.make("env-gw");
    const desktopId = EnvironmentId.make("env-desktop");
    const v1: ClusterServiceConfigSnapshot = {
      version: 1,
      clusterId: "cluster-home",
      clock: { rev: 1, nodeId: gwId },
      globalSystemPrompt: "Always respond concisely in Chinese.",
      defaultReplicaCount: 2,
      preferredReplicaNodes: [gwId, desktopId],
      modelPreferencesJson: null,
      sealedCodexEnvelopes: { [gwId]: "t3mesh-jwe:gw-cipher" },
    };
    const v2: ClusterServiceConfigSnapshot = {
      ...v1,
      clock: { rev: 2, nodeId: desktopId },
      globalSystemPrompt: "Prefer TypeScript strict mode and concise Chinese replies.",
      sealedCodexEnvelopes: {
        [gwId]: "t3mesh-jwe:gw-cipher",
        [desktopId]: "t3mesh-jwe:desktop-cipher",
      },
    };
    const r1 = mergeClusterServiceConfig(null, v1);
    expect(r1.updated).toBe(true);
    const r2 = mergeClusterServiceConfig(r1.next, v2);
    expect(r2.updated).toBe(true);
    expect(r2.next.globalSystemPrompt).toContain("TypeScript strict mode");
    // Older revision is ignored
    const r3 = mergeClusterServiceConfig(r2.next, v1);
    expect(r3.updated).toBe(false);
    expect(r3.next.clock.rev).toBe(2);
  });
});
