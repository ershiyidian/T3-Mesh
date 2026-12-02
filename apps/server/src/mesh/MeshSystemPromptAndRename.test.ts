import { EnvironmentId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";
import {
  buildCodexAdditionalContext,
  CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES,
  composeUserSystemPrompt,
} from "../provider/CodexDeveloperInstructions.ts";
import { ClusterRoster } from "./ClusterRoster.ts";
import { generateClusterRootCa } from "./ClusterTrust.ts";
import { renameEnvironmentNode } from "./MeshEnvironmentRename.ts";

describe("System Prompt Layering & Cross-Node Rename (Step 5)", () => {
  it("composes global + project system prompts and chunks Codex additionalContext under 4000 bytes", () => {
    const combined = composeUserSystemPrompt({
      globalSystemPrompt: "Always answer in concise Chinese.",
      projectSystemPrompt: "Follow Effect-TS Schema conventions.",
    });
    expect(combined).toContain("# Global System Instructions");
    expect(combined).toContain("# Project System Instructions");

    const hugePrompt = "Rule: never skip tests or simplify architecture. ".repeat(150);
    const ctx = buildCodexAdditionalContext(
      { model: "gpt-6-luna" },
      { browser: false, device: false },
      { globalSystemPrompt: hugePrompt, projectSystemPrompt: "Project rule." },
    );
    const promptEntries = Object.entries(ctx).filter(([k]) => k.startsWith("t3_user_system_prompt_"));
    expect(promptEntries.length).toBeGreaterThan(1);
    const enc = new TextEncoder();
    for (const [, entry] of promptEntries) {
      expect(enc.encode(entry.value).length).toBeLessThanOrEqual(
        CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES,
      );
    }
  });

  it("renames online peers with Lamport clock sync and falls back to offline localAlias", async () => {
    const ca = generateClusterRootCa("cluster-home");
    const roster = new ClusterRoster(ca.clusterId, ca.publicKeyPem);
    const desktopId = EnvironmentId.make("env-desktop");
    const g20Id = EnvironmentId.make("env-g20");

    roster.mergeBeacon({
      version: 1,
      clusterId: ca.clusterId,
      environmentId: g20Id,
      clusterEpoch: 1,
      certFingerprint: "fp-g20",
      displayName: "login-EG840G-G20",
      nameClock: { rev: 1, nodeId: g20Id },
      bundleVersion: "0.2.0-mesh.1",
      endpoints: ["http://10.144.144.2:58182"],
      capabilities: { hasNativeCodex: true, canRelay: false, easytierMode: "no_tun" },
      catalogDigest: "c1",
      seenAt: 1000,
    });

    const savedAliases = new Map<string, string>();
    let remoteOnline = true;
    const deps = {
      selfEnvironmentId: desktopId,
      roster,
      persistLocalDisplayName: async () => {},
      persistPeerAlias: async (id: EnvironmentId, alias: string) => {
        savedAliases.set(id, alias);
      },
      sendRemoteRename: async () => remoteOnline,
    };

    const rOnline = await renameEnvironmentNode(deps, {
      environmentId: g20Id,
      displayName: "S2-???",
    });
    expect(rOnline.mode).toBe("remote-synced");
    expect(rOnline.nameClock.rev).toBe(2);
    expect(roster.effectiveDisplayName(g20Id)).toBe("S2-???");

    remoteOnline = false;
    const rOffline = await renameEnvironmentNode(deps, {
      environmentId: g20Id,
      displayName: "S2-????",
    });
    expect(rOffline.mode).toBe("offline-alias");
    expect(roster.effectiveDisplayName(g20Id)).toBe("S2-????");
    expect(savedAliases.get(g20Id)).toBe("S2-????");
  });
});
