import { describe, expect, it } from "vite-plus/test";
import {
  EnvironmentId,
  IsoDateTime,
  ProviderDriverKind,
  ProviderInstanceId,
  type MeshNodeDescriptor,
  type MeshProviderRoute,
  type ServerProvider,
} from "@t3tools/contracts";

import { mergeMeshProviderRoutesIntoServerProviders, sortMeshNodes } from "./meshNodes.ts";

describe("meshNodes helpers", () => {
  it("sorts online server nodes before mobile-edge and offline nodes", () => {
    const nodes: MeshNodeDescriptor[] = [
      {
        nodeId: "mobile:pad",
        kind: "mobile-edge",
        deviceId: "pad",
        label: "xiaomi-pad-6s-pro",
        presence: "online",
        capabilities: [],
        grantedScopes: [],
        lastSeenAt: 100,
        leaseExpiresAt: 200,
      },
      {
        nodeId: "server:offline",
        kind: "server",
        environmentId: EnvironmentId.make("env-offline"),
        label: "alpha-offline",
        presence: "offline",
        capabilities: [],
        grantedScopes: [],
        lastSeenAt: 50,
        leaseExpiresAt: 60,
      },
      {
        nodeId: "server:laptop",
        kind: "server",
        environmentId: EnvironmentId.make("env-laptop"),
        label: "laptop",
        presence: "online",
        capabilities: [],
        grantedScopes: [],
        lastSeenAt: 100,
        leaseExpiresAt: 200,
      },
    ];

    expect(sortMeshNodes(nodes).map((n) => n.nodeId)).toEqual([
      "server:laptop",
      "mobile:pad",
      "server:offline",
    ]);
  });

  it("merges ready remote Codex MeshProviderRoute when local node lacks Codex", () => {
    const localProviders: ServerProvider[] = [
      {
        instanceId: ProviderInstanceId.make("codex"),
        driver: ProviderDriverKind.make("codex"),
        enabled: true,
        installed: false,
        version: null,
        status: "disabled",
        auth: { status: "unauthenticated" },
        checkedAt: IsoDateTime.make("2026-12-01T00:00:00.000Z"),
        models: [],
        slashCommands: [],
        skills: [],
      },
    ];
    const routes: MeshProviderRoute[] = [
      {
        executionNodeId: "server:env-laptop",
        providerInstanceId: ProviderInstanceId.make("codex"),
        provider: ProviderDriverKind.make("codex"),
        installed: true,
        authenticated: "yes",
        status: "ready",
        models: [
          {
            slug: "gpt-5.4",
            name: "GPT-5.4",
            isCustom: false,
            capabilities: {},
          },
        ],
        reachableProjects: [],
        observedAt: Date.parse("2026-12-01T01:00:00.000Z"),
      },
    ];

    const merged = mergeMeshProviderRoutesIntoServerProviders(localProviders, routes);
    expect(merged).toHaveLength(1);
    expect(merged[0]?.installed).toBe(true);
    expect(merged[0]?.status).toBe("ready");
    expect(merged[0]?.auth.status).toBe("authenticated");
    expect(merged[0]?.models.map((m) => m.slug)).toEqual(["gpt-5.4"]);
  });
});
