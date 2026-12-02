import { describe, expect, it, vi } from "@effect/vitest";
import {
  EnvironmentId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  type MeshProviderRoute,
} from "@t3tools/contracts";
import { MeshProviderWorker, selectMeshProviderRoute } from "./MeshProviderWorker.ts";

const project = {
  environmentId: EnvironmentId.make("env-owner"),
  projectId: ProjectId.make("project-1"),
};

const route = (executionNodeId: string): MeshProviderRoute => ({
  executionNodeId,
  providerInstanceId: ProviderInstanceId.make("codex"),
  provider: ProviderDriverKind.make("codex"),
  installed: true,
  authenticated: "yes",
  status: "ready",
  models: [],
  reachableProjects: [project],
  observedAt: 10,
});

describe("MeshProviderWorker", () => {
  it("selects only ready, authenticated workers that can reach the owner project", () => {
    const selected = selectMeshProviderRoute({
      routes: [
        { ...route("server:env-a"), authenticated: "no" },
        { ...route("server:env-b"), reachableProjects: [] },
        route("server:env-c"),
      ],
      project,
    });
    expect(selected?.executionNodeId).toBe("server:env-c");
  });

  it("executes once under a lease and exposes cancellation and worker-loss errors", async () => {
    const execute = vi.fn(async () => "completed");
    const cancel = vi.fn(async () => undefined);
    const worker = new MeshProviderWorker(EnvironmentId.make("env-worker"), { execute, cancel });
    const selected = route("server:env-worker");
    const lease = worker.acquire({
      ownerEnvironmentId: project.environmentId,
      route: selected,
      projectId: project.projectId,
      nowMs: 1_000,
    });

    await expect(
      worker.execute({ lease, operation: "provider.start", payload: {} }, 1_001),
    ).resolves.toBe("completed");
    await expect(
      worker.execute({ lease, operation: "provider.start", payload: {} }, 1_002),
    ).rejects.toMatchObject({ reason: "route_lost" });

    const cancellable = worker.acquire({
      ownerEnvironmentId: project.environmentId,
      route: selected,
      projectId: project.projectId,
      nowMs: 2_000,
    });
    await worker.cancel(cancellable, 2_001);
    expect(cancel).toHaveBeenCalledWith(cancellable.leaseId);

    execute.mockRejectedValueOnce(new Error("connection reset"));
    const lost = worker.acquire({
      ownerEnvironmentId: project.environmentId,
      route: selected,
      projectId: project.projectId,
      nowMs: 3_000,
    });
    await expect(
      worker.execute({ lease: lost, operation: "provider.start", payload: {} }, 3_001),
    ).rejects.toMatchObject({ reason: "route_lost" });
  });

  it("streams execution events and releases its lease when the stream ends", async () => {
    const executeStream = vi.fn(async function* () {
      yield { type: "delta", text: "part 1" };
      yield { type: "delta", text: "part 2" };
    });
    const worker = new MeshProviderWorker(EnvironmentId.make("env-worker"), {
      execute: async () => undefined,
      executeStream,
      cancel: async () => undefined,
    });
    const lease = worker.acquire({
      ownerEnvironmentId: project.environmentId,
      route: route("server:env-worker"),
      projectId: project.projectId,
      nowMs: 10,
    });

    const events = [];
    for await (const event of worker.executeStream(
      { lease, operation: "provider.start", payload: {} },
      11,
    )) events.push(event);

    expect(events).toEqual([
      { type: "delta", text: "part 1" },
      { type: "delta", text: "part 2" },
    ]);
    expect(() => worker.executeStream({ lease, operation: "provider.start", payload: {} }, 12))
      .toThrow(expect.objectContaining({ reason: "route_lost" }));
  });
});
