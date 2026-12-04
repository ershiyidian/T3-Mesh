import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId, type OrchestrationV2ShellSnapshot } from "@t3tools/contracts";
import { diffMeshShellSnapshots, mergeMeshShellSnapshots } from "./MeshShellAggregator.ts";

const emptySnapshot = (snapshotSequence: number) =>
  ({
    schemaVersion: 1,
    snapshotSequence,
    projects: [],
    threads: [],
    archivedThreads: [],
  }) as OrchestrationV2ShellSnapshot;

describe("MeshShellAggregator", () => {
  it("retains owner identity and each source's authoritative sequence", () => {
    const local = EnvironmentId.make("env-local");
    const remote = EnvironmentId.make("env-remote");
    const view = mergeMeshShellSnapshots(
      [
        { environmentId: remote, snapshot: emptySnapshot(18) },
        { environmentId: local, snapshot: emptySnapshot(7) },
      ],
      100,
      [EnvironmentId.make("env-offline")],
    );

    expect(
      view.nodes.map(({ environmentId, snapshotSequence }) => [environmentId, snapshotSequence]),
    ).toEqual([
      [local, 7],
      [remote, 18],
    ]);
    expect(view.unavailableEnvironments).toEqual([EnvironmentId.make("env-offline")]);
  });

  it("keeps replicated shell data visible for unavailable owners while preserving offline status", () => {
    const cachedOwner = EnvironmentId.make("env-offline");
    const liveOwner = EnvironmentId.make("env-live");
    const view = mergeMeshShellSnapshots(
      [{ environmentId: liveOwner, snapshot: emptySnapshot(8) }],
      100,
      [cachedOwner],
      [{ environmentId: cachedOwner, snapshot: emptySnapshot(17) }],
    );

    expect(
      view.nodes.map(({ environmentId, snapshotSequence }) => [environmentId, snapshotSequence]),
    ).toEqual([
      [liveOwner, 8],
      [cachedOwner, 17],
    ]);
    expect(view.unavailableEnvironments).toEqual([cachedOwner]);
  });

  it("rejects conflicting snapshots from one owner and reports owner-level deltas", () => {
    const owner = EnvironmentId.make("env-owner");
    expect(() =>
      mergeMeshShellSnapshots(
        [
          { environmentId: owner, snapshot: emptySnapshot(4) },
          { environmentId: owner, snapshot: emptySnapshot(5) },
        ],
        100,
      ),
    ).toThrow(/Conflicting shell snapshots/);

    const first = mergeMeshShellSnapshots(
      [{ environmentId: owner, snapshot: emptySnapshot(4) }],
      100,
    );
    const second = mergeMeshShellSnapshots(
      [{ environmentId: owner, snapshot: emptySnapshot(5) }],
      110,
    );
    const delta = diffMeshShellSnapshots(first, second);
    expect(delta).toMatchObject({
      baseRevision: first.revision,
      revision: second.revision,
      removedEnvironments: [],
      unavailableEnvironments: [],
    });
    expect(first.revision).not.toBe(second.revision);
  });

  it("produces distinct revisions when sequence sums collide and propagates unavailableEnvironments in deltas", () => {
    const envA = EnvironmentId.make("env-a");
    const envB = EnvironmentId.make("env-b");
    const envC = EnvironmentId.make("env-c");

    const bothOnline = mergeMeshShellSnapshots(
      [
        { environmentId: envA, snapshot: emptySnapshot(5) },
        { environmentId: envB, snapshot: emptySnapshot(5) },
      ],
      100,
    );
    const bOfflineSameSum = mergeMeshShellSnapshots(
      [{ environmentId: envA, snapshot: emptySnapshot(10) }],
      110,
      [envB],
    );
    expect(bothOnline.revision).not.toBe(bOfflineSameSum.revision);
    const offlineDelta = diffMeshShellSnapshots(bothOnline, bOfflineSameSum);
    expect(offlineDelta.removedEnvironments).toEqual([envB]);
    expect(offlineDelta.unavailableEnvironments).toEqual([envB]);

    // Unavailable-only change (node sequences unchanged) still changes revision and appears in delta.
    const moreUnavailable = mergeMeshShellSnapshots(
      [{ environmentId: envA, snapshot: emptySnapshot(10) }],
      120,
      [envB, envC],
    );
    expect(moreUnavailable.revision).not.toBe(bOfflineSameSum.revision);
    const unavailableOnlyDelta = diffMeshShellSnapshots(bOfflineSameSum, moreUnavailable);
    expect(unavailableOnlyDelta.upsertedNodes).toEqual([]);
    expect(unavailableOnlyDelta.removedEnvironments).toEqual([]);
    expect(unavailableOnlyDelta.unavailableEnvironments).toEqual([envB, envC]);
  });
});
