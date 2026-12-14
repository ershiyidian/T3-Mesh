import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId, ThreadId, type OrchestrationV2ShellSnapshot } from "@t3tools/contracts";
import { deriveLegacyLogicalThreadId } from "./MeshHomeQaArchive.ts";
import { diffMeshShellSnapshots, mergeMeshShellSnapshots } from "./MeshShellAggregator.ts";

const emptySnapshot = (snapshotSequence: number) =>
  ({
    schemaVersion: 1,
    snapshotSequence,
    projects: [],
    threads: [],
    archivedThreads: [],
  }) as OrchestrationV2ShellSnapshot;

const snapshotWithThreads = (
  snapshotSequence: number,
  threadIds: ReadonlyArray<ThreadId>,
): OrchestrationV2ShellSnapshot =>
  ({
    schemaVersion: 1,
    snapshotSequence,
    projects: [],
    threads: threadIds.map((id) => ({ id })),
    archivedThreads: [],
  }) as unknown as OrchestrationV2ShellSnapshot;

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

  it("maps handed-off threads to the active writer across hops while preserving origin and updating revision", () => {
    const envA = EnvironmentId.make("env-a");
    const envB = EnvironmentId.make("env-b");
    const envC = EnvironmentId.make("env-c");
    const threadId = ThreadId.make("thread-1");
    const clusterId = "cluster-1";
    const originLogicalId = deriveLegacyLogicalThreadId(envA, threadId);

    const preYield = mergeMeshShellSnapshots(
      [{ environmentId: envA, snapshot: snapshotWithThreads(5, [threadId]) }],
      100,
      [],
      [],
      clusterId,
      [
        {
          logicalThreadId: originLogicalId,
          legacyRefs: [{ environmentId: envA, threadId }],
          writerRef: { environmentId: envA, threadId },
          writerGeneration: 1,
          conflicted: false,
        },
      ],
    );
    expect(preYield.threadAliases).toEqual([
      {
        clusterId,
        logicalThreadId: originLogicalId,
        legacyRefs: [{ environmentId: envA, threadId }],
        writerRef: { environmentId: envA, threadId },
      },
    ]);

    const postHop2 = mergeMeshShellSnapshots(
      [
        { environmentId: envA, snapshot: snapshotWithThreads(5, [threadId]) },
        { environmentId: envC, snapshot: snapshotWithThreads(9, [threadId]) },
      ],
      200,
      [envB],
      [],
      clusterId,
      [
        {
          logicalThreadId: originLogicalId,
          legacyRefs: [
            { environmentId: envC, threadId },
            { environmentId: envA, threadId },
            { environmentId: envB, threadId },
          ],
          writerRef: { environmentId: envC, threadId },
          writerGeneration: 2,
          conflicted: false,
        },
      ],
    );
    expect(postHop2.threadAliases).toEqual([
      {
        clusterId,
        logicalThreadId: originLogicalId,
        legacyRefs: [
          { environmentId: envA, threadId },
          { environmentId: envB, threadId },
          { environmentId: envC, threadId },
        ],
        writerRef: { environmentId: envC, threadId },
      },
    ]);

    const sameNodesDifferentWriter = mergeMeshShellSnapshots(
      [
        { environmentId: envA, snapshot: snapshotWithThreads(5, [threadId]) },
        { environmentId: envC, snapshot: snapshotWithThreads(9, [threadId]) },
      ],
      200,
      [envB],
      [],
      clusterId,
      [
        {
          logicalThreadId: originLogicalId,
          legacyRefs: [
            { environmentId: envA, threadId },
            { environmentId: envB, threadId },
            { environmentId: envC, threadId },
          ],
          writerRef: { environmentId: envB, threadId },
          writerGeneration: 1,
          conflicted: false,
        },
      ],
    );
    expect(postHop2.revision).not.toBe(sameNodesDifferentWriter.revision);
  });

  it("forbids misrouting on known writer or legacyRef conflicts", () => {
    const envA = EnvironmentId.make("env-a");
    const envB = EnvironmentId.make("env-b");
    const envC = EnvironmentId.make("env-c");
    const threadId = ThreadId.make("thread-shared");
    const clusterId = "cluster-1";
    const logicalA = deriveLegacyLogicalThreadId(envA, threadId);
    const logicalC = deriveLegacyLogicalThreadId(envC, threadId);

    const conflictedView = mergeMeshShellSnapshots(
      [
        { environmentId: envA, snapshot: snapshotWithThreads(5, [threadId]) },
        { environmentId: envB, snapshot: snapshotWithThreads(6, [threadId]) },
        { environmentId: envC, snapshot: snapshotWithThreads(7, [threadId]) },
      ],
      300,
      [],
      [],
      clusterId,
      [
        {
          logicalThreadId: logicalA,
          legacyRefs: [
            { environmentId: envA, threadId },
            { environmentId: envB, threadId },
          ],
          writerRef: { environmentId: envB, threadId },
          writerGeneration: 1,
          conflicted: false,
        },
        {
          logicalThreadId: logicalC,
          legacyRefs: [
            { environmentId: envC, threadId },
            { environmentId: envB, threadId },
          ],
          writerRef: { environmentId: envB, threadId },
          writerGeneration: 1,
          conflicted: false,
        },
      ],
    );

    expect(conflictedView.threadAliases).toEqual([
      {
        clusterId,
        logicalThreadId: logicalA,
        legacyRefs: [
          { environmentId: envA, threadId },
          { environmentId: envB, threadId },
        ],
      },
      {
        clusterId,
        logicalThreadId: logicalC,
        legacyRefs: [
          { environmentId: envB, threadId },
          { environmentId: envC, threadId },
        ],
      },
    ]);

    const explicitConflictView = mergeMeshShellSnapshots(
      [
        { environmentId: envA, snapshot: snapshotWithThreads(5, [threadId]) },
        { environmentId: envB, snapshot: snapshotWithThreads(6, [threadId]) },
      ],
      310,
      [],
      [],
      clusterId,
      [
        {
          logicalThreadId: logicalA,
          legacyRefs: [
            { environmentId: envA, threadId },
            { environmentId: envB, threadId },
          ],
          writerRef: { environmentId: envB, threadId },
          writerGeneration: 2,
          conflicted: true,
        },
      ],
    );

    expect(explicitConflictView.threadAliases).toEqual([
      {
        clusterId,
        logicalThreadId: logicalA,
        legacyRefs: [
          { environmentId: envA, threadId },
          { environmentId: envB, threadId },
        ],
      },
    ]);
  });
});
