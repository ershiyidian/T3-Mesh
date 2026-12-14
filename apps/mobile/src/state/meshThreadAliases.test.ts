import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import {
  guessThreadLinkRef,
  parseThreadLinkHref,
  resolveThreadLinkRef,
} from "@t3tools/shared/threadLinks";
import { describe, expect, it } from "vite-plus/test";

import {
  createMeshThreadAliasResolutionFromSnapshot,
  EMPTY_MESH_THREAD_ALIAS_RESOLUTION,
} from "./meshThreadAliases";

describe("meshThreadAliases", () => {
  it("keeps standalone refs unchanged when no aliases exist", () => {
    const ref = {
      environmentId: EnvironmentId.make("local-env"),
      threadId: ThreadId.make("thread-1"),
    };
    const resolution = createMeshThreadAliasResolutionFromSnapshot({
      revision: 1,
      nodes: [],
      unavailableEnvironments: [],
      projects: [],
      threads: [],
    });

    expect(resolution).toBe(EMPTY_MESH_THREAD_ALIAS_RESOLUTION);
    expect(resolution.resolveAlias(ref)).toBeNull();
    expect(resolution.resolveWriterRef(ref)).toEqual(ref);
    expect(resolution.resolveCanonicalRef(ref)).toEqual(ref);
    expect(resolution.knownLinkRefs).toEqual([]);
  });

  it("reverse-resolves canonical and legacy refs to the active writerRef across handoff", () => {
    const legacyRef = {
      environmentId: EnvironmentId.make("env-a"),
      threadId: ThreadId.make("thread-1"),
    };
    const writerRef = {
      environmentId: EnvironmentId.make("env-b"),
      threadId: ThreadId.make("thread-2"),
    };
    const canonicalRef = {
      environmentId: EnvironmentId.make("cluster-1"),
      threadId: ThreadId.make("legacy:5:env-a:thread-1"),
    };

    const moved = createMeshThreadAliasResolutionFromSnapshot({
      threadAliases: [
        {
          clusterId: "cluster-1",
          logicalThreadId: canonicalRef.threadId,
          legacyRefs: [legacyRef, writerRef],
          writerRef,
        },
      ],
    });

    expect(moved.resolveWriterRef(canonicalRef)).toEqual(writerRef);
    expect(moved.resolveWriterRef(legacyRef)).toEqual(writerRef);
    expect(moved.resolveWriterRef(writerRef)).toEqual(writerRef);
    expect(moved.resolveAlias(legacyRef)).toEqual(canonicalRef);
    expect(moved.resolveAlias(writerRef)).toEqual(canonicalRef);

    const missingWriter = createMeshThreadAliasResolutionFromSnapshot({
      threadAliases: [
        {
          clusterId: "cluster-1",
          logicalThreadId: canonicalRef.threadId,
          legacyRefs: [legacyRef, writerRef],
        },
      ],
    });
    expect(missingWriter.resolveWriterRef(canonicalRef)).toBeNull();
    expect(missingWriter.resolveWriterRef(legacyRef)).toBeNull();
  });

  it("disambiguates dual-origin v2 links and refuses ambiguous v1 and conflicting aliases", () => {
    const resolution = createMeshThreadAliasResolutionFromSnapshot({
      threadAliases: [
        {
          clusterId: "cluster-1",
          logicalThreadId: ThreadId.make("logical-a"),
          legacyRefs: [
            { environmentId: EnvironmentId.make("env-a"), threadId: ThreadId.make("same-id") },
            { environmentId: EnvironmentId.make("env-a"), threadId: ThreadId.make("conflict-id") },
          ],
          writerRef: {
            environmentId: EnvironmentId.make("env-a"),
            threadId: ThreadId.make("same-id"),
          },
        },
        {
          clusterId: "cluster-1",
          logicalThreadId: ThreadId.make("logical-b"),
          legacyRefs: [
            { environmentId: EnvironmentId.make("env-b"), threadId: ThreadId.make("same-id") },
            { environmentId: EnvironmentId.make("env-a"), threadId: ThreadId.make("conflict-id") },
          ],
          writerRef: {
            environmentId: EnvironmentId.make("env-b"),
            threadId: ThreadId.make("same-id"),
          },
        },
      ],
    });

    const v2A = parseThreadLinkHref("t3-thread://v2/env-a/same-id")!;
    const v2B = parseThreadLinkHref("t3-thread://v2/env-b/same-id")!;
    const v1 = parseThreadLinkHref("t3-thread://v1/same-id")!;

    expect(
      resolveThreadLinkRef(v2A, {
        knownRefs: resolution.knownLinkRefs,
        resolveAlias: resolution.resolveAlias,
      }),
    ).toEqual({
      environmentId: EnvironmentId.make("cluster-1"),
      threadId: ThreadId.make("logical-a"),
    });
    expect(
      resolveThreadLinkRef(v2B, {
        knownRefs: resolution.knownLinkRefs,
        resolveAlias: resolution.resolveAlias,
      }),
    ).toEqual({
      environmentId: EnvironmentId.make("cluster-1"),
      threadId: ThreadId.make("logical-b"),
    });
    expect(guessThreadLinkRef(v1, resolution.knownLinkRefs, resolution.resolveAlias)).toBeNull();
    expect(
      resolution.resolveAlias({
        environmentId: EnvironmentId.make("env-a"),
        threadId: ThreadId.make("conflict-id"),
      }),
    ).toBeNull();
    expect(
      resolution.resolveWriterRef({
        environmentId: EnvironmentId.make("env-a"),
        threadId: ThreadId.make("conflict-id"),
      }),
    ).toBeNull();
    expect(
      resolution.resolveWriterRef({
        environmentId: EnvironmentId.make("cluster-1"),
        threadId: ThreadId.make("unknown-logical"),
      }),
    ).toBeNull();
  });
});
