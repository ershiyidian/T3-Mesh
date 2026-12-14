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
  resolveThreadAppPath,
  serializeMeshThreadAliasesJson,
} from "./meshThreadAliases";

describe("meshThreadAliases", () => {
  it("leaves standalone refs and paths unchanged when no aliases exist", () => {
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
    expect(resolution.resolveCanonicalRef(ref)).toEqual(ref);
    expect(resolution.knownLinkRefs).toEqual([]);
    expect(resolveThreadAppPath("/local-env/thread-1?prompt=hi", resolution)).toBe(
      "/local-env/thread-1?prompt=hi",
    );
  });

  it("resolves flat mesh view threadAliases across offline origin and writer handoff", () => {
    const resolution = createMeshThreadAliasResolutionFromSnapshot({
      revision: 3,
      nodes: [],
      unavailableEnvironments: [EnvironmentId.make("env-a")],
      threadAliases: [
        {
          clusterId: "cluster-1",
          logicalThreadId: "legacy:5:env-a:thread-1",
          originEnvironmentId: "env-a",
          threadId: "thread-1",
        },
      ],
    });

    const legacyRef = {
      environmentId: EnvironmentId.make("env-a"),
      threadId: ThreadId.make("thread-1"),
    };
    const canonicalRef = {
      environmentId: EnvironmentId.make("cluster-1"),
      threadId: ThreadId.make("legacy:5:env-a:thread-1"),
    };

    const writerRef = {
      environmentId: EnvironmentId.make("env-b"),
      threadId: ThreadId.make("new"),
    };
    const alias = {
      ...canonicalRef,
      clusterId: canonicalRef.environmentId,
      logicalThreadId: canonicalRef.threadId,
      legacyRefs: [legacyRef, writerRef],
    };
    const moved = createMeshThreadAliasResolutionFromSnapshot({
      threadAliases: [{ ...alias, writerRef }],
    });
    expect(moved.resolveWriterRef(canonicalRef)).toEqual(writerRef);
    expect(moved.resolveWriterRef(legacyRef)).toEqual(writerRef);
    expect(
      createMeshThreadAliasResolutionFromSnapshot({ threadAliases: [alias] }).resolveWriterRef(
        canonicalRef,
      ),
    ).toBeNull();
    expect(resolution.resolveAlias(legacyRef)).toEqual(canonicalRef);
    expect(resolution.resolveCanonicalRef(legacyRef)).toEqual(canonicalRef);
    expect(resolution.resolveAlias(canonicalRef)).toEqual(canonicalRef);
    expect(resolveThreadAppPath("/env-a/thread-1?prompt=resume#top", resolution)).toBe(
      "/cluster-1/legacy%3A5%3Aenv-a%3Athread-1?prompt=resume#top",
    );
    expect(resolveThreadAppPath("/cluster-1/legacy%3A5%3Aenv-a%3Athread-1", resolution)).toBe(
      "/cluster-1/legacy%3A5%3Aenv-a%3Athread-1",
    );
  });

  it("disambiguates dual-origin same threadId on scoped links and refuses v1 ambiguity", () => {
    const resolution = createMeshThreadAliasResolutionFromSnapshot({
      threadAliases: [
        {
          clusterId: "cluster-1",
          logicalThreadId: "legacy:5:env-a:thread-1",
          originEnvironmentId: "env-a",
          threadId: "thread-1",
        },
        {
          clusterId: "cluster-1",
          logicalThreadId: "legacy:5:env-b:thread-1",
          originEnvironmentId: "env-b",
          threadId: "thread-1",
        },
      ],
    });

    const v2A = parseThreadLinkHref("t3-thread://v2/env-a/thread-1")!;
    const v2B = parseThreadLinkHref("t3-thread://v2/env-b/thread-1")!;
    const v2Unknown = parseThreadLinkHref("t3-thread://v2/env-c/thread-1")!;
    const v1 = parseThreadLinkHref("t3-thread://v1/thread-1")!;

    expect(
      resolveThreadLinkRef(v2A, {
        knownRefs: resolution.knownLinkRefs,
        resolveAlias: resolution.resolveAlias,
      }),
    ).toEqual({
      environmentId: EnvironmentId.make("cluster-1"),
      threadId: ThreadId.make("legacy:5:env-a:thread-1"),
    });
    expect(
      resolveThreadLinkRef(v2B, {
        knownRefs: resolution.knownLinkRefs,
        resolveAlias: resolution.resolveAlias,
      }),
    ).toEqual({
      environmentId: EnvironmentId.make("cluster-1"),
      threadId: ThreadId.make("legacy:5:env-b:thread-1"),
    });
    expect(
      resolveThreadLinkRef(v2Unknown, {
        knownRefs: resolution.knownLinkRefs,
        resolveAlias: resolution.resolveAlias,
      }),
    ).toBeNull();
    expect(guessThreadLinkRef(v1, resolution.knownLinkRefs, resolution.resolveAlias)).toBeNull();
    expect(
      resolveThreadLinkRef(v1, {
        messageEnvironmentId: EnvironmentId.make("cluster-1"),
        knownRefs: resolution.knownLinkRefs,
        resolveAlias: resolution.resolveAlias,
      }),
    ).toBeNull();
  });

  it("supports A5 ClusterThreadIdentityEntry shape and drops conflicting legacy aliases", () => {
    const resolution = createMeshThreadAliasResolutionFromSnapshot({
      threadAliases: [
        {
          clusterId: "cluster-1",
          logicalThreadId: "logical-a",
          legacyRefs: [
            { environmentId: "env-a", threadId: "shared-id" },
            { environmentId: "env-a", threadId: "unique-a" },
          ],
        },
        {
          clusterId: "cluster-1",
          logicalThreadId: "logical-b",
          legacyRefs: [{ environmentId: "env-a", threadId: "shared-id" }],
        },
        {
          clusterId: "cluster-2",
          logicalThreadId: "logical-c",
          originEnvironmentId: "env-x",
          threadId: "cross-cluster",
        },
        {
          clusterId: "cluster-1",
          logicalThreadId: "logical-d",
          originEnvironmentId: "env-x",
          threadId: "cross-cluster",
        },
      ],
    });

    expect(
      resolution.resolveAlias({
        environmentId: EnvironmentId.make("env-a"),
        threadId: ThreadId.make("unique-a"),
      }),
    ).toEqual({
      environmentId: EnvironmentId.make("cluster-1"),
      threadId: ThreadId.make("logical-a"),
    });
    expect(
      resolution.resolveAlias({
        environmentId: EnvironmentId.make("env-a"),
        threadId: ThreadId.make("shared-id"),
      }),
    ).toBeNull();
    expect(
      resolution.resolveAlias({
        environmentId: EnvironmentId.make("env-x"),
        threadId: ThreadId.make("cross-cluster"),
      }),
    ).toBeNull();
  });

  it("preserves non-thread app paths in resolveThreadAppPath", () => {
    const resolution = createMeshThreadAliasResolutionFromSnapshot({
      threadAliases: [
        {
          clusterId: "cluster-1",
          logicalThreadId: "logical-1",
          originEnvironmentId: "projects",
          threadId: "proj-1",
        },
      ],
    });

    expect(resolveThreadAppPath("/new?prompt=hello", resolution)).toBe("/new?prompt=hello");
    expect(resolveThreadAppPath("/projects/proj-1", resolution)).toBe("/projects/proj-1");
    expect(resolveThreadAppPath("/draft/draft-1", resolution)).toBe("/draft/draft-1");
  });

  it("does not treat unknown canonical cluster refs as writers during cold start", () => {
    const knownEnvironmentIds = new Set([EnvironmentId.make("env-a")]);
    const coldStart = createMeshThreadAliasResolutionFromSnapshot(null, { knownEnvironmentIds });
    const canonicalRef = {
      environmentId: EnvironmentId.make("cluster-1"),
      threadId: ThreadId.make("logical-1"),
    };
    const directRef = {
      environmentId: EnvironmentId.make("env-a"),
      threadId: ThreadId.make("thread-1"),
    };

    expect(coldStart.resolveWriterRef(canonicalRef)).toBeNull();
    expect(coldStart.resolveWriterRef(directRef)).toEqual(directRef);

    const loaded = createMeshThreadAliasResolutionFromSnapshot(
      {
        threadAliases: [
          {
            clusterId: "cluster-1",
            logicalThreadId: "logical-1",
            legacyRefs: [
              { environmentId: "env-a", threadId: "thread-1" },
              { environmentId: "env-b", threadId: "thread-2" },
            ],
            writerRef: { environmentId: "env-b", threadId: "thread-2" },
          },
        ],
      },
      { knownEnvironmentIds },
    );
    expect(loaded.resolveWriterRef(canonicalRef)).toEqual({
      environmentId: EnvironmentId.make("env-b"),
      threadId: ThreadId.make("thread-2"),
    });
  });

  it("resolves /threads/env/thread paths in resolveThreadAppPath", () => {
    const resolution = createMeshThreadAliasResolutionFromSnapshot({
      threadAliases: [
        {
          clusterId: "cluster-1",
          logicalThreadId: "legacy:5:env-a:thread-1",
          originEnvironmentId: "env-a",
          threadId: "thread-1",
        },
      ],
    });

    expect(resolveThreadAppPath("/threads/env-a/thread-1?prompt=resume#top", resolution)).toBe(
      "/cluster-1/legacy%3A5%3Aenv-a%3Athread-1?prompt=resume#top",
    );
    expect(
      resolveThreadAppPath("/threads/cluster-1/legacy%3A5%3Aenv-a%3Athread-1", resolution),
    ).toBe("/cluster-1/legacy%3A5%3Aenv-a%3Athread-1");
    expect(
      resolveThreadAppPath(
        "/threads/local-env/thread-1?prompt=hi",
        EMPTY_MESH_THREAD_ALIAS_RESOLUTION,
      ),
    ).toBe("/local-env/thread-1?prompt=hi");
    expect(resolveThreadAppPath("/threads/only-one", resolution)).toBe("/threads/only-one");
  });

  it("serializes mesh thread aliases for Android shell sync", () => {
    expect(serializeMeshThreadAliasesJson(null)).toBeNull();
    expect(serializeMeshThreadAliasesJson({ threadAliases: [] })).toBeNull();

    const json = serializeMeshThreadAliasesJson({
      threadAliases: [
        {
          clusterId: "cluster-1",
          logicalThreadId: "logical-1",
          legacyRefs: [{ environmentId: "env-a", threadId: "thread-1" }],
          writerRef: { environmentId: "env-b", threadId: "thread-2" },
        },
      ],
    });
    expect(json).not.toBeNull();
    expect(JSON.parse(json!)).toEqual({
      clusterId: "cluster-1",
      threadAliases: [
        {
          clusterId: "cluster-1",
          logicalThreadId: "logical-1",
          legacyRefs: [{ environmentId: "env-a", threadId: "thread-1" }],
        },
      ],
    });
  });
});
