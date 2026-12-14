import { EnvironmentId, ProjectId, ThreadId, type ScopedThreadRef } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import { AsyncResult, Atom, AtomRegistry } from "effect/reactivity";
import { expect, it, vi } from "vite-plus/test";

const state = vi.hoisted(() => ({ reply: null as unknown }));
vi.mock(import("./threads"), async () => {
  const { Atom } = await import("effect/reactivity");
  return {
    environmentThreadDetails: {} as never,
    environmentThreadShells: {
      threadShellAtom: () => Atom.make(null),
      threadRefsAtom: Atom.make([{ environmentId: "remote", threadId: "older-thread" }]),
    } as never,
  };
});
vi.mock(import("./orchestration"), () => ({
  orchestrationEnvironment: { threadLinkMetadata: () => state.reply } as never,
}));
vi.mock(import("./atom-registry"), () => ({ appAtomRegistry: {} as never }));
vi.mock(import("./projects"), () => ({ environmentProjects: {} as never }));
vi.mock(import("./server"), () => ({
  environmentServerConfigsAtom: {} as never,
  serverEnvironment: {} as never,
}));
vi.mock(import("./assets"), () => ({ projectFaviconUrlAtom: (() => null) as never }));
vi.mock(import("../native/ProjectChipIconImages"), () => ({
  projectGlyphImageAtom: (() => null) as never,
  projectGlyphKey: (() => "") as never,
}));
vi.mock(import("./mesh"), async () => {
  const { Atom } = await import("effect/reactivity");
  const { EMPTY_MESH_THREAD_ALIAS_RESOLUTION } = await import("./meshThreadAliases");
  return {
    meshThreadAliasResolutionAtom: Atom.make(EMPTY_MESH_THREAD_ALIAS_RESOLUTION),
    setMeshThreadAliasOverride: () => {},
  } as never;
});

import {
  createClusterThreadAliasIndexFromSnapshot,
  isAmbiguousV1ThreadLink,
  resolveThreadLink,
} from "./entities";
import { createMeshThreadAliasResolutionFromSnapshot } from "./meshThreadAliases";

function setup() {
  const reply = Atom.make<
    AsyncResult.AsyncResult<Record<string, { title: string; projectId: ProjectId | null }>, string>
  >(AsyncResult.initial());
  state.reply = reply;
  return { registry: AtomRegistry.make(), reply };
}

it("uses confirmed matches instead of provisional titles when resolving legacy links", () => {
  const { registry, reply } = setup();
  using _registry = { [Symbol.dispose]: () => registry.dispose() };
  const local: ScopedThreadRef = {
    environmentId: EnvironmentId.make("local"),
    threadId: ThreadId.make("older-thread"),
  };
  const remote: ScopedThreadRef = { ...local, environmentId: EnvironmentId.make("remote") };
  const link = { environmentId: null, threadId: local.threadId };
  const resolve = () => resolveThreadLink(registry.get.bind(registry), link, local.environmentId);
  const release = registry.mount(reply);
  try {
    expect(resolve()).toEqual(remote);
    registry.set(reply, AsyncResult.failure(Cause.fail("offline")));
    expect(resolve()).toEqual(remote);
    expect(resolveThreadLink(registry.get.bind(registry), local, remote.environmentId)).toEqual(
      local,
    );
    registry.set(
      reply,
      AsyncResult.success({
        [local.threadId]: { title: "Thread", projectId: ProjectId.make("project") },
      }),
    );
    expect(resolve()).toEqual(local);
    registry.set(reply, AsyncResult.success({}));
    expect(resolve()).toEqual(remote);
  } finally {
    release();
  }
});

it("resolves MeshViewSnapshot threadAliases without mis-jumping on ambiguous v1 links", () => {
  const { registry } = setup();
  using _registry = { [Symbol.dispose]: () => registry.dispose() };
  const aliasIndex = createClusterThreadAliasIndexFromSnapshot({
    threadAliases: [
      {
        clusterId: "cluster-alpha",
        logicalThreadId: ThreadId.make("logical-1"),
        legacyRefs: [
          { environmentId: EnvironmentId.make("env-laptop"), threadId: ThreadId.make("shared-id") },
          { environmentId: EnvironmentId.make("env-s1"), threadId: ThreadId.make("shared-id") },
        ],
      },
      {
        clusterId: "cluster-alpha",
        logicalThreadId: ThreadId.make("logical-2"),
        legacyRefs: [
          { environmentId: EnvironmentId.make("env-s1"), threadId: ThreadId.make("ambig-id") },
        ],
      },
      {
        clusterId: "cluster-alpha",
        logicalThreadId: ThreadId.make("logical-3"),
        legacyRefs: [
          { environmentId: EnvironmentId.make("env-s2"), threadId: ThreadId.make("ambig-id") },
        ],
      },
    ],
  });
  expect(aliasIndex).not.toBeNull();
  const read = registry.get.bind(registry);
  const canonical1: ScopedThreadRef = {
    environmentId: EnvironmentId.make("cluster-alpha"),
    threadId: ThreadId.make("logical-1"),
  };

  expect(
    resolveThreadLink(
      read,
      { environmentId: EnvironmentId.make("env-laptop"), threadId: ThreadId.make("shared-id") },
      EnvironmentId.make("cluster-alpha"),
      aliasIndex,
    ),
  ).toEqual(canonical1);

  expect(
    resolveThreadLink(
      read,
      { environmentId: null, threadId: ThreadId.make("shared-id") },
      EnvironmentId.make("env-other"),
      aliasIndex,
    ),
  ).toEqual(canonical1);

  expect(
    resolveThreadLink(
      read,
      { environmentId: null, threadId: ThreadId.make("ambig-id") },
      EnvironmentId.make("env-other"),
      aliasIndex,
    ),
  ).toBeNull();

  const unknownOrigin: ScopedThreadRef = {
    environmentId: EnvironmentId.make("env-unknown"),
    threadId: ThreadId.make("shared-id"),
  };
  expect(
    resolveThreadLink(read, unknownOrigin, EnvironmentId.make("cluster-alpha"), aliasIndex),
  ).toEqual(unknownOrigin);
});

it("guards conflicting legacy refs and detects ambiguous v1 links with writerRef resolution", () => {
  const { registry } = setup();
  using _registry = { [Symbol.dispose]: () => registry.dispose() };
  const resolution = createMeshThreadAliasResolutionFromSnapshot({
    threadAliases: [
      {
        clusterId: "cluster-alpha",
        logicalThreadId: ThreadId.make("logical-1"),
        legacyRefs: [
          { environmentId: EnvironmentId.make("env-a"), threadId: ThreadId.make("conflict") },
          { environmentId: EnvironmentId.make("env-a"), threadId: ThreadId.make("dup") },
        ],
        writerRef: {
          environmentId: EnvironmentId.make("env-b"),
          threadId: ThreadId.make("writer-1"),
        },
      },
      {
        clusterId: "cluster-alpha",
        logicalThreadId: ThreadId.make("logical-2"),
        legacyRefs: [
          { environmentId: EnvironmentId.make("env-a"), threadId: ThreadId.make("conflict") },
          { environmentId: EnvironmentId.make("env-c"), threadId: ThreadId.make("dup") },
        ],
        writerRef: {
          environmentId: EnvironmentId.make("env-c"),
          threadId: ThreadId.make("dup"),
        },
      },
    ],
  });
  const read = registry.get.bind(registry);

  expect(
    resolveThreadLink(
      read,
      { environmentId: EnvironmentId.make("env-a"), threadId: ThreadId.make("conflict") },
      EnvironmentId.make("cluster-alpha"),
      resolution,
    ),
  ).toBeNull();
  expect(
    isAmbiguousV1ThreadLink(
      read,
      { environmentId: null, threadId: ThreadId.make("dup") },
      resolution,
    ),
  ).toBe(true);
});
