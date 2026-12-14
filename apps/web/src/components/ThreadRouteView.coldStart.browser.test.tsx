import { RegistryContext } from "@effect/atom-react";
import { EnvironmentId, ThreadId, type ScopedThreadRef } from "@t3tools/contracts";
import { EMPTY_ENVIRONMENT_THREAD_STATE } from "@t3tools/client-runtime/state/threads";
import { Atom } from "effect/reactivity";
import { describe, expect, it, vi } from "vite-plus/test";

import { act, render } from "../../test/render";

const state = vi.hoisted(() => ({
  catalogEntries: new Map<EnvironmentId, unknown>([
    ["env-a" as EnvironmentId, { target: { _tag: "DirectConnectionTarget" } }],
  ]),
  location: {
    key: "loc-1",
    pathname: "/cluster-1/logical-1",
    search: "?prompt=hello",
  },
  useEnvironmentThreadCalls: [] as Array<{ environmentId: string | null; threadId: string | null }>,
  chatViewMounts: [] as Array<{ environmentId: string; threadId: string }>,
  placedPrompts: [] as Array<{ target: ScopedThreadRef; text: string }>,
  navigate: vi.fn(),
}));

const snapshotAtom = Atom.make<unknown>(null);

vi.mock(import("@tanstack/react-router"), async (original) => ({
  ...(await original()),
  Navigate: () => null,
  useNavigate: (() => state.navigate) as never,
  useLocation: ((opts?: { select?: (current: unknown) => unknown }) => {
    const loc = {
      state: { __TSR_key: state.location.key },
      href: `${state.location.pathname}${state.location.search}`,
      pathname: state.location.pathname,
      searchStr: state.location.search,
    };
    return opts?.select ? opts.select(loc) : loc;
  }) as never,
}));

vi.mock(import("./ChatView"), () => ({
  default: ({ environmentId, threadId }: { environmentId: string; threadId: string }) => {
    state.chatViewMounts.push({ environmentId, threadId });
    return null;
  },
}));

vi.mock(import("./ui/sidebar"), () => ({
  SidebarInset: ({ children }: { children?: React.ReactNode }) => <div>{children}</div>,
}));

vi.mock(import("./promptLinks/linkedPrompt"), () => ({
  placeLinkedPrompt: (target, prompt) => {
    if (typeof target === "string") throw new Error("Unexpected draft target");
    state.placedPrompts.push({ target, text: prompt.text });
  },
}));

vi.mock(import("../connection/catalog"), async (original) => {
  const actual = await original();
  const { Atom: EffectAtom } = await import("effect/reactivity");
  return {
    ...actual,
    environmentCatalog: {
      ...actual.environmentCatalog,
      catalogValueAtom: EffectAtom.make(() => ({
        isReady: true,
        entries: state.catalogEntries,
      })) as never,
    },
  };
});

vi.mock(import("../state/mesh"), async (original) => {
  const actual = await original();
  const { useAtomValue } = await import("@effect/atom-react");
  const { createMeshThreadAliasResolutionFromSnapshot, serializeMeshThreadAliasesJson } =
    await import("../state/meshThreadAliases");
  return {
    ...actual,
    useMeshThreadAliasResolution: () => {
      const snap = useAtomValue(snapshotAtom);
      const knownEnvironmentIds = new Set<EnvironmentId>(state.catalogEntries.keys());
      return createMeshThreadAliasResolutionFromSnapshot(snap, { knownEnvironmentIds });
    },
    meshThreadAliasesJsonAtom: Atom.make((get) =>
      serializeMeshThreadAliasesJson(get(snapshotAtom)),
    ),
  };
});

vi.mock(import("../state/entities"), async (original) => ({
  ...(await original()),
  useQuietThreadShell: ((ref: ScopedThreadRef | null) =>
    ref && ref.environmentId === EnvironmentId.make("env-b")
      ? { id: ref.threadId, deletedAt: null }
      : null) as typeof import("../state/entities").useQuietThreadShell,
  useEnvironmentThreadRefs: () => [],
  useAnyEnvironmentHiding: () => false,
}));

vi.mock(import("../state/shell"), async (original) => ({
  ...(await original()),
  useEnvironmentShellStatus: (envId: EnvironmentId | null) =>
    envId === EnvironmentId.make("env-b") ? "live" : null,
}));

vi.mock(import("../state/threads"), async (original) => ({
  ...(await original()),
  useEnvironmentThread: (environmentId: EnvironmentId | null, threadId: ThreadId | null) => {
    state.useEnvironmentThreadCalls.push({ environmentId, threadId });
    return EMPTY_ENVIRONMENT_THREAD_STATE;
  },
}));

vi.mock(import("../state/use-atom-command"), () => ({
  useAtomCommand: () => vi.fn(),
}));

import { appAtomRegistry } from "../rpc/atomRegistry";
import { resetNativeHostForTests } from "../platform/nativeHost";
import { useMeshThreadAliasResolution } from "../state/mesh";
import { isThreadRefDifferent } from "../threadRoutes";
import { NativeShellBootstrapCoordinator } from "./NativeShellBootstrapCoordinator";
import { ThreadLinkPrompt } from "./promptLinks/ThreadLinkPrompt";
import { ThreadRouteView } from "./ThreadRouteView";

function CanonicalRouteHarness({ routeRef }: { routeRef: ScopedThreadRef }) {
  const aliasResolution = useMeshThreadAliasResolution();
  const writer = aliasResolution.resolveWriterRef(routeRef);
  const pendingAliasRedirect = isThreadRefDifferent(
    routeRef,
    aliasResolution.resolveCanonicalRef(routeRef),
  );
  return (
    <>
      {writer && !pendingAliasRedirect ? (
        <ThreadLinkPrompt routeRef={routeRef} threadRef={writer} />
      ) : null}
      <ThreadRouteView target={{ kind: "server", threadRef: routeRef }} />
      <NativeShellBootstrapCoordinator />
    </>
  );
}

describe("canonical URL cold start and Android alias sync", () => {
  it("avoids cold-start mis-lookup and prompt mis-delivery, then delivers to writer and syncs Android bridge", async () => {
    await using stack = new AsyncDisposableStack();
    state.useEnvironmentThreadCalls = [];
    state.chatViewMounts = [];
    state.placedPrompts = [];
    state.navigate.mockReset();
    appAtomRegistry.set(snapshotAtom, null);
    resetNativeHostForTests();
    delete window.__T3_ANDROID_BRIDGE__;
    stack.defer(() => {
      appAtomRegistry.set(snapshotAtom, null);
      resetNativeHostForTests();
      delete window.__T3_ANDROID_BRIDGE__;
    });
    const syncMeshThreadAliasesJson = vi.fn<(json: string) => boolean>(() => true);
    window.__T3_ANDROID_BRIDGE__ = {
      getHostInfoJson: () => JSON.stringify({ hostKind: "android-shell", platform: "android" }),
      openExternal: () => true,
      readClipboard: () => null,
      writeClipboard: () => true,
      notify: () => true,
      getDeviceStatusJson: () => null,
      getTermuxStatusJson: () => null,
      getMeshBootstrapConfigJson: () => null,
      syncMeshThreadAliasesJson,
    };

    const routeRef: ScopedThreadRef = {
      environmentId: EnvironmentId.make("cluster-1"),
      threadId: ThreadId.make("logical-1"),
    };

    stack.use(
      await render(
        <RegistryContext value={appAtomRegistry}>
          <CanonicalRouteHarness routeRef={routeRef} />
        </RegistryContext>,
      ),
    );

    expect(state.useEnvironmentThreadCalls.some((c) => c.environmentId === "cluster-1")).toBe(
      false,
    );
    expect(state.chatViewMounts).toEqual([]);
    expect(state.placedPrompts).toEqual([]);
    expect(state.navigate).not.toHaveBeenCalled();
    expect(syncMeshThreadAliasesJson).not.toHaveBeenCalled();

    await act(() => {
      appAtomRegistry.set(snapshotAtom, {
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
      });
    });

    expect(state.chatViewMounts).toContainEqual({
      environmentId: "env-b",
      threadId: "thread-2",
    });
    expect(state.placedPrompts).toEqual([
      {
        target: {
          environmentId: EnvironmentId.make("env-b"),
          threadId: ThreadId.make("thread-2"),
        },
        text: "hello",
      },
    ]);
    expect(syncMeshThreadAliasesJson).toHaveBeenCalledTimes(1);
    expect(JSON.parse(syncMeshThreadAliasesJson.mock.calls[0]![0]!)).toEqual({
      clusterId: "cluster-1",
      threadAliases: [
        {
          clusterId: "cluster-1",
          logicalThreadId: "logical-1",
          legacyRefs: [
            { environmentId: "env-a", threadId: "thread-1" },
            { environmentId: "env-b", threadId: "thread-2" },
          ],
        },
      ],
    });
  });
});
