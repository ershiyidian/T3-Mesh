import { describe, expect, it } from "vite-plus/test";

import type { NavigationState } from "@react-navigation/native";
import { createClusterThreadAliasIndex } from "@t3tools/client-runtime/state/entities";
import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import {
  findLinkedRoute,
  findStackRoute,
  normalizeThreadDeepLinkPath,
  resolveClusterThreadLinkState,
  resolveThreadDeepLinkHref,
  restoreDraftLinkState,
  shouldHandleAppLink,
  updateLinkedRoute,
} from "./appLinking";
import { createMeshThreadAliasResolutionFromSnapshot } from "../state/meshThreadAliases";

describe("shouldHandleAppLink", () => {
  it.each(["t3code://", "t3code:///", "t3code-dev://", "t3code-preview://"])(
    "ignores scheme-only URL %s",
    (url) => {
      expect(shouldHandleAppLink(url, true)).toBe(false);
    },
  );

  it.each([
    "t3code://threads/env-1/thread-1",
    "t3code://pair?pairingUrl=x",
    "t3code-dev://settings/usage?tab=limits",
    "https://app.t3.codes/threads/env/thread?prompt=Fix%20expo-development-client%20and%20t3code://expo-sharing",
  ])("handles path-bearing URL %s", (url) => {
    expect(shouldHandleAppLink(url, true)).toBe(true);
  });

  it.each(["t3code://expo-development-client/?url=x", "t3code://expo-sharing/anything"])(
    "ignores lifecycle URL %s",
    (url) => {
      expect(shouldHandleAppLink(url, true)).toBe(false);
    },
  );
});

describe("cloud-only deep links", () => {
  it.each([
    "t3code://connect-onboarding",
    "t3code-dev://connect-onboarding/?source=x",
    "t3code://settings/waitlist",
    "t3code://settings/auth",
    "exp://192.168.1.2:8081/--/settings/auth",
  ])("ignores %s without cloud config", (url) => {
    expect(shouldHandleAppLink(url, false)).toBe(false);
    expect(shouldHandleAppLink(url, true)).toBe(true);
  });

  it.each([
    "t3code://settings",
    "t3code://settings/authors",
    "t3code://pair?next=settings/auth",
    "t3code://threads/env/thread/files/scripts/connect-onboarding",
    "t3code://new/draft/files/settings/auth",
    "exp://192.168.1.2:8081/--/threads/env/thread/files/settings/waitlist",
  ])("still handles %s without cloud config", (url) => {
    expect(shouldHandleAppLink(url, false)).toBe(true);
  });
});

describe("draft deep links", () => {
  it("opens the old draft URL on the thread screen with its draft identity", () => {
    const draft = { projectId: "project-1", environmentId: "env-1", draftId: "draft-1" };
    expect(
      restoreDraftLinkState(
        { routes: [{ name: "Home" }, { name: "Thread", params: draft }] },
        "/new/draft?draftId=draft-1",
      ),
    ).toEqual({
      index: 1,
      routes: [{ name: "Home" }, { name: "Thread", params: { draft } }],
    });
  });

  it.each([
    ["environment", "NewTaskEnvironment"],
    ["branch", "NewTaskBranch"],
    ["files", "NewTaskFiles"],
    ["files/src/index.ts", "NewTaskFile"],
    ["attachments/attachment-1", "NewTaskAttachment"],
    ["settings", "NewTaskThreadSettings"],
  ])("restores a draft beneath its %s screen", (path, name) => {
    const params = { environmentId: "env-1", projectId: "project-1" };
    const target = { name, params };
    expect(
      restoreDraftLinkState({ routes: [{ name: "Home" }, target] }, `/new/draft/${path}`),
    ).toEqual({
      index: 2,
      routes: [{ name: "Home" }, { name: "Thread", params: { draft: params } }, target],
    });
  });

  it("leaves live-thread and project-selection links unchanged", () => {
    const state = { routes: [{ name: "Thread", params: { threadId: "thread-1" } }] };
    expect(restoreDraftLinkState(state, "/threads/env-1/thread-1")).toBe(state);
    expect(restoreDraftLinkState(state, "/new")).toBe(state);
    expect(restoreDraftLinkState(undefined, "/new/draft")).toBeUndefined();
  });
});

describe("nested link routes", () => {
  const settingsLink = {
    routes: [
      { name: "Home" },
      {
        name: "SettingsSheet",
        state: {
          routes: [
            { name: "Settings" },
            { name: "SettingsEnvironmentNew", params: { pairingUrl: "x", autoConnect: "1" } },
          ],
        },
      },
    ],
  };

  it("finds a route the link opens inside a nested navigator", () => {
    expect(findLinkedRoute(settingsLink, ["SettingsEnvironmentNew"])?.params).toEqual({
      pairingUrl: "x",
      autoConnect: "1",
    });
    expect(findLinkedRoute(settingsLink, ["ConnectionsNew"])).toBeUndefined();
  });

  it("rewrites a nested route without touching the rest of the state", () => {
    const next = updateLinkedRoute(settingsLink, ["SettingsEnvironmentNew"], (route) => ({
      ...route,
      params: { pairingUrl: "x" },
    }));
    expect(findLinkedRoute(next, ["SettingsEnvironmentNew"])?.params).toEqual({ pairingUrl: "x" });
    expect(next?.routes[0]).toBe(settingsLink.routes[0]);
    expect(updateLinkedRoute(settingsLink, ["ConnectionsNew"], (route) => route)).toBe(
      settingsLink,
    );
  });
});

describe("findStackRoute", () => {
  const stack = (key: string, routes: NavigationState["routes"]) =>
    ({
      key,
      index: routes.length - 1,
      routeNames: routes.map((route) => route.name),
      routes,
      stale: false,
      type: "stack",
    }) as NavigationState;

  it("finds a nested screen with the navigator that holds it", () => {
    const root = stack("root", [
      { key: "home", name: "Home" },
      {
        key: "settings",
        name: "Settings",
        state: stack("settings-stack", [{ key: "new-task", name: "NewTaskProject" }]),
      },
    ]);
    expect(findStackRoute(root, "NewTaskProject")).toEqual({
      navigatorKey: "settings-stack",
      routeKey: "new-task",
      focused: true,
    });
  });

  it("reports whether the screen is its navigator's focused route", () => {
    const covered = stack("root", [
      { key: "new-task", name: "NewTaskProject" },
      { key: "add-project", name: "AddProject" },
    ]);
    expect(findStackRoute(covered, "NewTaskProject")?.focused).toBe(false);
    expect(findStackRoute(covered, "AddProject")?.focused).toBe(true);
  });

  it("prefers the top-most screen and reports a missing one", () => {
    const root = stack("root", [
      { key: "first", name: "NewTaskProject" },
      { key: "second", name: "NewTaskProject" },
    ]);
    expect(findStackRoute(root, "NewTaskProject")?.routeKey).toBe("second");
    expect(findStackRoute(root, "Thread")).toBeUndefined();
  });
});

describe("cluster thread deep links", () => {
  const aliasIndex = createClusterThreadAliasIndex("cluster-alpha", [
    {
      clusterId: "cluster-alpha",
      logicalThreadId: ThreadId.make("logical-1"),
      legacyRefs: [
        { environmentId: EnvironmentId.make("env-laptop"), threadId: ThreadId.make("legacy-1") },
        { environmentId: EnvironmentId.make("env-s1"), threadId: ThreadId.make("legacy-1") },
      ],
    },
    {
      clusterId: "cluster-alpha",
      logicalThreadId: ThreadId.make("logical-2"),
      legacyRefs: [{ environmentId: EnvironmentId.make("env-s1"), threadId: ThreadId.make("dup") }],
    },
    {
      clusterId: "cluster-alpha",
      logicalThreadId: ThreadId.make("logical-3"),
      legacyRefs: [{ environmentId: EnvironmentId.make("env-s2"), threadId: ThreadId.make("dup") }],
    },
  ]);

  it("canonicalizes legacy scoped and unique v1 deep links while preserving single-node routes", () => {
    expect(shouldHandleAppLink("t3-thread://v2/env-laptop/legacy-1", false)).toBe(true);
    expect(shouldHandleAppLink("t3-thread://", false)).toBe(false);

    expect(resolveThreadDeepLinkHref("t3-thread://v2/env-laptop/legacy-1", aliasIndex)).toEqual({
      environmentId: EnvironmentId.make("cluster-alpha"),
      threadId: ThreadId.make("logical-1"),
    });
    expect(resolveThreadDeepLinkHref("t3-thread://v1/legacy-1", aliasIndex)).toEqual({
      environmentId: EnvironmentId.make("cluster-alpha"),
      threadId: ThreadId.make("logical-1"),
    });
    expect(resolveThreadDeepLinkHref("t3-thread://v1/dup", aliasIndex)).toBeNull();
    expect(resolveThreadDeepLinkHref("t3code://threads/solo-env/solo-thread", null)).toEqual({
      environmentId: EnvironmentId.make("solo-env"),
      threadId: ThreadId.make("solo-thread"),
    });

    const legacyState = {
      routes: [
        { name: "Home" },
        { name: "ThreadFiles", params: { environmentId: "env-s1", threadId: "legacy-1" } },
      ],
    };
    expect(resolveClusterThreadLinkState(legacyState, aliasIndex)).toEqual({
      routes: [
        { name: "Home" },
        { name: "ThreadFiles", params: { environmentId: "cluster-alpha", threadId: "logical-1" } },
      ],
    });
    expect(resolveClusterThreadLinkState(legacyState, null)).toBe(legacyState);
  });

  it("drops ambiguous unscoped deep link states instead of mis-jumping", () => {
    const ambiguousState = {
      routes: [{ name: "Home" }, { name: "Thread", params: { environmentId: "dup" } }],
    };
    expect(resolveClusterThreadLinkState(ambiguousState, aliasIndex)).toBeUndefined();
  });

  it("normalizes v1 and v2 deep link paths and drops ambiguous or conflicting targets", () => {
    const resolution = createMeshThreadAliasResolutionFromSnapshot({
      threadAliases: [
        {
          clusterId: "cluster-alpha",
          logicalThreadId: ThreadId.make("logical-1"),
          legacyRefs: [
            {
              environmentId: EnvironmentId.make("env-laptop"),
              threadId: ThreadId.make("legacy-1"),
            },
            { environmentId: EnvironmentId.make("env-s1"), threadId: ThreadId.make("writer-1") },
          ],
          writerRef: {
            environmentId: EnvironmentId.make("env-s1"),
            threadId: ThreadId.make("writer-1"),
          },
        },
        {
          clusterId: "cluster-alpha",
          logicalThreadId: ThreadId.make("logical-2"),
          legacyRefs: [
            { environmentId: EnvironmentId.make("env-s1"), threadId: ThreadId.make("dup") },
            { environmentId: EnvironmentId.make("env-s1"), threadId: ThreadId.make("conflict") },
          ],
          writerRef: {
            environmentId: EnvironmentId.make("env-s1"),
            threadId: ThreadId.make("dup"),
          },
        },
        {
          clusterId: "cluster-alpha",
          logicalThreadId: ThreadId.make("logical-3"),
          legacyRefs: [
            { environmentId: EnvironmentId.make("env-s2"), threadId: ThreadId.make("dup") },
            { environmentId: EnvironmentId.make("env-s1"), threadId: ThreadId.make("conflict") },
          ],
          writerRef: {
            environmentId: EnvironmentId.make("env-s2"),
            threadId: ThreadId.make("dup"),
          },
        },
      ],
    });

    expect(normalizeThreadDeepLinkPath("v2/env-laptop/legacy-1?prompt=hi", resolution)).toBe(
      "/threads/cluster-alpha/logical-1?prompt=hi",
    );
    expect(normalizeThreadDeepLinkPath("t3-thread://v1/legacy-1?prompt=go", resolution)).toBe(
      "/threads/cluster-alpha/logical-1?prompt=go",
    );
    expect(normalizeThreadDeepLinkPath("v1/dup", resolution)).toBeNull();
    expect(normalizeThreadDeepLinkPath("v2/env-s1/conflict", resolution)).toBeNull();
    expect(normalizeThreadDeepLinkPath("v2/cluster-alpha/missing", resolution)).toBeNull();
    expect(normalizeThreadDeepLinkPath("threads/env-laptop/legacy-1", resolution)).toBe(
      "threads/env-laptop/legacy-1",
    );

    const conflictState = {
      routes: [
        { name: "Home" },
        { name: "Thread", params: { environmentId: "env-s1", threadId: "conflict" } },
      ],
    };
    expect(resolveClusterThreadLinkState(conflictState, resolution)).toBeUndefined();

    const unscopedWithoutAlias = {
      routes: [{ name: "Home" }, { name: "Thread", params: { environmentId: "dup" } }],
    };
    expect(resolveClusterThreadLinkState(unscopedWithoutAlias, null)).toBeUndefined();
  });
});
