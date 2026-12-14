import type { NavigationState, PartialState } from "@react-navigation/native";
import { EnvironmentId, ThreadId, type ScopedThreadRef } from "@t3tools/contracts";
import { parseThreadLinkHref, resolveThreadLinkRef } from "@t3tools/shared/threadLinks";

import { toMeshThreadAliasResolution, type MeshThreadAliasInput } from "../state/meshThreadAliases";

/**
 * The Expo dev client launches the app via
 * <scheme>://expo-development-client/?url=<packager> 鈥?that URL addresses
 * the launcher, not app navigation. Without this filter it falls through
 * to the NotFound wildcard route on every dev launch.
 */
export function shouldHandleAppLink(url: string, cloudConfigured: boolean): boolean {
  // Only the route: a thread link's ?prompt= may mention either lifecycle URL.
  const route = url.split(/[?#]/)[0] ?? "";
  return (
    !route.includes("expo-development-client") &&
    !route.includes("://expo-sharing") &&
    !/^(?:t3code(?:-dev|-preview)?|t3-thread):\/*$/.test(url) &&
    (cloudConfigured || !CLOUD_ONLY_LINK_PATH.test(route))
  );
}

/**
 * Screens that only exist with T3 Connect configured. A build without it has
 * no entry points to them, so a link must not open one empty. Anchored to the
 * app-relative path (after `exp://host/--/` in Expo Go) so a file route whose
 * path merely ends in one of these names still opens.
 */
const CLOUD_ONLY_LINK_PATH =
  /^[a-z][\w+.-]*:\/*(?:[^/]*\/--\/)?(?:connect-onboarding|settings\/(?:auth|waitlist))\/*$/i;

/** Keep the published draft URLs while using the root thread screen. */
export function restoreDraftLinkState(
  state: PartialState<NavigationState> | undefined,
  path: string,
) {
  const pathname = path.split("?")[0]?.replace(/^\/+|\/+$/g, "");
  if (!state || !pathname || !/^new\/draft(?:\/|$)/.test(pathname)) return state;
  const target = state.routes.at(-1);
  if (!target) return state;
  const draft = target.params ?? {};
  const routes = state.routes.slice(0, -1);
  routes.push({ name: "Thread", params: { draft } });
  if (pathname !== "new/draft") routes.push(target);
  return { ...state, index: routes.length - 1, routes };
}

type LinkState = PartialState<NavigationState>;
type LinkRoute = LinkState["routes"][number];

function isLinkState(value: unknown): value is LinkState {
  return typeof value === "object" && value !== null && Array.isArray((value as LinkState).routes);
}

/** The first route named one of `names`, at any nesting depth of a parsed link. */
export function findLinkedRoute(
  state: LinkState | undefined,
  names: ReadonlyArray<string>,
): LinkRoute | undefined {
  for (const route of state?.routes ?? []) {
    if (names.includes(route.name)) return route;
    const nested = isLinkState(route.state) ? findLinkedRoute(route.state, names) : undefined;
    if (nested) return nested;
  }
  return undefined;
}

/**
 * The last route named `name` (and accepted by `accept`, when given) at any depth of a live
 * navigation state, with the key of the navigator holding it, so an action can be dispatched as
 * that screen would. `focused` says whether it is that navigator's current route.
 */
export function findStackRoute(
  state: NavigationState | undefined,
  name: string,
  accept?: (params: Readonly<Record<string, unknown>> | undefined) => boolean,
):
  | { readonly navigatorKey: string; readonly routeKey: string; readonly focused: boolean }
  | undefined {
  if (!state) return undefined;
  for (let index = state.routes.length - 1; index >= 0; index -= 1) {
    const route = state.routes[index]!;
    if (
      route.name === name &&
      (accept === undefined ||
        accept(route.params as Readonly<Record<string, unknown>> | undefined))
    ) {
      return { navigatorKey: state.key, routeKey: route.key, focused: index === state.index };
    }
    const nested = route.state;
    // Mounted navigators always have keys; a partial state from a link has not been mounted yet.
    if (typeof nested?.key === "string") {
      const found = findStackRoute(nested as NavigationState, name, accept);
      if (found) return found;
    }
  }
  return undefined;
}

/** Rewrites the first route named one of `names`, keeping every untouched branch of the state. */
export function updateLinkedRoute(
  state: LinkState | undefined,
  names: ReadonlyArray<string>,
  update: (route: LinkRoute) => LinkRoute,
): LinkState | undefined {
  if (!state) return state;
  for (const [index, route] of state.routes.entries()) {
    let next: LinkRoute | undefined;
    if (names.includes(route.name)) next = update(route);
    else if (isLinkState(route.state)) {
      const nested = updateLinkedRoute(route.state, names, update);
      if (nested !== route.state) next = { ...route, state: nested };
    }
    if (next) {
      const routes = state.routes.slice();
      routes[index] = next;
      return { ...state, routes };
    }
  }
  return state;
}

const THREAD_SCOPED_ROUTE_NAMES = new Set([
  "Thread",
  "ThreadTerminal",
  "ThreadDevicePreview",
  "ThreadBrowserPreview",
  "ThreadReview",
  "ThreadReviewComment",
  "ThreadFiles",
  "ThreadFile",
  "ThreadMcpApp",
  "ThreadAttachment",
  "GitOverview",
  "ThreadPullRequests",
  "GitCommit",
  "GitBranches",
  "GitConfirm",
]);

function readStringParam(value: unknown): string | null {
  const first = Array.isArray(value) ? value[0] : value;
  return typeof first === "string" && first.trim().length > 0 ? first.trim() : null;
}

function combineKnownRefs(
  resolutionKnownRefs: ReadonlyArray<ScopedThreadRef>,
  knownRefs?: ReadonlyArray<ScopedThreadRef>,
): ReadonlyArray<ScopedThreadRef> {
  if (!knownRefs || knownRefs.length === 0) return resolutionKnownRefs;
  if (resolutionKnownRefs.length === 0) return knownRefs;
  return [...knownRefs, ...resolutionKnownRefs];
}

function resolveScopedDeepLinkRef(
  raw: ScopedThreadRef,
  aliasInput: MeshThreadAliasInput,
): ScopedThreadRef | null {
  const resolution = toMeshThreadAliasResolution(aliasInput);
  const aliased = resolution.resolveAlias(raw);
  if (aliased !== null) return aliased;
  return resolution.resolveWriterRef(raw) === null ? null : raw;
}

export function resolveThreadDeepLinkHref(
  url: string,
  aliasInput: MeshThreadAliasInput,
  knownRefs?: ReadonlyArray<ScopedThreadRef>,
): ScopedThreadRef | null {
  const trimmed = url.trim();
  if (!trimmed) return null;
  const resolution = toMeshThreadAliasResolution(aliasInput);
  const allKnownRefs = combineKnownRefs(resolution.knownLinkRefs, knownRefs);
  const direct = parseThreadLinkHref(trimmed);
  if (direct !== null) {
    if (direct.environmentId !== null) {
      const raw = { environmentId: direct.environmentId, threadId: direct.threadId };
      const aliased = resolution.resolveAlias(raw);
      if (aliased !== null) return aliased;
      return resolution.resolveWriterRef(raw) === null ? null : raw;
    }
    if (allKnownRefs.length === 0) return null;
    return resolveThreadLinkRef(direct, {
      knownRefs: allKnownRefs,
      resolveAlias: resolution.resolveAlias,
    });
  }
  const match = /^(?:t3code(?:-dev|-preview)?:\/\/|\/)threads\/([^/?#]+)(?:\/([^/?#]+))?/.exec(
    trimmed,
  );
  if (!match) return null;
  const first = decodeURIComponent(match[1]!);
  const second = match[2] !== undefined ? decodeURIComponent(match[2]) : null;
  if (second === null) {
    if (allKnownRefs.length === 0) return null;
    return resolveThreadLinkRef(
      { environmentId: null, threadId: ThreadId.make(first) },
      {
        knownRefs: allKnownRefs,
        resolveAlias: resolution.resolveAlias,
      },
    );
  }
  const raw: ScopedThreadRef = {
    environmentId: EnvironmentId.make(first),
    threadId: ThreadId.make(second),
  };
  return resolveScopedDeepLinkRef(raw, resolution);
}

export function normalizeThreadDeepLinkPath(
  path: string,
  aliasInput: MeshThreadAliasInput,
  knownRefs?: ReadonlyArray<ScopedThreadRef>,
): string | null {
  const trimmed = path.trim();
  const suffixStart = trimmed.search(/[?#]/);
  const head = suffixStart >= 0 ? trimmed.slice(0, suffixStart) : trimmed;
  const suffix = suffixStart >= 0 ? trimmed.slice(suffixStart) : "";
  let href: string | null = null;
  if (head.startsWith("t3-thread://")) {
    href = head;
  } else {
    const stripped = head.replace(/^\/+/, "");
    if (/^v[12]\//.test(stripped)) {
      href = `t3-thread://${stripped}`;
    }
  }
  if (href === null) return path;
  const resolved = resolveThreadDeepLinkHref(href, aliasInput, knownRefs);
  if (resolved === null) return null;
  return `/threads/${encodeURIComponent(resolved.environmentId)}/${encodeURIComponent(resolved.threadId)}${suffix}`;
}

export function resolveClusterThreadLinkState(
  state: LinkState | undefined,
  aliasInput: MeshThreadAliasInput,
  knownRefs?: ReadonlyArray<ScopedThreadRef>,
): LinkState | undefined {
  if (!state) return state;
  const resolution = toMeshThreadAliasResolution(aliasInput);
  const allKnownRefs = combineKnownRefs(resolution.knownLinkRefs, knownRefs);
  let changed = false;
  const nextRoutes: Array<LinkRoute> = [];
  for (const route of state.routes) {
    let updatedRoute = route;
    if (isLinkState(route.state)) {
      const nested = resolveClusterThreadLinkState(route.state, resolution, knownRefs);
      if (nested === undefined) return undefined;
      if (nested !== route.state) {
        updatedRoute = { ...route, state: nested };
        changed = true;
      }
    }
    if (THREAD_SCOPED_ROUTE_NAMES.has(updatedRoute.name)) {
      const params = updatedRoute.params as Record<string, unknown> | undefined;
      if (params && !("draft" in params)) {
        const rawEnv = readStringParam(params.environmentId);
        const rawThread = readStringParam(params.threadId);
        if (rawEnv !== null && rawThread !== null) {
          const rawRef = {
            environmentId: EnvironmentId.make(rawEnv),
            threadId: ThreadId.make(rawThread),
          };
          const resolved = resolveScopedDeepLinkRef(rawRef, resolution);
          if (resolved === null) return undefined;
          if (resolved.environmentId !== rawEnv || resolved.threadId !== rawThread) {
            updatedRoute = {
              ...updatedRoute,
              params: {
                ...params,
                environmentId: resolved.environmentId,
                threadId: resolved.threadId,
              },
            };
            changed = true;
          }
        } else if (rawEnv !== null && rawThread === null) {
          if (allKnownRefs.length === 0) return undefined;
          const resolved = resolveThreadLinkRef(
            { environmentId: null, threadId: ThreadId.make(rawEnv) },
            {
              knownRefs: allKnownRefs,
              resolveAlias: resolution.resolveAlias,
            },
          );
          if (resolved === null) return undefined;
          updatedRoute = {
            ...updatedRoute,
            params: {
              ...params,
              environmentId: resolved.environmentId,
              threadId: resolved.threadId,
            },
          };
          changed = true;
        } else if (rawEnv === null && rawThread !== null) {
          if (allKnownRefs.length === 0) return undefined;
          const resolved = resolveThreadLinkRef(
            { environmentId: null, threadId: ThreadId.make(rawThread) },
            {
              knownRefs: allKnownRefs,
              resolveAlias: resolution.resolveAlias,
            },
          );
          if (resolved === null) return undefined;
          updatedRoute = {
            ...updatedRoute,
            params: {
              ...params,
              environmentId: resolved.environmentId,
              threadId: resolved.threadId,
            },
          };
          changed = true;
        }
      }
    }
    nextRoutes.push(updatedRoute);
  }
  return changed ? { ...state, routes: nextRoutes } : state;
}
