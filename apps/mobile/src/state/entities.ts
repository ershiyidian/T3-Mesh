import { useAtomValue } from "@effect/atom-react";
import { deriveReportedModelSelection } from "@t3tools/client-runtime/state/thread-execution";

import { appAtomRegistry } from "./atom-registry";
import type {
  EnvironmentProject,
  EnvironmentThread,
  EnvironmentThreadShell,
} from "@t3tools/client-runtime/state/shell";
import {
  allowsPreviewTunnel,
  EnvironmentId,
  ThreadId,
  type ComposerContextRecord,
  type MeshViewSnapshot,
  type ScopedProjectRef,
  type ScopedThreadRef,
  type ServerConfig,
} from "@t3tools/contracts";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  createClusterThreadAliasIndex,
  type ClusterThreadAliasIndex,
} from "@t3tools/client-runtime/state/entities";
import {
  guessThreadLinkRef,
  hasThreadLinks,
  parseThreadLinkHref,
  threadLinkCandidates,
  threadLinkRefs,
  type ThreadLink,
} from "@t3tools/shared/threadLinks";
import { relabelThreadLinks } from "@t3tools/shared/threadLinksCopy";
import * as Schema from "effect/Schema";
import { AsyncResult, Atom } from "effect/reactivity";
import { msg, useMessages } from "gt-react-native";

import { threadChipTargets } from "../lib/enrichedLinkPresentation";
import { resolveProjectChipIcon } from "../lib/projectIcon";
import { projectGlyphImageAtom, projectGlyphKey } from "../native/ProjectChipIconImages";
import { projectFaviconUrlAtom } from "./assets";
import { meshThreadAliasResolutionAtom, setMeshThreadAliasOverride } from "./mesh";
import { toMeshThreadAliasResolution, type MeshThreadAliasInput } from "./meshThreadAliases";
import { orchestrationEnvironment } from "./orchestration";
import { environmentProjects } from "./projects";
import { environmentServerConfigsAtom, serverEnvironment } from "./server";
import { environmentThreadDetails, environmentThreadShells } from "./threads";

const EMPTY_PROJECT_ATOM = Atom.make<EnvironmentProject | null>(null).pipe(
  Atom.withLabel("mobile-project:empty"),
);
const EMPTY_THREAD_SHELL_ATOM = Atom.make<EnvironmentThreadShell | null>(null).pipe(
  Atom.withLabel("mobile-thread-shell:empty"),
);
const EMPTY_SERVER_CONFIG_ATOM = Atom.make<ServerConfig | null>(null).pipe(
  Atom.withLabel("mobile-server-config:empty"),
);
const EMPTY_THREAD_ATOM = Atom.make<EnvironmentThread | null>(null).pipe(
  Atom.withLabel("mobile-thread:empty"),
);

export const clusterThreadAliasIndexAtom = Atom.make<ClusterThreadAliasIndex | null>(null).pipe(
  Atom.withLabel("mobile-cluster-thread-alias-index"),
);

export function createClusterThreadAliasIndexFromSnapshot(
  snapshot: Pick<MeshViewSnapshot, "threadAliases"> | null | undefined,
): ClusterThreadAliasIndex | null {
  const aliases = snapshot?.threadAliases;
  if (!aliases || aliases.length === 0) return null;
  const clusterIds = new Set(aliases.map((entry) => entry.clusterId));
  if (clusterIds.size !== 1) return null;
  const [clusterId] = clusterIds;
  if (!clusterId) return null;
  try {
    return createClusterThreadAliasIndex(clusterId, aliases);
  } catch {
    return null;
  }
}

export function setClusterThreadAliasIndex(index: ClusterThreadAliasIndex | null): void {
  appAtomRegistry.set(clusterThreadAliasIndexAtom, index);
  setMeshThreadAliasOverride(index);
}
/** Stands for the localized fallback title, resolved where the link renders. */
const FALLBACK_THREAD_TITLE = Symbol("fallback-thread-title");
type ThreadLinkTitle = string | typeof FALLBACK_THREAD_TITLE;

const EMPTY_THREAD_LINK_TITLES_ATOM = Atom.make<ReadonlyMap<string, ThreadLinkTitle>>(
  new Map(),
).pipe(Atom.withLabel("mobile-thread-link-titles:empty"));

const decodeThreadKey = Schema.decodeUnknownSync(Schema.Tuple([EnvironmentId, ThreadId]));
const threadKey = (ref: ScopedThreadRef) => JSON.stringify([ref.environmentId, ref.threadId]);

// Omitted and archived targets need only a metadata lookup, not their conversation history.
const threadTitleAtom = Atom.family((key: string) => {
  const ref = scopeThreadRef(...decodeThreadKey(JSON.parse(key)));
  return Atom.make((get): ThreadLinkTitle | null => {
    const writer = get(meshThreadAliasResolutionAtom).resolveWriterRef(ref);
    if (writer === null) return null;
    const shell = get(environmentThreadShells.threadShellAtom(writer));
    if (shell !== null) return shell.title;
    const titles = get(
      orchestrationEnvironment.threadLinkMetadata({
        environmentId: writer.environmentId,
        input: { threadIds: [writer.threadId] },
      }),
    );
    return AsyncResult.isSuccess(titles)
      ? (titles.value[writer.threadId]?.title ?? (titles.waiting ? FALLBACK_THREAD_TITLE : null))
      : FALLBACK_THREAD_TITLE;
  }).pipe(Atom.withLabel(`mobile-thread-title:${key}`));
});

const decodeThreadKeys = Schema.decodeUnknownSync(Schema.Array(Schema.String));

const threadLinkTitlesAtom = Atom.family((key: string) => {
  const refKeys = decodeThreadKeys(JSON.parse(key));
  return Atom.make((get) => {
    const titles = new Map<string, ThreadLinkTitle>();
    for (const refKey of refKeys) {
      const title = get(threadTitleAtom(refKey));
      if (title !== null) titles.set(refKey, title);
    }
    return titles;
  }).pipe(Atom.withLabel(`mobile-thread-link-titles:${key}`));
});

const decodeThreadChipTargets = Schema.decodeUnknownSync(
  Schema.Array(
    Schema.Struct({
      href: Schema.String,
      environmentId: EnvironmentId,
      threadId: ThreadId,
      link: Schema.Boolean,
    }),
  ),
);

const threadProjectChipIconAtom = Atom.family((key: string) => {
  const ref = scopeThreadRef(...decodeThreadKey(JSON.parse(key)));
  return Atom.make((get): string | null => {
    const writer = get(meshThreadAliasResolutionAtom).resolveWriterRef(ref);
    if (writer === null) return null;
    const shell = get(environmentThreadShells.threadShellAtom(writer));
    const metadata =
      shell ??
      AsyncResult.getOrElse(
        get(
          orchestrationEnvironment.threadLinkMetadata({
            environmentId: writer.environmentId,
            input: { threadIds: [writer.threadId] },
          }),
        ),
        () => null,
      )?.[writer.threadId];
    const project = metadata?.projectId
      ? get(
          environmentProjects.projectAtom({
            environmentId: writer.environmentId,
            projectId: metadata.projectId,
          }),
        )
      : null;
    const icon = resolveProjectChipIcon(
      project,
      get(serverEnvironment.configValueAtom(writer.environmentId))?.scratchWorkspaceRoot,
      () =>
        project
          ? get(
              projectFaviconUrlAtom({
                environmentId: writer.environmentId,
                cwd: project.workspaceRoot,
                faviconPath: project.faviconPath,
              }),
            )
          : null,
    );
    if (!icon) return null;
    if (icon.kind === "favicon") return icon.uri;
    return AsyncResult.getOrElse(get(projectGlyphImageAtom(projectGlyphKey(icon))), () => null);
  }).pipe(Atom.withLabel(`mobile-thread-project-chip-icon:${key}`));
});

const EMPTY_THREAD_CHIP_ICONS: ReadonlyMap<string, string> = new Map();
const EMPTY_THREAD_CHIP_ICONS_ATOM = Atom.make(EMPTY_THREAD_CHIP_ICONS).pipe(
  Atom.withLabel("mobile-thread-chip-icons:empty"),
);

const threadChipIconsAtom = Atom.family((key: string) => {
  const targets = decodeThreadChipTargets(JSON.parse(key));
  return Atom.make((get) => {
    const icons = new Map<string, string>();
    for (const target of targets) {
      const link = target.link ? parseThreadLinkHref(target.href) : null;
      const ref =
        (link ? resolveThreadLink(get, link, target.environmentId) : null) ??
        scopeThreadRef(target.environmentId, target.threadId);
      const icon = get(threadProjectChipIconAtom(threadKey(ref)));
      if (icon) icons.set(target.href, icon);
    }
    return icons;
  }).pipe(Atom.withLabel(`mobile-thread-chip-icons:${key}`));
});

export function waitForProject(
  ref: ScopedProjectRef,
  timeoutMs = 10_000,
): Promise<EnvironmentProject | null> {
  const atom = environmentProjects.projectAtom(ref);
  const current = appAtomRegistry.get(atom);
  if (current !== null) return Promise.resolve(current);
  return new Promise((resolve) => {
    let unsubscribe: (() => void) | null = null;
    const timeout = setTimeout(() => {
      unsubscribe?.();
      resolve(null);
    }, timeoutMs);
    const finish = (project: EnvironmentProject | null) => {
      if (project === null) return;
      clearTimeout(timeout);
      unsubscribe?.();
      resolve(project);
    };
    unsubscribe = appAtomRegistry.subscribe(atom, finish);
    finish(appAtomRegistry.get(atom));
  });
}

export function useProjects(): ReadonlyArray<EnvironmentProject> {
  return useAtomValue(environmentProjects.projectsAtom);
}

export function useThreadShells(): ReadonlyArray<EnvironmentThreadShell> {
  return useAtomValue(environmentThreadShells.threadShellsAtom);
}

/** Thread shells minus those the tag filter hides, for lists that show threads to the user. */
export function useVisibleThreadShells(): ReadonlyArray<EnvironmentThreadShell> {
  return useAtomValue(environmentThreadShells.visibleThreadShellsAtom);
}

/** Tasks linked environments run for a listed thread, by thread key; lists show them under it. */
export function useDelegatedUnderParent(): ReadonlySet<string> {
  return useAtomValue(environmentThreadShells.delegatedUnderParentAtom);
}

export function useNavigationThreadShells(): ReadonlyArray<EnvironmentThreadShell> {
  return useAtomValue(environmentThreadShells.navigationThreadShellsAtom);
}

export function useProject(ref: ScopedProjectRef | null): EnvironmentProject | null {
  return useAtomValue(ref === null ? EMPTY_PROJECT_ATOM : environmentProjects.projectAtom(ref));
}

export function useThreadShell(ref: ScopedThreadRef | null): EnvironmentThreadShell | null {
  return useAtomValue(
    ref === null ? EMPTY_THREAD_SHELL_ATOM : environmentThreadShells.threadShellAtom(ref),
  );
}

/** Streaming timestamps, item counts, and the latest message can be stale during a run. */
export function useQuietThreadShell(ref: ScopedThreadRef | null): EnvironmentThreadShell | null {
  return useAtomValue(
    ref === null ? EMPTY_THREAD_SHELL_ATOM : environmentThreadShells.quietThreadShellAtom(ref),
  );
}

export function useChildThreadInputs(ref: ScopedThreadRef) {
  return useAtomValue(environmentThreadShells.childThreadInputsAtom(ref));
}

export function useSideChats(ref: ScopedThreadRef) {
  return useAtomValue(environmentThreadShells.sideChatsAtom(ref));
}

export function useLiveThreadLinkLabels(markdown: string, environmentId: EnvironmentId): string {
  const resolve = useMessages();
  const resolution = useAtomValue(meshThreadAliasResolutionAtom);
  const titles = useAtomValue(
    hasThreadLinks(markdown)
      ? threadLinkTitlesAtom(
          JSON.stringify(
            threadLinkRefs(markdown, environmentId, resolution.resolveAlias).map(threadKey),
          ),
        )
      : EMPTY_THREAD_LINK_TITLES_ATOM,
  );
  return relabelThreadLinks(
    markdown,
    environmentId,
    (ref) => {
      const canonical = resolution.resolveCanonicalRef(ref);
      const title = titles.get(threadKey(canonical)) ?? titles.get(threadKey(ref));
      return title === FALLBACK_THREAD_TITLE
        ? resolve(msg("Thread", { $context: "fallback title of a linked thread" }))
        : title;
    },
    resolve,
  );
}

function resolveEffectiveAliasResolution(
  read: <A>(atom: Atom.Atom<A>) => A,
  aliasInput?: MeshThreadAliasInput,
) {
  if (aliasInput !== undefined) return toMeshThreadAliasResolution(aliasInput);
  const legacyIndex = read(clusterThreadAliasIndexAtom);
  if (legacyIndex !== null) return toMeshThreadAliasResolution(legacyIndex);
  return read(meshThreadAliasResolutionAtom);
}

/** Keyed reads; every thread is read only to place a v1 link its message's environment lacks. */
export function resolveThreadLink(
  read: <A>(atom: Atom.Atom<A>) => A,
  link: ThreadLink,
  messageEnvironmentId: EnvironmentId,
  aliasInput?: MeshThreadAliasInput,
): ScopedThreadRef | null {
  const resolution = resolveEffectiveAliasResolution(read, aliasInput);
  if (link.environmentId !== null) {
    for (const candidate of threadLinkCandidates(link, messageEnvironmentId)) {
      const aliased = resolution.resolveAlias(candidate);
      if (aliased !== null) return aliased;
      if (resolution.resolveWriterRef(candidate) === null) return null;
    }
  }
  const known = threadLinkCandidates(link, messageEnvironmentId, resolution.resolveAlias).find(
    (ref) => {
      const owner = resolution.resolveWriterRef(ref);
      if (owner === null) return false;
      if (read(environmentThreadShells.threadShellAtom(owner)) !== null) return true;
      const metadata = read(
        orchestrationEnvironment.threadLinkMetadata({
          environmentId: owner.environmentId,
          input: { threadIds: [owner.threadId] },
        }),
      );
      return AsyncResult.getOrElse(metadata, () => null)?.[owner.threadId] !== undefined;
    },
  );
  if (known) return known;
  if (link.environmentId === null) {
    const shellRefs = read(environmentThreadShells.threadRefsAtom);
    const refs =
      resolution.knownLinkRefs.length > 0 ? [...shellRefs, ...resolution.knownLinkRefs] : shellRefs;
    return guessThreadLinkRef(link, refs, resolution.resolveAlias);
  }
  const raw = scopeThreadRef(link.environmentId, link.threadId);
  return resolution.resolveWriterRef(raw) === null ? null : raw;
}

export function isAmbiguousV1ThreadLink(
  read: <A>(atom: Atom.Atom<A>) => A,
  link: ThreadLink,
  aliasInput?: MeshThreadAliasInput,
): boolean {
  if (link.environmentId !== null) return false;
  const resolution = resolveEffectiveAliasResolution(read, aliasInput);
  const shellRefs = read(environmentThreadShells.threadRefsAtom);
  const refs =
    resolution.knownLinkRefs.length > 0 ? [...shellRefs, ...resolution.knownLinkRefs] : shellRefs;
  if (guessThreadLinkRef(link, refs, resolution.resolveAlias) !== null) return false;
  let decodedId: string | null = null;
  try {
    const candidate = decodeURIComponent(link.threadId);
    if (candidate !== link.threadId) decodedId = candidate;
  } catch {
    decodedId = null;
  }
  const matched = new Set<string>();
  for (const ref of refs) {
    if (ref.threadId !== link.threadId && ref.threadId !== decodedId) continue;
    matched.add(threadKey(resolution.resolveCanonicalRef(ref)));
    if (matched.size > 1) return true;
  }
  return false;
}

export function useThreadChipIcons(
  environmentId: EnvironmentId,
  markdown: string,
  records?: ReadonlyArray<ComposerContextRecord>,
): ReadonlyMap<string, string> {
  const targets = threadChipTargets(environmentId, markdown, records);
  return useAtomValue(
    targets.length === 0
      ? EMPTY_THREAD_CHIP_ICONS_ATOM
      : threadChipIconsAtom(JSON.stringify(targets)),
  );
}

export function useEnvironmentServerConfig(
  environmentId: EnvironmentId | null,
): ServerConfig | null {
  return useAtomValue(
    environmentId === null
      ? EMPTY_SERVER_CONFIG_ATOM
      : serverEnvironment.configValueAtom(environmentId),
  );
}

/** Whether the environment turned its preview tunnel off; false until its config loads. */
export function useEnvironmentPreviewTunnelOff(environmentId: EnvironmentId | null): boolean {
  const config = useEnvironmentServerConfig(environmentId);
  return config !== null && !allowsPreviewTunnel(config);
}

export function useServerConfigs(): ReadonlyMap<EnvironmentId, ServerConfig> {
  return useAtomValue(environmentServerConfigsAtom);
}

const selectReportedModelSelection = (thread: EnvironmentThread | null) =>
  thread === null ? null : deriveReportedModelSelection(thread.projection);

export function useThreadReportedModelSelection(ref: ScopedThreadRef | null) {
  return useAtomValue(
    ref === null ? EMPTY_THREAD_ATOM : environmentThreadDetails.threadAtom(ref),
    selectReportedModelSelection,
  );
}
