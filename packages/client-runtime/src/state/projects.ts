import type { EnvironmentId, PeerLinkSummary, ScopedProjectRef } from "@t3tools/contracts";
import {
  isExplicitRelativePath,
  isUncPath,
  isWindowsAbsolutePath,
  isWindowsDrivePath,
  normalizeProjectPathForComparison,
  normalizeProjectPathForDispatch,
} from "@t3tools/shared/path";
import { scopeProjectRef, scopedProjectKey } from "../environment/scoped.ts";
import type { EnvironmentProject } from "./shell.ts";

export { normalizeProjectPathForComparison };

export function effectivePrimaryWorkspace(input: {
  readonly primary: ScopedProjectRef | null | undefined;
  readonly selected: ReadonlyArray<ScopedProjectRef>;
  readonly projectRoot: string | null | undefined;
  readonly scratchRoot: string | null | undefined;
  readonly automaticRoot: string | null | undefined;
}): ScopedProjectRef | null {
  if (input.primary !== undefined) return input.primary;
  if (input.projectRoot == null || input.selected.length !== 1) return null;
  const normalize = (value: string) =>
    normalizeProjectPathForComparison(value).replaceAll("\\", "/");
  const root = normalize(input.projectRoot);
  const parent = root.slice(0, root.lastIndexOf("/"));
  const scratch = input.scratchRoot == null ? null : normalize(input.scratchRoot);
  const automatic = input.automaticRoot == null ? null : normalize(input.automaticRoot);
  const parentName = parent.slice(parent.lastIndexOf("/") + 1);
  const grandparent = parent.slice(0, parent.lastIndexOf("/"));
  const nestedRuntime =
    root.slice(root.lastIndexOf("/") + 1) === "workspace" &&
    parentName.startsWith(".runtime-") &&
    parentName.length > ".runtime-".length &&
    automatic !== null &&
    grandparent === automatic;
  return (scratch !== null && (root === scratch || parent === scratch)) ||
    (automatic !== null && parent === automatic) ||
    nestedRuntime
    ? (input.selected[0] ?? null)
    : null;
}

export function threadWorkspaceOptions(input: {
  readonly primary: ScopedProjectRef;
  readonly saved: ReadonlyArray<ScopedProjectRef>;
  readonly projects: ReadonlyArray<EnvironmentProject>;
  readonly links: ReadonlyArray<PeerLinkSummary>;
  readonly environments: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly label: string;
  }>;
  readonly configs: ReadonlyMap<EnvironmentId, { readonly scratchWorkspaceRoot?: string | null }>;
}) {
  const options = new Map(
    input.saved.map((ref) => [
      scopedProjectKey(ref),
      { ref, title: String(ref.projectId), detail: String(ref.environmentId) },
    ]),
  );
  for (const link of input.links) {
    for (const workspace of link.workspaces ?? []) {
      const ref = scopeProjectRef(link.environmentId, workspace.id);
      options.set(scopedProjectKey(ref), {
        ref,
        title: workspace.title,
        detail: `${link.label} · ${workspace.workspaceRoot}`,
      });
    }
  }
  for (const project of input.projects) {
    if (
      project.archivedAt != null ||
      (project.environmentId === input.primary.environmentId &&
        project.id === input.primary.projectId) ||
      isScratchProject(project, input.configs.get(project.environmentId)?.scratchWorkspaceRoot)
    ) {
      continue;
    }
    const ref = scopeProjectRef(project.environmentId, project.id);
    const environment = input.environments.find(
      (entry) => entry.environmentId === project.environmentId,
    );
    options.set(scopedProjectKey(ref), {
      ref,
      title: project.title,
      detail: `${environment?.label ?? project.environmentId} · ${project.workspaceRoot}`,
    });
  }
  return options;
}

export const isWindowsPlatform = (platform: string): boolean => {
  return /^win(dows)?/i.test(platform);
};

function getAbsolutePathKind(value: string): "unix" | "windows" | null {
  if (isWindowsDrivePath(value) || isUncPath(value)) {
    return "windows";
  }
  if (value.startsWith("/")) {
    return "unix";
  }
  return null;
}

function preferredPathSeparator(value: string): "/" | "\\" {
  const absolutePathKind = getAbsolutePathKind(value);
  if (absolutePathKind === "windows") return "\\";
  if (absolutePathKind === "unix") return "/";
  return value.includes("\\") ? "\\" : "/";
}

export function hasTrailingPathSeparator(value: string): boolean {
  return (getAbsolutePathKind(value) === "unix" ? /\/$/ : /[\\/]$/).test(value);
}

export { isExplicitRelativePath as isExplicitRelativeProjectPath };

function splitPathSegments(value: string, separator: "/" | "\\"): string[] {
  return value.split(separator === "/" ? /\/+/ : /[\\/]+/).filter(Boolean);
}

function getLastPathSeparatorIndex(value: string): number {
  if (getAbsolutePathKind(value) === "unix") {
    return value.lastIndexOf("/");
  }
  return Math.max(value.lastIndexOf("/"), value.lastIndexOf("\\"));
}

function splitAbsolutePath(value: string): {
  root: string;
  separator: "/" | "\\";
  segments: string[];
} | null {
  if (isWindowsDrivePath(value)) {
    const root = `${value.slice(0, 2)}\\`;
    const segments = splitPathSegments(value.slice(root.length), "\\");
    return { root, separator: "\\", segments };
  }
  if (isUncPath(value)) {
    const segments = splitPathSegments(value, "\\");
    const [server, share, ...rest] = segments;
    if (!server || !share) return null;
    return {
      root: `\\\\${server}\\${share}\\`,
      separator: "\\",
      segments: rest,
    };
  }
  if (value.startsWith("/")) {
    return {
      root: "/",
      separator: "/",
      segments: splitPathSegments(value.slice(1), "/"),
    };
  }
  return null;
}

export function isFilesystemBrowseQuery(value: string, platform = ""): boolean {
  const allowWindowsPaths = isWindowsPlatform(platform);
  return (
    value.startsWith("./") ||
    value.startsWith("../") ||
    value.startsWith(".\\") ||
    value.startsWith("..\\") ||
    value.startsWith("/") ||
    value.startsWith("~/") ||
    (allowWindowsPaths && isWindowsAbsolutePath(value))
  );
}

export function isUnsupportedWindowsProjectPath(value: string, platform: string): boolean {
  return isWindowsAbsolutePath(value) && !isWindowsPlatform(platform);
}

export function resolveProjectPathForDispatch(value: string, cwd?: string | null): string {
  const trimmedValue = value.trim();
  if (!isExplicitRelativePath(trimmedValue) || !cwd) {
    return normalizeProjectPathForDispatch(trimmedValue);
  }

  const absoluteBase = splitAbsolutePath(normalizeProjectPathForDispatch(cwd));
  if (!absoluteBase) {
    return normalizeProjectPathForDispatch(trimmedValue);
  }

  const nextSegments = [...absoluteBase.segments];
  for (const segment of trimmedValue.split(/[\\/]+/)) {
    if (segment.length === 0 || segment === ".") continue;
    if (segment === "..") {
      nextSegments.pop();
      continue;
    }
    nextSegments.push(segment);
  }

  const joinedPath = nextSegments.join(absoluteBase.separator);
  return normalizeProjectPathForDispatch(
    joinedPath.length === 0 ? absoluteBase.root : `${absoluteBase.root}${joinedPath}`,
  );
}

export function findProjectByPath<T extends { workspaceRoot?: string; cwd?: string }>(
  projects: ReadonlyArray<T>,
  candidatePath: string,
): T | undefined {
  const normalizedCandidate = normalizeProjectPathForComparison(candidatePath);
  if (normalizedCandidate.length === 0) {
    return undefined;
  }
  return projects.find((project) => {
    const cwd = project.workspaceRoot ?? project.cwd;
    return cwd ? normalizeProjectPathForComparison(cwd) === normalizedCandidate : false;
  });
}

export function isScratchProject(
  project: { readonly workspaceRoot: string; readonly isScratch?: true },
  scratchWorkspaceRoot: string | null | undefined,
): boolean {
  return (
    project.isScratch === true ||
    (scratchWorkspaceRoot != null &&
      findProjectByPath([project], scratchWorkspaceRoot) !== undefined)
  );
}

export function inferProjectTitleFromPath(value: string): string {
  const normalized = normalizeProjectPathForDispatch(value);
  const absolutePath = splitAbsolutePath(normalized);
  if (absolutePath) {
    return absolutePath.segments.findLast(Boolean) ?? normalized;
  }
  const segments = normalized.split(/[/\\]/);
  return segments.findLast(Boolean) ?? normalized;
}

export function appendBrowsePathSegment(currentPath: string, segment: string): string {
  const separator = preferredPathSeparator(currentPath);
  return `${getBrowseDirectoryPath(currentPath)}${segment}${separator}`;
}

export function getBrowseLeafPathSegment(currentPath: string): string {
  const lastSeparatorIndex = getLastPathSeparatorIndex(currentPath);
  return currentPath.slice(lastSeparatorIndex + 1);
}

export function getBrowseDirectoryPath(currentPath: string): string {
  if (hasTrailingPathSeparator(currentPath)) {
    return currentPath;
  }
  const lastSeparatorIndex = getLastPathSeparatorIndex(currentPath);
  return lastSeparatorIndex < 0 ? currentPath : currentPath.slice(0, lastSeparatorIndex + 1);
}

export function ensureBrowseDirectoryPath(currentPath: string): string {
  const trimmed = currentPath.trim();
  if (trimmed.length === 0 || hasTrailingPathSeparator(trimmed)) {
    return trimmed;
  }
  return `${trimmed}${preferredPathSeparator(trimmed)}`;
}

export function getBrowseParentPath(currentPath: string): string | null {
  const trimmed = normalizeProjectPathForDispatch(currentPath);
  const absolutePath = splitAbsolutePath(trimmed);
  if (absolutePath) {
    if (absolutePath.segments.length === 0) return null;
    if (absolutePath.segments.length === 1) return absolutePath.root;
    const parentSegments = absolutePath.segments.slice(0, -1).join(absolutePath.separator);
    return `${absolutePath.root}${parentSegments}${absolutePath.separator}`;
  }

  const separator = preferredPathSeparator(currentPath);
  const lastSeparatorIndex = getLastPathSeparatorIndex(trimmed);
  if (lastSeparatorIndex < 0) return null;
  if (lastSeparatorIndex === 2 && /^[a-zA-Z]:/.test(trimmed)) {
    return `${trimmed.slice(0, 2)}${separator}`;
  }
  return trimmed.slice(0, lastSeparatorIndex + 1);
}

export function canNavigateUp(currentPath: string): boolean {
  return hasTrailingPathSeparator(currentPath) && getBrowseParentPath(currentPath) !== null;
}

export * from "./projectCommands.ts";
export * from "./projectEntities.ts";
export * from "./projectRemoval.ts";
