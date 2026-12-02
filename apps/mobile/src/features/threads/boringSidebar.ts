import { isScratchProject } from "@t3tools/client-runtime/state/projects";
import type { EnvironmentProject } from "@t3tools/client-runtime/state/shell";

import { scopedProjectKey } from "../../lib/scopedEntities";
import type { HomeProjectScope } from "../home/homeThreadList";
import type {
  ThreadListV2ListItem,
  ThreadListV2ThreadListItem,
} from "./threadListV2";

export const NO_PROJECT_FOLDER_KEY = "__t3_no_project__";

export interface BoringSidebarProjectHeaderItem {
  readonly type: "v2-project-header";
  readonly key: string;
  readonly scopeKey: string;
  readonly title: string;
  readonly count: number;
  readonly collapsed: boolean;
  readonly project: EnvironmentProject | null;
  readonly isScratch: boolean;
}

export interface BoringSidebarFolderThreadItem {
  readonly type: "v2-folder-thread";
  readonly key: string;
  readonly threadItem: ThreadListV2ThreadListItem;
  readonly multiline: boolean;
}

export type BoringSidebarListItem =
  | ThreadListV2ListItem
  | BoringSidebarProjectHeaderItem
  | BoringSidebarFolderThreadItem;

export function isBoringSidebarProjectHeaderItem(value: {
  readonly type: string;
}): value is BoringSidebarProjectHeaderItem {
  return value.type === "v2-project-header";
}

export function isBoringSidebarFolderThreadItem(value: {
  readonly type: string;
}): value is BoringSidebarFolderThreadItem {
  return value.type === "v2-folder-thread";
}

/**
 * Transforms a flat ThreadListV2 item sequence into project-grouped folders:
 * - Pending & pinned threads stay at the top.
 * - Active non-pinned threads are grouped by project scope in order of most recent activity.
 * - Working, snoozed, and settled shelves stay below the project folders.
 */
export function buildBoringSidebarItems(input: {
  readonly items: readonly ThreadListV2ListItem[];
  readonly projectScopes: readonly HomeProjectScope[];
  readonly projectByKey: ReadonlyMap<string, EnvironmentProject>;
  readonly collapsedProjectGroups: ReadonlySet<string>;
  readonly multilineRows: boolean;
  readonly noProjectLabel: string;
}): BoringSidebarListItem[] {
  const scopeByProjectKey = new Map<string, HomeProjectScope>();
  for (const scope of input.projectScopes) {
    for (const ref of scope.projectRefs) {
      scopeByProjectKey.set(scopedProjectKey(ref.environmentId, ref.projectId), scope);
    }
  }

  const topItems: ThreadListV2ListItem[] = [];
  const activeThreads: ThreadListV2ThreadListItem[] = [];
  const trailingItems: ThreadListV2ListItem[] = [];

  let inTrailingShelves = false;
  for (const entry of input.items) {
    if (inTrailingShelves) {
      trailingItems.push(entry);
      continue;
    }
    if (
      entry.type === "v2-working-shelf" ||
      entry.type === "v2-snoozed-shelf" ||
      entry.type === "v2-settled-shelf"
    ) {
      inTrailingShelves = true;
      trailingItems.push(entry);
      continue;
    }
    if (entry.type === "v2-pending") {
      topItems.push(entry);
      continue;
    }
    if (entry.type === "v2-thread") {
      if (entry.item.pinned) {
        topItems.push(entry);
      } else {
        activeThreads.push(entry);
      }
    }
  }

  interface FolderBucket {
    readonly scopeKey: string;
    readonly title: string;
    readonly project: EnvironmentProject | null;
    readonly isScratch: boolean;
    readonly threads: ThreadListV2ThreadListItem[];
  }

  const bucketsByKey = new Map<string, FolderBucket>();
  const orderedBuckets: FolderBucket[] = [];

  for (const threadEntry of activeThreads) {
    const thread = threadEntry.item.thread;
    const projKey = scopedProjectKey(thread.environmentId, thread.projectId);
    const scope = scopeByProjectKey.get(projKey);
    const project = scope?.representative ?? input.projectByKey.get(projKey) ?? null;
    const isScratch =
      project === null ||
      isScratchProject(project, undefined) ||
      project.workspaceRoot.trim() === "" ||
      scope?.key === "scratch";
    const scopeKey = isScratch ? NO_PROJECT_FOLDER_KEY : (scope?.key ?? projKey);
    const title = isScratch
      ? input.noProjectLabel
      : (scope?.title ?? project?.title ?? input.noProjectLabel);

    let bucket = bucketsByKey.get(scopeKey);
    if (!bucket) {
      bucket = {
        scopeKey,
        title,
        project: isScratch ? null : project,
        isScratch,
        threads: [],
      };
      bucketsByKey.set(scopeKey, bucket);
      orderedBuckets.push(bucket);
    }
    bucket.threads.push(threadEntry);
  }

  const folderItems: BoringSidebarListItem[] = [];
  for (const bucket of orderedBuckets) {
    const collapsed = input.collapsedProjectGroups.has(bucket.scopeKey);
    folderItems.push({
      type: "v2-project-header",
      key: `v2-project-header:${bucket.scopeKey}`,
      scopeKey: bucket.scopeKey,
      title: bucket.title,
      count: bucket.threads.length,
      collapsed,
      project: bucket.project,
      isScratch: bucket.isScratch,
    });
    if (!collapsed) {
      for (const threadItem of bucket.threads) {
        folderItems.push({
          type: "v2-folder-thread",
          key: threadItem.key,
          threadItem,
          multiline: input.multilineRows,
        });
      }
    }
  }

  return [...topItems, ...folderItems, ...trailingItems];
}
