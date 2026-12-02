import { describe, expect, it } from "vite-plus/test";
import type { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import type {
  EnvironmentProject,
  EnvironmentThreadShell,
} from "@t3tools/client-runtime/state/shell";

import { buildBoringSidebarItems, NO_PROJECT_FOLDER_KEY } from "./boringSidebar";
import type { ThreadListV2ListItem, ThreadListV2ThreadListItem } from "./threadListV2";

const envId = "env-1" as EnvironmentId;

function makeProject(id: string, title: string, isScratch = false): EnvironmentProject {
  return {
    environmentId: envId,
    id: id as ProjectId,
    title,
    workspaceRoot: isScratch ? "" : `/repo/${id}`,
    scratch: isScratch,
    createdAt: "2026-12-01T00:00:00.000Z",
    updatedAt: "2026-12-01T00:00:00.000Z",
    scripts: [],
    memories: [],
    faviconPath: null,
    projectIcon: null,
  } as unknown as EnvironmentProject;
}

function makeThreadItem(id: string, projectId: string, pinned = false): ThreadListV2ThreadListItem {
  const thread = {
    environmentId: envId,
    id: id as ThreadId,
    projectId: projectId as ProjectId,
    title: `Thread ${id}`,
    createdAt: "2026-12-01T00:00:00.000Z",
    updatedAt: "2026-12-01T00:00:00.000Z",
    archivedAt: null,
    pinnedAt: pinned ? "2026-12-01T00:00:00.000Z" : null,
    runtime: null,
    modelSelection: { instanceId: "codex" },
  } as unknown as EnvironmentThreadShell;
  return {
    type: "v2-thread",
    key: `v2-thread:${envId}:${id}`,
    item: {
      thread,
      variant: "card",
      snoozed: false,
      pinned,
      wokeAt: null,
      isLast: false,
    },
    snoozeWakeLabelText: undefined,
    timeLabel: "1h",
    snoozePresetMinute: undefined,
    showTrailingDivider: false,
    hasQueuedMessages: false,
    canMoveUp: false,
    canMoveDown: false,
  };
}

describe("buildBoringSidebarItems", () => {
  it("keeps pinned at top, groups active threads by project, and keeps shelves below", () => {
    const projA = makeProject("proj-a", "T3-Mesh");
    const projB = makeProject("proj-b", "ViCoR");
    const scratch = makeProject("proj-s", "Scratch", true);
    const projectByKey = new Map<string, EnvironmentProject>([
      [`${envId}:proj-a`, projA],
      [`${envId}:proj-b`, projB],
      [`${envId}:proj-s`, scratch],
    ]);

    const items: ThreadListV2ListItem[] = [
      makeThreadItem("t-pin", "proj-b", true),
      makeThreadItem("t-a1", "proj-a", false),
      makeThreadItem("t-b1", "proj-b", false),
      makeThreadItem("t-a2", "proj-a", false),
      makeThreadItem("t-s1", "proj-s", false),
      {
        type: "v2-settled-shelf",
        key: "v2-settled-shelf",
        count: 1,
        expanded: false,
        disabled: false,
      },
    ];

    const result = buildBoringSidebarItems({
      items,
      projectScopes: [],
      projectByKey,
      collapsedProjectGroups: new Set([`${envId}:proj-b`]),
      multilineRows: false,
      noProjectLabel: "无项目",
    });

    expect(result.map((entry) => entry.type)).toEqual([
      "v2-thread", // pinned stays at top
      "v2-project-header", // proj-a (expanded)
      "v2-folder-thread", // t-a1
      "v2-folder-thread", // t-a2
      "v2-project-header", // proj-b (collapsed)
      "v2-project-header", // no project (expanded)
      "v2-folder-thread", // t-s1
      "v2-settled-shelf", // shelves stay at bottom
    ]);
    const noProjHeader = result[5];
    expect(noProjHeader?.type).toBe("v2-project-header");
    if (noProjHeader?.type === "v2-project-header") {
      expect(noProjHeader.scopeKey).toBe(NO_PROJECT_FOLDER_KEY);
      expect(noProjHeader.title).toBe("无项目");
    }
  });
});
