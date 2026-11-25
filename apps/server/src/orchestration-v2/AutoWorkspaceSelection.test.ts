// @effect-diagnostics nodeBuiltinImport:off
import { describe, expect, it } from "vite-plus/test";
import * as NodePath from "node:path";
import { EnvironmentId, ProjectId } from "@t3tools/contracts";
import { promotedWorkspace } from "./AutoWorkspaceSelection.ts";
import { isAutomaticProjectRoot } from "../project/ManagedProjectFolders.ts";

const remote = { environmentId: EnvironmentId.make("remote"), projectId: ProjectId.make("repo") };
const other = { environmentId: EnvironmentId.make("other"), projectId: ProjectId.make("repo") };
const baseDir = NodePath.resolve("/test/t3");
const select = (overrides: Partial<Parameters<typeof promotedWorkspace>[0]> = {}) =>
  promotedWorkspace({
    baseDir,
    projectRoot: NodePath.join(baseDir, "scratch", "thread"),
    current: undefined,
    selected: [remote],
    path: NodePath,
    ...overrides,
  });

describe("automatic primary workspace", () => {
  it("promotes one selected workspace from a temporary project", () => {
    expect(select()).toEqual(remote);
    expect(select({ projectRoot: NodePath.join(baseDir, "auto-projects", "name") })).toEqual(
      remote,
    );
    expect(
      select({ projectRoot: NodePath.join(baseDir, "auto-projects", ".runtime-abc", "workspace") }),
    ).toEqual(remote);
    expect(
      isAutomaticProjectRoot(
        baseDir,
        NodePath.join(baseDir, "auto-projects", ".runtime-abc", "workspace"),
        NodePath,
      ),
    ).toBe(true);
    expect(select({ projectRoot: NodePath.join(baseDir, "scratch") })).toEqual(remote);
  });

  it("does not replace a real project or guess between several workspaces", () => {
    expect(select({ projectRoot: NodePath.join(baseDir, "projects", "name") })).toBeUndefined();
    expect(select({ selected: [remote, other] })).toBeUndefined();
    expect(select({ selected: [] })).toBeUndefined();
    for (const candidate of [
      NodePath.join(baseDir, "auto-projects", "other", "workspace"),
      NodePath.join(baseDir, "auto-projects", ".runtime-", "workspace"),
      NodePath.join(baseDir, "auto-projects", ".runtime-abc", "other"),
    ]) {
      expect(select({ projectRoot: candidate })).toBeUndefined();
      expect(isAutomaticProjectRoot(baseDir, candidate, NodePath)).toBe(false);
    }
  });

  it("retains the selected primary while present and clears it when removed", () => {
    expect(select({ current: remote, selected: [other, remote] })).toEqual(remote);
    expect(select({ current: remote, selected: [other] })).toBeNull();
  });
});
