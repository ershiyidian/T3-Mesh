import { describe, expect, it } from "vite-plus/test";

import { EnvironmentId, ProjectId } from "@t3tools/contracts";
import { effectivePrimaryWorkspace, isScratchProject } from "./projects.ts";

describe("isScratchProject", () => {
  it.each([null, undefined])(
    "recognises a loaded scratch project when its environment offers no available root (%s)",
    (scratchWorkspaceRoot) => {
      const project = { workspaceRoot: "/remote/scratch", isScratch: true as const };

      expect(isScratchProject(project, scratchWorkspaceRoot)).toBe(true);
    },
  );
});

describe("effectivePrimaryWorkspace", () => {
  const selected = {
    environmentId: EnvironmentId.make("g20"),
    projectId: ProjectId.make("project"),
  };
  const temporary = {
    projectRoot: "C:\\T3\\scratch\\thread",
    scratchRoot: "c:\\t3\\scratch",
    automaticRoot: "C:\\T3\\auto-projects",
  };
  it("recognizes a saved single selection from an older temporary project", () => {
    expect(
      effectivePrimaryWorkspace({ ...temporary, primary: undefined, selected: [selected] }),
    ).toEqual(selected);
    expect(
      effectivePrimaryWorkspace({
        ...temporary,
        projectRoot: "C:\\T3\\auto-projects\\.runtime-abc\\workspace",
        primary: undefined,
        selected: [selected],
      }),
    ).toEqual(selected);
  });
  it("does not infer a primary for a normal project, multiple selections, or an explicit clear", () => {
    expect(
      effectivePrimaryWorkspace({
        ...temporary,
        projectRoot: "C:\\T3\\projects\\project",
        primary: undefined,
        selected: [selected],
      }),
    ).toBeNull();
    expect(
      effectivePrimaryWorkspace({
        ...temporary,
        primary: undefined,
        selected: [selected, selected],
      }),
    ).toBeNull();
    expect(
      effectivePrimaryWorkspace({ ...temporary, primary: null, selected: [selected] }),
    ).toBeNull();
  });
});
