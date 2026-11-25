import { EnvironmentId, ProjectId } from "@t3tools/contracts";
import { expect, it, vi } from "vite-plus/test";
import { render } from "../../../test/render";

vi.mock("../../state/entities", () => ({
  useProject: () => ({ id: "remote-project", title: "Old", workspaceRoot: "/old" }),
}));
vi.mock("../../state/environments", () => ({
  useEnvironment: () => ({ label: "Remote", connection: { phase: "disconnected" } }),
}));
vi.mock("../../state/session", () => ({ useEnvironmentScope: () => true }));
vi.mock("../../state/peerLinks", () => ({
  useLinkedEnvironments: () => new Map(),
  peerLinkEnvironment: { readProject: () => "peer-query" },
}));
vi.mock("../../state/query", () => ({
  useEnvironmentQuery: (query: unknown) => ({
    error: null,
    data:
      query === null
        ? null
        : {
            project: { id: "remote-project", title: "Current", workspaceRoot: "/current" },
            remoteOpenTargets: [{ kind: "easytier", host: "10.1.2.3" }],
          },
  }),
}));

import { usePrimaryWorkspace } from "./usePrimaryWorkspace";

function Primary() {
  const primary = usePrimaryWorkspace(EnvironmentId.make("local"), {
    environmentId: EnvironmentId.make("remote"),
    projectId: ProjectId.make("remote-project"),
  });
  return (
    <div>
      {primary.project?.workspaceRoot} · {primary.remoteTarget?.host}
    </div>
  );
}

it("uses the linked peer when a direct connection has gone offline", async () => {
  await using screen = await render(<Primary />);
  expect(screen.container.textContent).toContain("/current · 10.1.2.3");
});
