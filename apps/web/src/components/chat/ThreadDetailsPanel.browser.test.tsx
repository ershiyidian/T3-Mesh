import {
  EnvironmentId,
  ProjectId,
  ThreadId,
  type ScopedThreadRef,
  type ThreadPullRequestLink,
  type ScopedProjectRef,
} from "@t3tools/contracts";
import { AsyncResult, Atom } from "effect/reactivity";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

const SCRATCH_ROOT = "/home/user/.t3/scratch";

const state = vi.hoisted(() => ({
  workspaceRoot: "",
  folder: "",
  pullRequests: [] as unknown[],
  configLoaded: true,
  remoteConfigLoaded: false,
  queriedThreadRefs: [] as Array<{ environmentId: string; threadId: string }>,
  primary: null as { title: string; workspaceRoot: string } | null,
}));

vi.mock(import("~/state/entities"), async (importOriginal) => ({
  ...(await importOriginal()),
  useProject: ((ref: { projectId?: string } | null) =>
    ref === null
      ? null
      : ref.projectId === "remote-project"
        ? state.primary === null
          ? null
          : { id: "remote-project", environmentId: "remote", ...state.primary, scripts: [] }
        : {
            id: "project",
            environmentId: "environment",
            title: state.workspaceRoot === SCRATCH_ROOT ? "No project" : "plain",
            workspaceRoot: state.workspaceRoot,
            scripts: [],
          }) as never,
  useProjects: (() => []) as never,
  useQuietThreadProjection: ((ref: { environmentId: string; threadId: string } | null) => {
    if (ref !== null) {
      state.queriedThreadRefs.push(ref);
    }
    return null;
  }) as never,
  useQuietThreadShell: ((ref: { environmentId: string; threadId: string } | null) => {
    if (ref !== null) {
      state.queriedThreadRefs.push(ref);
    }
    return ref === null || ref.environmentId !== "environment"
      ? null
      : {
          id: "thread",
          environmentId: "environment",
          projectId: "project",
          worktreePath: state.folder,
          branch: null,
          pullRequests: state.pullRequests,
        };
  }) as never,
  useServerConfigs: (() =>
    new Map(
      state.configLoaded
        ? [
            [
              EnvironmentId.make("environment"),
              {
                scratchWorkspaceRoot: SCRATCH_ROOT,
                environment: { capabilities: { pullRequests: true } },
              },
            ],
            ...(state.remoteConfigLoaded
              ? ([
                  [
                    EnvironmentId.make("remote"),
                    {
                      scratchWorkspaceRoot: "/remote-scratch",
                      environment: { capabilities: { pullRequests: true } },
                    },
                  ],
                ] as const)
              : []),
          ]
        : [],
    )) as never,
}));
vi.mock(import("./usePrimaryWorkspace"), async (importOriginal) => {
  const actual = await importOriginal();
  return {
    ...actual,
    usePrimaryWorkspace: ((_ownerId: unknown, ref: { projectId?: string } | null) =>
      ref !== null && ref.projectId === "remote-project" && state.primary !== null
        ? {
            connected: true,
            project: {
              id: "remote-project",
              environmentId: "remote",
              ...state.primary,
              scripts: [],
            },
          }
        : { connected: false, project: null }) as never,
  };
});
vi.mock("./OpenInPicker", () => ({
  OpenInPicker: ({ openInCwd }: { openInCwd: string }) => (
    <span data-testid="open-in-picker">{openInCwd}</span>
  ),
}));
// Neither folder is a repository, which is what the server reports for both.
vi.mock(import("~/state/vcs"), async (importOriginal) => {
  const actual = await importOriginal();
  const notARepo = Atom.make(
    AsyncResult.success({
      isRepo: false,
      hasPrimaryRemote: false,
      isDefaultRef: false,
      refName: null,
      hasWorkingTreeChanges: false,
      workingTree: { files: [], insertions: 0, deletions: 0 },
      hasUpstream: false,
      aheadCount: 0,
      behindCount: 0,
      aheadOfDefaultCount: 0,
      pr: null,
    }),
  );
  return {
    ...actual,
    vcsEnvironment: { ...actual.vcsEnvironment, status: (() => notARepo) as never },
  };
});

import { render } from "../../../test/render";
import { useRightPanelStore } from "../../rightPanelStore";
import { PopoverCreateHandle } from "../ui/popover";
import { ChatCanvasContext } from "./ChatCanvasContext";
import { resolveChatCanvasLayout } from "./chatCanvasLayout";
import { ThreadDetailsPanel } from "./ThreadDetailsPanel";

const threadRef: ScopedThreadRef = {
  environmentId: EnvironmentId.make("environment"),
  threadId: ThreadId.make("thread"),
};
const container = { width: 1200, height: 800 };
const placement = { x: 908, y: 0, right: 12, width: 280, height: 400 } as const;
const linkedPullRequest: ThreadPullRequestLink = {
  host: "github.com",
  repository: "pingdotgg/t3code",
  number: 27513,
  url: "https://github.com/pingdotgg/t3code/pull/27513",
  source: "manual",
  linkedAt: "2026-10-30T00:00:00.000Z",
  snapshot: null,
  stack: null,
};

function setup(input: {
  workspaceRoot: string;
  folder: string;
  pullRequests?: ThreadPullRequestLink[];
  configLoaded?: boolean;
  remoteConfigLoaded?: boolean;
}) {
  state.configLoaded = input.configLoaded ?? true;
  state.remoteConfigLoaded = input.remoteConfigLoaded ?? false;
  state.queriedThreadRefs = [];
  state.primary = null;
  state.workspaceRoot = input.workspaceRoot;
  state.folder = input.folder;
  state.pullRequests = input.pullRequests ?? [];
  useRightPanelStore.setState({ threadPanelVisibilityByThreadKey: {} });
  const anchor = document.createElement("div");
  document.body.append(anchor);
  return {
    anchor: { current: anchor },
    handle: PopoverCreateHandle(),
    [Symbol.dispose]: () => anchor.remove(),
  };
}

function Panel({
  fixture,
  primaryWorkspace,
  showOpenInPicker = false,
}: {
  fixture: ReturnType<typeof setup>;
  primaryWorkspace?: ScopedProjectRef;
  showOpenInPicker?: boolean;
}) {
  const noop = () => {};
  const scriptResult = async () => ({ ok: true }) as never;
  return (
    <ChatCanvasContext
      value={{
        container,
        lane: { padding: 48, minChatWidth: 640 },
        layout: resolveChatCanvasLayout({ container, preview: null }),
        previewKey: null,
        registerTimeline: noop,
        measureDetailsCard: noop,
        detailsCardTopInset: 0,
        preferredDetailsCard: placement,
        detailsCardPlacement: placement,
      }}
    >
      <ThreadDetailsPanel
        anchor={fixture.anchor}
        handle={fixture.handle}
        environmentId={threadRef.environmentId}
        threadId={threadRef.threadId}
        projectId={ProjectId.make("project")}
        composerDraftTarget={threadRef}
        worktreePath={state.folder}
        {...(primaryWorkspace === undefined ? {} : { primaryWorkspace })}
        isServerThread
        activeProjectName={state.workspaceRoot === SCRATCH_ROOT ? "No project" : "plain"}
        activeProjectScripts={undefined}
        preferredScriptId={null}
        keybindings={[]}
        availableEditors={[]}
        showOpenInPicker={showOpenInPicker}
        openInShortcutEnabled={false}
        gitCwd={state.folder}
        workspaceMutationId={null}
        isGitRepo={false}
        envLocked
        availableEnvironments={[]}
        onEnvModeChange={noop}
        envMode="local"
        startFromOrigin={false}
        onStartFromOriginChange={noop}
        onComposerFocusRequest={noop}
        onRunProjectScript={noop}
        onAddProjectScript={scriptResult}
        onUpdateProjectScript={scriptResult}
        onDeleteProjectScript={scriptResult}
        usage={{} as never}
      />
    </ChatCanvasContext>
  );
}

it("shows the selected primary workspace instead of the temporary execution folder", async () => {
  using fixture = setup({
    workspaceRoot: "/auto-projects/example",
    folder: "/auto-projects/example",
  });
  state.primary = { title: "Remote project", workspaceRoot: "/work/remote-project" };
  await using _screen = await render(
    <Panel
      fixture={fixture}
      primaryWorkspace={{
        environmentId: EnvironmentId.make("remote"),
        projectId: ProjectId.make("remote-project"),
      }}
    />,
  );
  await expect.element(page.getByText("/work/remote-project")).toBeVisible();
  await expect.element(page.getByText("/auto-projects/example")).not.toBeInTheDocument();
  await expect
    .element(page.getByRole("button", { name: "Initialize Git" }))
    .not.toBeInTheDocument();
});

it("does not offer the temporary folder while the primary workspace is unavailable", async () => {
  using fixture = setup({
    workspaceRoot: "/auto-projects/example",
    folder: "/auto-projects/example",
  });
  await using _screen = await render(
    <Panel
      fixture={fixture}
      primaryWorkspace={{
        environmentId: EnvironmentId.make("remote"),
        projectId: ProjectId.make("remote-project"),
      }}
      showOpenInPicker
    />,
  );
  await expect.element(page.getByTestId("open-in-picker")).not.toBeInTheDocument();
});

it("offers no git controls in a No project thread, but shows its linked pull request", async () => {
  using fixture = setup({
    workspaceRoot: SCRATCH_ROOT,
    folder: `${SCRATCH_ROOT}/thread`,
    pullRequests: [linkedPullRequest],
  });
  await using _screen = await render(<Panel fixture={fixture} />);
  await expect.element(page.getByText("#27513")).toBeVisible();
  await expect
    .element(page.getByRole("button", { name: "Initialize Git" }))
    .not.toBeInTheDocument();
});

it("shows a linked pull request in a folder that is not a git repository", async () => {
  using fixture = setup({
    workspaceRoot: "/work/plain",
    folder: "/work/plain",
    pullRequests: [linkedPullRequest],
  });
  await using _screen = await render(<Panel fixture={fixture} />);
  await expect.element(page.getByRole("region", { name: "Workspace" })).toBeVisible();
  await expect.element(page.getByText("#27513")).toBeVisible();
  await expect.element(page.getByRole("button", { name: "Initialize Git" })).toBeVisible();
});

it("offers no Initialize Git before the server config says where No project lives", async () => {
  using fixture = setup({
    workspaceRoot: SCRATCH_ROOT,
    folder: `${SCRATCH_ROOT}/thread`,
    configLoaded: false,
  });
  await using _screen = await render(<Panel fixture={fixture} />);
  await expect.element(page.getByRole("region", { name: "Workspace" })).toBeVisible();
  await expect
    .element(page.getByRole("button", { name: "Initialize Git" }))
    .not.toBeInTheDocument();
});

it("queries thread shell and projection on the thread owner environment even when git operates on a remote primary workspace", async () => {
  using fixture = setup({
    workspaceRoot: "/auto-projects/example",
    folder: "/auto-projects/example",
    remoteConfigLoaded: true,
  });
  state.primary = { title: "Remote project", workspaceRoot: "/work/remote-project" };
  await using _screen = await render(
    <Panel
      fixture={fixture}
      primaryWorkspace={{
        environmentId: EnvironmentId.make("remote"),
        projectId: ProjectId.make("remote-project"),
      }}
    />,
  );
  await expect.element(page.getByRole("button", { name: "Initialize Git" })).toBeVisible();
  expect(state.queriedThreadRefs.length).toBeGreaterThan(0);
  expect(state.queriedThreadRefs.every((ref) => ref.environmentId === "environment")).toBe(true);
});
