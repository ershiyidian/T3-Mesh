<div align="center">

# T3 Mesh

**One thread across machines. Pick up where you left off on any device.**

An independent, self-hosted fork of [T3 Code](https://github.com/pingdotgg/t3code) · Technical preview

[简体中文](./README.md) · **English**

[Quick start](#quick-start) · [Design choices](#design-choices) · [Thread handoff](#thread-handoff) · [Acknowledgments](#acknowledgments)

</div>

You start a refactor from your laptop. The code lives on your workstation. Later, with just a tablet, you want to check the tests, review the diff, and give the agent another instruction. What happens when the workstation itself needs to shut down for maintenance?

**Switching screens leaves the work running where it started. A handoff moves execution to another machine.** T3 Mesh lets you choose when to do each.

## What you can do

| Task                                                     | How T3 Mesh handles it                                                                                                                                                     |
| -------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Open yesterday’s thread on a tablet                      | Stable thread IDs and older links point to the current writer. If a link matches multiple threads, navigation stops so you don’t land in the wrong one.                    |
| Work with identically named repositories on two machines | A node and project together identify a workspace. The machine that owns the workspace handles files, commands, and Git operations.                                         |
| Look up an answer while the original machine is offline  | If the Home node received the Q&A archive, you can read it. Tool state and native agent context are unavailable in this view.                                              |
| Take a Codex machine down for maintenance                | Wait for the turn to finish, then request a planned handoff. The target validates the history and workspace. It can take over only after the source gives up write access. |

The desktop and web clients retain T3 Code’s chat, diff, and Git workflows. This repository also includes a React Native client and an Android WebView shell. **Planned handoff currently supports managed Codex sessions.** Other agents retain the features their adapters support.

## Design choices

### A link should outlive a machine

A thread keeps its logical ID when execution moves. Each handoff preserves the original reference and subsequent aliases so old bookmarks can still reach the thread. Files and processes belong to their respective machines, even when directory names match.

### Only one node writes at a time

A timeout can mean that an acknowledgment was lost. Once the source has durably recorded that it gave up write access, it cannot resume writing on its own. A retry uses the same handoff ID, and both sides check the thread, destination, and handoff generation. During a network outage, this can mean waiting for connectivity to return to avoid executing an instruction twice.

### Reading history and resuming work need different data

Home stores an archive of questions and answers. To resume work, a compute node also needs the T3 event history and the native Codex session log captured at the same turn boundary. T3 uses the events to reconstruct the work you see in the client. Codex uses its log to restore context. Prepare the workspace files separately.

See [connection and thread identity](./docs/internals/connection-runtime.md#mesh-thread-identity-and-recovery) and the [orchestration overview](./docs/internals/overview.md).

## Quick start

### Run from source

Install [Vite+](https://viteplus.dev/guide/) and use the Node.js version pinned in this repository.

```sh
git clone https://github.com/ershiyidian/T3-Mesh.git
cd T3-Mesh
vp i
vp run dev
```

Open the pairing link printed in the terminal, add a workspace, and choose a coding agent you’ve installed and signed in to. Keep the pairing link private. See [development setup](./docs/operations/development.md#first-checkout) and [provider setup](./docs/user/install.md#providers).

### Run a standalone node

If you have a T3 Mesh archive for your platform, extract it in full. From the extracted directory, run `./t3 serve` or `.\t3.exe serve` in Windows PowerShell.

The package includes the web client, resource monitor, and EasyTier. To join an existing network, put the node’s configuration in `easytier/easytier.toml` under the server’s base directory. EasyTier stays off until configured. Set up and sign in to your coding agents separately.

> Standalone startup has been verified on Windows x64. The Android shell does not yet bundle EasyTier. Use a build from this repository for Mesh features. The T3 Code website, app stores, and npm distribute upstream releases.

## Thread handoff

Use two compute nodes in the same cluster with a full-access link, valid certificates, and managed Codex enabled. Prepare the project and files on the target. Wait for the source thread to become idle and resolve pending approvals and queued work. Run the following on the **source node**, replacing the placeholders.

```sh
t3 checkpoint handoff <thread-id> <target-environment-id> <target-project-id> <handoff-id>
```

Choose a unique ID for each handoff. If the connection drops, retry with the same arguments. You can abort while the source still holds write access.

```sh
t3 checkpoint abort-handoff <thread-id> <handoff-id>
```

**Preview limitations** — The protocol has passed isolated tests. Verification of network interruptions across real machines and native Codex resumption is ongoing. Start with a disposable project and keep independent backups. A planned handoff requires the source to be online. An offline archive alone cannot resume a session.

## Acknowledgments

Thank you to **[T3 Code](https://github.com/pingdotgg/t3code)**, T3 Tools Inc., and all upstream contributors. T3 Mesh builds on your chat interface, agent adapters, event-driven orchestration, Git workflows, and cross-device clients. We’re grateful that you shared the architectural decisions and testing practices alongside the source.

Thanks to [EasyTier](https://github.com/EasyTier/EasyTier) for networking, [NATS](https://github.com/nats-io/nats-server) for messaging and coordination, and [Effect](https://github.com/Effect-TS/effect) for asynchronous work and service composition.

T3 Mesh is independently maintained. Please report fork-specific issues in [this repository](https://github.com/ershiyidian/T3-Mesh/issues). Include the client, node operating system, and reproduction steps. Remove credentials, pairing links, and private conversations before posting.

## License

T3 Mesh retains the [MIT license](./LICENSE) and the T3 Tools Inc. copyright notice. Bundled third-party components retain their own licenses.
