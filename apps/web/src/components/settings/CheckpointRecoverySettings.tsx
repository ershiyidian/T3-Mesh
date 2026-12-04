import { useState } from "react";
import { useNavigate } from "@tanstack/react-router";
import { T, Var, useGT } from "gt-react";
import { AsyncResult } from "effect/reactivity";
import type {
  EnvironmentId,
  MeshCheckpointBackup,
  ProjectId,
  ScopedThreadRef,
} from "@t3tools/contracts";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import { requestConfirmDialog } from "../../confirmDialog";
import { buildThreadRouteParams } from "../../threadRoutes";
import { useProjects, useQuietThreadShell } from "../../state/entities";
import { useEnvironments } from "../../state/environments";
import { meshCheckpointEnvironment, useCheckpointEnvironments } from "../../state/meshCheckpoints";
import { useEnvironmentQuery } from "../../state/query";
import { useAtomCommand } from "../../state/use-atom-command";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogClose,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { Spinner } from "../ui/spinner";
import { toastManager } from "../ui/toast";
import { FoldedSettingsSection } from "./FoldedSettingsSection";
import { SettingsRow } from "./settingsLayout";

export function CheckpointRecoverySettings({
  source,
}: {
  readonly source?: ScopedThreadRef | undefined;
}) {
  const gt = useGT();
  const { environments } = useEnvironments();
  const connected = useCheckpointEnvironments(
    environments.filter(
      (item) =>
        item.connection.phase === "connected" && item.environmentId !== source?.environmentId,
    ),
  );
  if (connected.length === 0) return null;
  return (
    <FoldedSettingsSection
      key={source ? JSON.stringify([source.environmentId, source.threadId]) : "all"}
      id="session-backups"
      title={gt("Session backups")}
      defaultOpen={source !== undefined}
    >
      <CheckpointRecoveryList
        source={source}
        nodes={connected}
        sourceLabels={
          new Map(environments.map(({ environmentId, label }) => [environmentId, label]))
        }
      />
    </FoldedSettingsSection>
  );
}

function CheckpointRecoveryList({
  nodes,
  sourceLabels,
  source,
}: {
  readonly nodes: ReadonlyArray<{ readonly environmentId: EnvironmentId; readonly label: string }>;
  readonly sourceLabels: ReadonlyMap<EnvironmentId, string>;
  readonly source?: ScopedThreadRef | undefined;
}) {
  const gt = useGT();
  const [selected, setSelected] = useState<EnvironmentId | null>(null);
  const environment = nodes.find((node) => node.environmentId === selected) ?? nodes[0];
  const environmentId = environment?.environmentId ?? null;
  const list = useEnvironmentQuery(
    environmentId === null
      ? null
      : meshCheckpointEnvironment.backups({ environmentId, input: null }),
  );
  const backups = source
    ? (list.data?.filter(
        (backup) =>
          backup.sourceEnvironmentId === source.environmentId &&
          backup.sourceThreadId === source.threadId,
      ) ?? null)
    : list.data;
  const [chosen, setChosen] = useState<{
    environmentId: EnvironmentId;
    backup: MeshCheckpointBackup;
  } | null>(null);
  const [forkOpen, setForkOpen] = useState(false);
  const sourceShell = useQuietThreadShell(source ?? null);
  const dateFormat = new Intl.DateTimeFormat(undefined, {
    dateStyle: "medium",
    timeStyle: "short",
  });
  return (
    <>
      <SettingsRow
        title={gt("Backup environment")}
        control={
          environment ? (
            <div className="flex items-center gap-2">
              <Select value={environmentId} onValueChange={setSelected}>
                <SelectTrigger size="sm" aria-label={gt("Backup environment")}>
                  <SelectValue>{environment.label}</SelectValue>
                </SelectTrigger>
                <SelectPopup>
                  {nodes.map((node) => (
                    <SelectItem key={node.environmentId} value={node.environmentId}>
                      {node.label}
                    </SelectItem>
                  ))}
                </SelectPopup>
              </Select>
              <Button size="sm" variant="outline" onClick={list.refresh} disabled={list.isPending}>
                <T>Refresh</T>
              </Button>
            </div>
          ) : null
        }
      />
      {source && environmentId !== null ? (
        <SettingsRow
          title={sourceShell?.title ?? gt("Replicated Mesh conversation")}
          description={
            <T>
              Fork and continue this offline node&apos;s replicated conversation on{" "}
              <Var>{environment?.label ?? gt("this environment")}</Var> with automatic split-brain
              epoch fencing.
            </T>
          }
          control={
            <Button size="sm" onClick={() => setForkOpen(true)}>
              <T>Take over session</T>
            </Button>
          }
        />
      ) : null}
      {list.error ? (
        <div className="px-4 py-3 text-sm text-destructive" role="alert">
          {list.error}
        </div>
      ) : backups === null ? (
        <div className="px-4 py-3">
          <Spinner aria-label={gt("Loading")} />
        </div>
      ) : backups.length === 0 ? (
        <div className="px-4 py-3 text-sm text-muted-foreground">
          <T>No session backups on this environment.</T>
        </div>
      ) : environmentId !== null ? (
        backups.map((backup) => (
          <SettingsRow
            key={backup.id}
            title={backup.title}
            description={
              <span>
                {sourceLabels.get(backup.sourceEnvironmentId) ?? gt("Another environment")} ·{" "}
                {dateFormat.format(backup.receivedAt)}
              </span>
            }
            control={
              <Button
                size="sm"
                variant="outline"
                onClick={() => setChosen({ environmentId, backup })}
              >
                <T>Continue</T>
              </Button>
            }
          />
        ))
      ) : null}
      {chosen && chosen.environmentId === environmentId ? (
        <RestoreCheckpointDialog
          key={chosen.backup.id}
          {...chosen}
          onClose={() => setChosen(null)}
          onDiscarded={list.refresh}
        />
      ) : null}
      {forkOpen && source && environmentId !== null ? (
        <ForkOfflineThreadDialog
          environmentId={environmentId}
          source={source}
          title={sourceShell?.title ?? gt("Offline conversation")}
          onClose={() => setForkOpen(false)}
        />
      ) : null}
    </>
  );
}

function ForkOfflineThreadDialog({
  environmentId,
  source,
  title,
  onClose,
}: {
  readonly environmentId: EnvironmentId;
  readonly source: ScopedThreadRef;
  readonly title: string;
  readonly onClose: () => void;
}) {
  const gt = useGT();
  const navigate = useNavigate();
  const projects = useProjects().filter((project) => project.environmentId === environmentId);
  const [projectId, setProjectId] = useState<ProjectId | null>(() => projects[0]?.id ?? null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const project = projects.find((item) => item.id === projectId) ?? projects[0];
  const forkOffline = useAtomCommand(meshCheckpointEnvironment.forkOffline, {
    reportFailure: false,
  });

  async function handleFork() {
    if (!project || pending) return;
    setPending(true);
    setError(null);
    const result = await forkOffline({
      environmentId,
      input: {
        originEnvironmentId: source.environmentId,
        sourceThreadId: source.threadId,
        projectId: project.id,
        fenceSourceThread: true,
      },
    });
    setPending(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      setError(cause instanceof Error ? cause.message : gt("Could not take over the offline session."));
      return;
    }
    await navigate({
      to: "/$environmentId/$threadId",
      params: buildThreadRouteParams({ environmentId, threadId: result.value.threadId }),
    });
    onClose();
  }

  return (
    <Dialog open onOpenChange={(open) => !open && !pending && onClose()}>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>{title}</DialogTitle>
          <DialogDescription>
            <T>
              Choose the project on this online environment where the replicated conversation should
              continue.
            </T>
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <div className="space-y-2">
            <Select
              value={project?.id ?? null}
              onValueChange={setProjectId}
              disabled={pending || projects.length === 0}
            >
              <SelectTrigger aria-label={gt("Target project")}>
                <SelectValue>{project?.title ?? gt("Choose a project")}</SelectValue>
              </SelectTrigger>
              <SelectPopup>
                {projects.map((item) => (
                  <SelectItem key={item.id} value={item.id} label={item.title}>
                    <span className="block">{item.title}</span>
                    <span className="block truncate text-xs text-muted-foreground">
                      {item.workspaceRoot}
                    </span>
                  </SelectItem>
                ))}
              </SelectPopup>
            </Select>
            {projects.length === 0 ? (
              <p className="text-sm text-muted-foreground">
                <T>Add a project on this environment to continue.</T>
              </p>
            ) : null}
            {error ? (
              <p role="alert" className="text-sm text-destructive">
                {error}
              </p>
            ) : null}
          </div>
        </DialogPanel>
        <DialogFooter>
          <DialogClose render={<Button variant="outline" disabled={pending} />}>
            <T>Cancel</T>
          </DialogClose>
          <Button disabled={!project || pending} onClick={() => void handleFork()}>
            {pending ? <Spinner aria-hidden /> : null}
            <T>Take over session</T>
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

function RestoreCheckpointDialog({
  environmentId,
  backup,
  onClose,
  onDiscarded,
}: {
  readonly environmentId: EnvironmentId;
  readonly backup: MeshCheckpointBackup;
  readonly onClose: () => void;
  readonly onDiscarded: () => void;
}) {
  const gt = useGT();
  const navigate = useNavigate();
  const projects = useProjects().filter((project) => project.environmentId === environmentId);
  const [projectId, setProjectId] = useState<ProjectId | null>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const project = projects.find((item) => item.id === projectId);
  const restore = useAtomCommand(meshCheckpointEnvironment.restore, { reportFailure: false });
  const discard = useAtomCommand(meshCheckpointEnvironment.discard, { reportFailure: false });

  async function continueSession() {
    if (!project || pending) return;
    setPending(true);
    setError(null);
    const result = await restore({
      environmentId,
      input: { id: backup.id, projectId: project.id },
    });
    setPending(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      setError(cause instanceof Error ? cause.message : gt("The session could not be restored."));
      return;
    }
    await navigate({
      to: "/$environmentId/$threadId",
      params: buildThreadRouteParams({ environmentId, threadId: result.value.threadId }),
    });
    onClose();
  }

  async function deleteBackup() {
    if (pending) return;
    const message = gt("Delete the backup of {title}?", { title: backup.title });
    if (
      !(await (requestConfirmDialog(message, { variant: "destructive" }) ??
        Promise.resolve(window.confirm(message))))
    )
      return;
    setPending(true);
    const result = await discard({ environmentId, input: backup.id });
    setPending(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      toastManager.add({
        type: "error",
        title: gt("Could not delete the backup"),
        description: cause instanceof Error ? cause.message : undefined,
      });
      return;
    }
    onDiscarded();
    onClose();
  }

  return (
    <Dialog open onOpenChange={(open) => !open && !pending && onClose()}>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>{backup.title}</DialogTitle>
          <DialogDescription>
            <T>Choose the project where you want to continue this session.</T>
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <div className="space-y-2">
            <Select
              value={projectId}
              onValueChange={setProjectId}
              disabled={pending || projects.length === 0}
            >
              <SelectTrigger aria-label={gt("Target project")}>
                <SelectValue>{project?.title ?? gt("Choose a project")}</SelectValue>
              </SelectTrigger>
              <SelectPopup>
                {projects.map((item) => (
                  <SelectItem key={item.id} value={item.id} label={item.title}>
                    <span className="block">{item.title}</span>
                    <span className="block truncate text-xs text-muted-foreground">
                      {item.workspaceRoot}
                    </span>
                  </SelectItem>
                ))}
              </SelectPopup>
            </Select>
            {projects.length === 0 ? (
              <p className="text-sm text-muted-foreground">
                <T>Add a project on this environment to continue.</T>
              </p>
            ) : null}
            {error ? (
              <p role="alert" className="text-sm text-destructive">
                {error}
              </p>
            ) : null}
          </div>
        </DialogPanel>
        <DialogFooter>
          <Button
            className="me-auto"
            variant="ghost"
            disabled={pending}
            onClick={() => void deleteBackup()}
          >
            <T>Delete backup</T>
          </Button>
          <DialogClose render={<Button variant="outline" disabled={pending} />}>
            <T>Cancel</T>
          </DialogClose>
          <Button disabled={!project || pending} onClick={() => void continueSession()}>
            {pending ? <Spinner aria-hidden /> : null}
            <T>Continue session</T>
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}
