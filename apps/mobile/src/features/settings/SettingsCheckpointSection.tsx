import { useState } from "react";
import { StackActions, useNavigation } from "@react-navigation/native";
import { T, useGT } from "gt-react-native";
import { AsyncResult } from "effect/reactivity";
import type {
  EnvironmentId,
  MeshCheckpointBackup,
  ProjectId,
  ScopedThreadRef,
  ThreadId,
} from "@t3tools/contracts";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import { AppText as Text } from "../../components/ui/AppText";
import * as Dialog from "../../components/ui/Dialog";
import { ListActionRow } from "../../components/ui/ListActionRow";
import { ListChoiceRow } from "../../components/ui/ListChoiceRow";
import { useProjects } from "../../state/entities";
import { meshCheckpointEnvironment, useCheckpointAccess } from "../../state/meshCheckpoints";
import { useEnvironmentQuery } from "../../state/query";
import { useAtomCommand } from "../../state/use-atom-command";
import { SettingsSection } from "./components/SettingsSection";

export function SettingsCheckpointSection({
  environmentId,
  connected,
  threadId,
  source,
}: {
  readonly environmentId: EnvironmentId;
  readonly connected: boolean;
  readonly threadId?: ThreadId | undefined;
  readonly source?: ScopedThreadRef | undefined;
}) {
  const gt = useGT();
  const allowed = useCheckpointAccess(environmentId);
  const [expanded, setExpanded] = useState(false);
  if (!connected || !allowed) {
    return threadId || source ? (
      <Text className="px-2 text-sm text-foreground-muted">
        {connected ? (
          gt("This connection does not have permission to manage the environment.")
        ) : (
          <T>Connect this environment to manage it.</T>
        )}
      </Text>
    ) : null;
  }
  return threadId ? (
    <BackupTargetChoices key={threadId} environmentId={environmentId} threadId={threadId} />
  ) : source ? (
    <SettingsSection title={gt("Session backups")}>
      <ReceivedBackups environmentId={environmentId} source={source} />
    </SettingsSection>
  ) : (
    <SettingsSection>
      <ListActionRow
        label={gt("Session backups")}
        onPress={() => setExpanded((current) => !current)}
      />
      {expanded ? <ReceivedBackups environmentId={environmentId} /> : null}
    </SettingsSection>
  );
}

function BackupTargetChoices({
  environmentId,
  threadId,
}: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
}) {
  const gt = useGT();
  const navigation = useNavigation();
  const target = useEnvironmentQuery(
    meshCheckpointEnvironment.target({ environmentId, input: threadId }),
  );
  const setTarget = useAtomCommand(meshCheckpointEnvironment.setTarget, { reportFailure: false });
  const [choice, setChoice] = useState<EnvironmentId | null | undefined>(undefined);
  const [pending, setPending] = useState(false);
  const current = target.data;
  const selected = choice === undefined ? (current?.environmentId ?? null) : choice;

  async function save() {
    setPending(true);
    const result = await setTarget({ environmentId, input: { threadId, environmentId: selected } });
    setPending(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      Dialog.alert(
        gt("Could not save backup settings"),
        cause instanceof Error ? cause.message : undefined,
      );
      return;
    }
    navigation.goBack();
  }

  return (
    <SettingsSection
      title={gt("Session backup")}
      footer={gt("Send completed Codex turns and workspace changes to a linked environment.")}
    >
      {current ? (
        <>
          <ListChoiceRow
            label={gt("Off")}
            selected={selected === null}
            disabled={pending}
            onPress={() => setChoice(null)}
          />
          {current.nodes.map((node) => (
            <ListChoiceRow
              key={node.environmentId}
              label={node.label}
              selected={selected === node.environmentId}
              disabled={pending}
              onPress={() => setChoice(node.environmentId)}
            />
          ))}
          {current.nodes.length === 0 ? (
            <Text className="px-4 py-3 text-sm text-foreground-muted">
              <T>Link an environment with full access to enable backups.</T>
            </Text>
          ) : null}
          <ListActionRow
            label={gt("Save")}
            loading={pending}
            disabled={current.environmentId === selected}
            onPress={() => void save()}
          />
        </>
      ) : (
        <ListActionRow
          label={target.error ? gt("Retry") : gt("Loading")}
          description={target.error ?? undefined}
          loading={target.isPending}
          onPress={target.refresh}
        />
      )}
    </SettingsSection>
  );
}

function ReceivedBackups({
  environmentId,
  source,
}: {
  readonly environmentId: EnvironmentId;
  readonly source?: ScopedThreadRef;
}) {
  const gt = useGT();
  const list = useEnvironmentQuery(
    meshCheckpointEnvironment.backups({ environmentId, input: null }),
  );
  const backups = source
    ? (list.data?.filter(
        (backup) =>
          backup.sourceEnvironmentId === source.environmentId &&
          backup.sourceThreadId === source.threadId,
      ) ?? null)
    : list.data;
  const [selected, setSelected] = useState<MeshCheckpointBackup | null>(null);
  return (
    <>
      {list.error || backups === null ? (
        <ListActionRow
          label={list.error ? gt("Retry") : gt("Loading")}
          description={list.error ?? undefined}
          loading={list.isPending}
          onPress={list.refresh}
        />
      ) : selected === null ? (
        <>
          {backups.map((backup) => (
            <ListActionRow
              key={backup.id}
              label={backup.title}
              description={new Date(backup.receivedAt).toLocaleString()}
              onPress={() => setSelected(backup)}
            />
          ))}
          {backups.length === 0 ? (
            <Text className="px-4 py-3 text-sm text-foreground-muted">
              <T>No session backups on this environment.</T>
            </Text>
          ) : null}
          <ListActionRow label={gt("Refresh")} loading={list.isPending} onPress={list.refresh} />
        </>
      ) : (
        <RestoreBackup
          key={selected.id}
          environmentId={environmentId}
          backup={selected}
          onClose={() => setSelected(null)}
          onDiscarded={() => {
            setSelected(null);
            list.refresh();
          }}
        />
      )}
    </>
  );
}

function RestoreBackup({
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
  const navigation = useNavigation();
  const projects = useProjects().filter((project) => project.environmentId === environmentId);
  const [projectId, setProjectId] = useState<ProjectId | null>(null);
  const [pending, setPending] = useState<"restore" | "discard" | null>(null);
  const restore = useAtomCommand(meshCheckpointEnvironment.restore, { reportFailure: false });
  const discard = useAtomCommand(meshCheckpointEnvironment.discard, { reportFailure: false });

  async function restoreSession() {
    if (projectId === null || pending) return;
    setPending("restore");
    const result = await restore({ environmentId, input: { id: backup.id, projectId } });
    setPending(null);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      Dialog.alert(
        gt("The session could not be restored."),
        cause instanceof Error ? cause.message : undefined,
      );
      return;
    }
    navigation.dispatch(
      StackActions.push("Thread", { environmentId, threadId: result.value.threadId }),
    );
    onClose();
  }

  function confirmDiscard() {
    Dialog.confirm({
      title: gt("Delete the backup of {title}?", { title: backup.title }),
      confirmText: gt("Delete backup"),
      destructive: true,
      onConfirm: () => void deleteBackup(),
    });
  }

  async function deleteBackup() {
    setPending("discard");
    const result = await discard({ environmentId, input: backup.id });
    setPending(null);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      Dialog.alert(
        gt("Could not delete the backup"),
        cause instanceof Error ? cause.message : undefined,
      );
      return;
    }
    onDiscarded();
  }

  return (
    <>
      <Text className="px-4 pt-3 text-sm font-t3-medium">{backup.title}</Text>
      <Text className="px-4 pb-3 text-sm text-foreground-muted">
        <T>Choose the project where you want to continue this session.</T>
      </Text>
      {projects.map((project) => (
        <ListChoiceRow
          key={project.id}
          label={project.title}
          description={project.workspaceRoot}
          selected={projectId === project.id}
          disabled={pending !== null}
          onPress={() => setProjectId(project.id)}
        />
      ))}
      {projects.length === 0 ? (
        <Text className="px-4 py-3 text-sm text-foreground-muted">
          <T>Add a project on this environment to continue.</T>
        </Text>
      ) : null}
      <ListActionRow
        label={gt("Continue session")}
        disabled={projectId === null || pending !== null}
        loading={pending === "restore"}
        onPress={() => void restoreSession()}
      />
      <ListActionRow
        label={gt("Delete backup")}
        tone="danger"
        disabled={pending !== null}
        loading={pending === "discard"}
        onPress={confirmDiscard}
      />
      <ListActionRow label={gt("Cancel")} disabled={pending !== null} onPress={onClose} />
    </>
  );
}
