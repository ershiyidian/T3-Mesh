import { useState } from "react";
import { CloudUploadIcon } from "lucide-react";
import { T, useGT } from "gt-react";
import { MESH_CODEX, type EnvironmentId, type ThreadId } from "@t3tools/contracts";
import { AsyncResult } from "effect/reactivity";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import { useThreadShell } from "../../state/entities";
import { useEnvironment } from "../../state/environments";
import { meshCheckpointEnvironment, useCheckpointAccess } from "../../state/meshCheckpoints";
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
  DialogTrigger,
} from "../ui/dialog";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { Spinner } from "../ui/spinner";
import { toastManager } from "../ui/toast";
import { ThreadDetailsControl } from "./ThreadDetailsControl";
import {
  THREAD_DETAILS_PANEL_ICON_CLASS,
  THREAD_DETAILS_PANEL_LABEL_CLASS,
} from "./threadDetailsPanelStyles";

const disabledValue = "backup-disabled";

export function ThreadCheckpointBackupControl(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
}) {
  const thread = useThreadShell(props);
  const environment = useEnvironment(props.environmentId);
  const allowed = useCheckpointAccess(props.environmentId);
  const [open, setOpen] = useState(false);
  if (
    thread?.modelSelection.instanceId !== MESH_CODEX.instanceId ||
    !allowed ||
    environment?.connection.phase !== "connected"
  )
    return null;
  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger render={<ThreadDetailsControl />}>
        <CloudUploadIcon className={THREAD_DETAILS_PANEL_ICON_CLASS} aria-hidden />
        <span className={THREAD_DETAILS_PANEL_LABEL_CLASS}>
          <T>Session backup</T>
        </span>
      </DialogTrigger>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>
            <T>Session backup</T>
          </DialogTitle>
          <DialogDescription>
            <T>Send completed Codex turns and workspace changes to a linked environment.</T>
          </DialogDescription>
        </DialogHeader>
        {open ? <BackupTargetForm {...props} onSaved={() => setOpen(false)} /> : null}
      </DialogPopup>
    </Dialog>
  );
}

function BackupTargetForm(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly onSaved: () => void;
}) {
  const gt = useGT();
  const target = useEnvironmentQuery(
    meshCheckpointEnvironment.target({ environmentId: props.environmentId, input: props.threadId }),
  );
  const setTarget = useAtomCommand(meshCheckpointEnvironment.setTarget, { reportFailure: false });
  const [choice, setChoice] = useState<EnvironmentId | null | undefined>(undefined);
  const [saving, setSaving] = useState(false);
  const configuration = target.data;
  const selected = choice === undefined ? (configuration?.environmentId ?? null) : choice;
  const savedLabel = configuration?.nodes.find((node) => node.environmentId === selected)?.label;

  async function save() {
    setSaving(true);
    const result = await setTarget({
      environmentId: props.environmentId,
      input: { threadId: props.threadId, environmentId: selected },
    });
    setSaving(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      toastManager.add({
        type: "error",
        title: gt("Could not save backup settings"),
        description: cause instanceof Error ? cause.message : undefined,
      });
      return;
    }
    props.onSaved();
  }

  return (
    <>
      <DialogPanel className="min-h-16">
        {configuration === null ? (
          target.error ? (
            <div className="flex items-center gap-3 text-sm text-destructive">
              <span role="alert">{target.error}</span>
              <Button size="sm" variant="outline" onClick={target.refresh}>
                <T>Retry</T>
              </Button>
            </div>
          ) : (
            <Spinner aria-label={gt("Loading")} />
          )
        ) : (
          <div className="space-y-2">
            <Select
              value={selected ?? disabledValue}
              disabled={saving}
              onValueChange={(value: string | null) => {
                if (value === disabledValue) setChoice(null);
                else {
                  const node = configuration.nodes.find(
                    ({ environmentId }) => environmentId === value,
                  );
                  if (node) setChoice(node.environmentId);
                }
              }}
            >
              <SelectTrigger aria-label={gt("Backup environment")}>
                <SelectValue>
                  {selected === null
                    ? gt("Off")
                    : (savedLabel ?? gt("Previously linked environment"))}
                </SelectValue>
              </SelectTrigger>
              <SelectPopup>
                <SelectItem value={disabledValue}>{gt("Off")}</SelectItem>
                {configuration.nodes.map((node) => (
                  <SelectItem value={node.environmentId} key={node.environmentId}>
                    {node.label}
                  </SelectItem>
                ))}
              </SelectPopup>
            </Select>
            {configuration.nodes.length === 0 ? (
              <p className="text-sm text-muted-foreground">
                <T>Link an environment with full access to enable backups.</T>
              </p>
            ) : configuration.environmentId !== null && configuration.environmentId === selected ? (
              <p className="text-sm text-muted-foreground">
                {configuration.sentRunId === null
                  ? gt("Waiting for the first backup")
                  : gt("A backup has been delivered")}
              </p>
            ) : null}
          </div>
        )}
      </DialogPanel>
      <DialogFooter>
        <DialogClose render={<Button variant="outline" />}>
          <T>Cancel</T>
        </DialogClose>
        <Button
          disabled={configuration === null || configuration.environmentId === selected || saving}
          onClick={() => void save()}
        >
          <T>Save</T>
        </Button>
      </DialogFooter>
    </>
  );
}
