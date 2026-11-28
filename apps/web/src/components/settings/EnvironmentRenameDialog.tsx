import type { EnvironmentId } from "@t3tools/contracts";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import { useGT } from "gt-react";
import { useState } from "react";

import { useEnvironment, usePrimaryEnvironmentId } from "~/state/environments";
import { serverEnvironment } from "~/state/server";
import { useAtomCommand } from "~/state/use-atom-command";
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
import { Input } from "../ui/input";
import { stackedThreadToast, toastManager } from "../ui/toast";

export function EnvironmentRenameDialog({
  environmentId,
  currentLabel,
  onRenamed,
}: {
  readonly environmentId: EnvironmentId;
  readonly currentLabel: string;
  readonly onRenamed?: () => void;
}) {
  const gt = useGT();
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const targetEnvironment = useEnvironment(environmentId);
  const [open, setOpen] = useState(false);
  const [value, setValue] = useState(currentLabel);
  const [busy, setBusy] = useState(false);
  const updateSettings = useAtomCommand(serverEnvironment.updateSettings, {
    label: "rename environment",
    reportFailure: false,
  });

  const submit = async () => {
    const trimmed = value.trim();
    if (!trimmed) return;
    setBusy(true);
    // Prefer updating the target environment's own display name when connected directly;
    // fall back to peerDisplayNames on the primary environment only if the target is disconnected.
    const updateDirectly =
      targetEnvironment !== null ||
      primaryEnvironmentId === null ||
      environmentId === primaryEnvironmentId;
    const result = await updateSettings(
      updateDirectly
        ? {
            environmentId,
            input: { patch: { environmentDisplayName: trimmed } },
          }
        : {
            environmentId: primaryEnvironmentId,
            input: { patch: { peerDisplayNames: { [environmentId]: trimmed } } },
          },
    );
    setBusy(false);
    if (result._tag === "Success") {
      setOpen(false);
      toastManager.add(
        stackedThreadToast({
          type: "success",
          title: gt("Environment renamed"),
          description: gt("Renamed to {name}.", { name: trimmed }),
        }),
      );
      onRenamed?.();
    } else if (!isAtomCommandInterrupted(result)) {
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title: gt("Rename failed"),
          description: String(squashAtomCommandFailure(result)),
        }),
      );
    }
  };

  return (
    <Dialog
      open={open}
      onOpenChange={(nextOpen) => {
        setOpen(nextOpen);
        if (nextOpen) setValue(currentLabel);
      }}
    >
      <DialogTrigger render={<Button size="xs" variant="outline" />}>
        {gt("Rename")}
      </DialogTrigger>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>{gt("Rename environment")}</DialogTitle>
          <DialogDescription>
            {gt("Set a custom display name for this environment. Takes effect immediately.")}
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <Input
            value={value}
            placeholder={gt("Enter a new name (e.g. s2 / aliyun)")}
            onChange={(event) => setValue(event.target.value)}
            onKeyDown={(event) => {
              if (event.key === "Enter" && !busy && value.trim()) {
                event.preventDefault();
                void submit();
              }
            }}
          />
        </DialogPanel>
        <DialogFooter>
          <DialogClose render={<Button variant="ghost" size="sm" />}>{gt("Cancel")}</DialogClose>
          <Button
            type="button"
            size="sm"
            disabled={busy || !value.trim()}
            onClick={() => void submit()}
          >
            {busy ? gt("Saving…") : gt("Save")}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}
