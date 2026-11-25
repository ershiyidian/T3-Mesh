import { scopedProjectKey, scopeProjectRef } from "@t3tools/client-runtime/environment";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { threadWorkspaceOptions } from "@t3tools/client-runtime/state/projects";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import {
  AuthAccessReadScope,
  AuthOrchestrationOperateScope,
  type ScopedProjectRef,
  type ScopedThreadRef,
} from "@t3tools/contracts";
import { T, useGT } from "gt-react";
import { FolderIcon } from "lucide-react";
import { useState } from "react";
import { m } from "~/i18n/messages";
import { useProjects, useQuietThreadProjection, useServerConfigs } from "~/state/entities";
import { useEnvironments } from "~/state/environments";
import { peerLinkEnvironment } from "~/state/peerLinks";
import { useEnvironmentQuery } from "~/state/query";
import { useEnvironmentScope } from "~/state/session";
import { threadEnvironment } from "~/state/threads";
import { useOrchestrationCommand } from "~/state/use-orchestration-command";
import { Button } from "../ui/button";
import { Checkbox } from "../ui/checkbox";
import {
  Dialog,
  DialogClose,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
  DialogTrigger,
} from "../ui/dialog";
import { ThreadDetailsControl } from "./ThreadDetailsControl";

export function ThreadWorkspacesControl({
  threadRef,
  panel,
  effectivePrimary,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly panel: boolean;
  readonly effectivePrimary?: ScopedProjectRef | null;
}) {
  const gt = useGT();
  const thread = useQuietThreadProjection(threadRef)?.projection.thread;
  const canEdit = useEnvironmentScope(threadRef.environmentId, AuthOrchestrationOperateScope);
  const canReadLinks = useEnvironmentScope(threadRef.environmentId, AuthAccessReadScope);
  const projects = useProjects();
  const configs = useServerConfigs();
  const { environments } = useEnvironments();
  const [selection, setSelection] = useState<ReadonlyMap<string, ScopedProjectRef> | null>(null);
  const [selectedPrimary, setSelectedPrimary] = useState<ScopedProjectRef | null>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const links = useEnvironmentQuery(
    selection !== null && canReadLinks
      ? peerLinkEnvironment.list({
          environmentId: threadRef.environmentId,
          input: { includeWorkspaces: true },
        })
      : null,
  );
  const update = useOrchestrationCommand(threadEnvironment.updateMetadata, {
    reportFailure: false,
  });
  if (!thread || !canEdit) return null;

  const saved = thread.additionalWorkspaces ?? [];
  const options =
    selection === null
      ? new Map()
      : threadWorkspaceOptions({
          primary: scopeProjectRef(threadRef.environmentId, thread.projectId),
          saved,
          configs,
          projects,
          environments,
          links: links.data?.links ?? [],
        });

  async function save() {
    if (selection === null || pending) return;
    setPending(true);
    const result = await update({
      environmentId: threadRef.environmentId,
      input: {
        threadId: threadRef.threadId,
        additionalWorkspaces: [...selection.values()],
        ...(primaryChanged ? { primaryWorkspace: selectedPrimary } : {}),
      },
    });
    setPending(false);
    if (result._tag === "Success") {
      setSelection(null);
    } else {
      setError(
        thrownErrorMessage(squashAtomCommandFailure(result), m) ?? gt("Could not save workspaces"),
      );
    }
  }

  const primaryChanged =
    (selectedPrimary === null ? null : scopedProjectKey(selectedPrimary)) !==
    (thread.primaryWorkspace == null ? null : scopedProjectKey(thread.primaryWorkspace));
  const initialPrimary = effectivePrimary ?? thread.primaryWorkspace ?? null;
  const changed =
    (selectedPrimary === null ? null : scopedProjectKey(selectedPrimary)) !==
      (initialPrimary === null ? null : scopedProjectKey(initialPrimary)) ||
    (selection !== null &&
      (selection.size !== saved.length ||
        saved.some((ref) => !selection.has(scopedProjectKey(ref)))));
  return (
    <Dialog
      open={selection !== null}
      onOpenChange={(open) => {
        if (pending) return;
        setError(null);
        setSelection(open ? new Map(saved.map((ref) => [scopedProjectKey(ref), ref])) : null);
        setSelectedPrimary(open ? (effectivePrimary ?? thread.primaryWorkspace ?? null) : null);
      }}
    >
      <DialogTrigger render={<ThreadDetailsControl panel={panel} variant="ghost" size="xs" />}>
        <FolderIcon />
        {saved.length === 0 ? (
          <T>Workspaces</T>
        ) : (
          gt("Workspaces ({count})", { count: saved.length })
        )}
      </DialogTrigger>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>
            <T>Workspaces</T>
          </DialogTitle>
        </DialogHeader>
        <DialogPanel>
          <div className="flex flex-col gap-1">
            {[...options].map(([key, { ref, title, detail }]) => (
              <label key={key} className="flex min-w-0 items-center gap-3 py-1">
                <Checkbox
                  aria-label={`${title} · ${detail}`}
                  checked={selection?.has(key) ?? false}
                  disabled={pending}
                  onCheckedChange={(checked) => {
                    if (selection === null) return;
                    const next = new Map(selection);
                    if (checked) next.set(key, ref);
                    else {
                      next.delete(key);
                      if (selectedPrimary !== null && scopedProjectKey(selectedPrimary) === key)
                        setSelectedPrimary(null);
                    }
                    setSelection(next);
                  }}
                />
                <span className="min-w-0">
                  <span className="block truncate text-sm">{title}</span>
                  <span className="block truncate text-xs text-muted-foreground">{detail}</span>
                </span>
                {selection?.has(key) ? (
                  <Button
                    type="button"
                    variant="ghost"
                    size="xs"
                    className="ml-auto shrink-0"
                    disabled={
                      pending ||
                      (selectedPrimary !== null && scopedProjectKey(selectedPrimary) === key)
                    }
                    onClick={(event) => {
                      event.preventDefault();
                      setSelectedPrimary(ref);
                    }}
                  >
                    {selectedPrimary !== null && scopedProjectKey(selectedPrimary) === key
                      ? gt("Primary")
                      : gt("Set as primary")}
                  </Button>
                ) : null}
              </label>
            ))}
            {links.isPending ? (
              <p className="text-sm text-muted-foreground">
                <T>Loading linked workspaces…</T>
              </p>
            ) : null}
            {!links.isPending && options.size === 0 ? (
              <p className="text-sm text-muted-foreground">
                <T>No workspaces available.</T>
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
          <Button disabled={pending || !changed} onClick={() => void save()}>
            <T>Save workspaces</T>
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}
