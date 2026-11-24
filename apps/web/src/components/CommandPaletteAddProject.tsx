import {
  type AddProjectRemoteSource,
  type ExistingFolderSelection,
  type NewProjectPublishTarget,
} from "@t3tools/client-runtime/operations/projects";
import { sourceControlClients } from "@t3tools/client-runtime/source-control-clients";
import type { EnvironmentId, SourceControlProviderKind } from "@t3tools/contracts";
import { FolderGit2Icon, LinkIcon, XIcon } from "lucide-react";
import { type ReactNode, useState } from "react";
import { T, useGT } from "gt-react";

import { sourceControlIcon } from "~/sourceControlPresentation";
import { ITEM_ICON_CLASS } from "./CommandPalette.logic";
import { CommandPaletteTitleIcon } from "./CommandPaletteResults";
import { Button } from "./ui/button";
import { Checkbox } from "./ui/checkbox";
import { Kbd, KbdGroup } from "./ui/kbd";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "./ui/select";
import { Tooltip, TooltipPopup, TooltipTrigger } from "./ui/tooltip";

export function ProjectFolderCheckbox(props: {
  readonly path: string;
  readonly checked: boolean;
  readonly disabled: boolean;
  readonly onToggle: () => void;
}) {
  const gt = useGT();
  const label = gt("Select {path}", { path: props.path });
  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <Checkbox
            checked={props.checked}
            disabled={props.disabled}
            aria-label={label}
            tabIndex={-1}
            onPointerDown={(event) => event.stopPropagation()}
            onMouseDown={(event) => event.preventDefault()}
            onClick={(event) => event.stopPropagation()}
            onCheckedChange={props.onToggle}
          />
        }
      />
      <TooltipPopup>
        {gt("{action} ({shortcut})", { action: label, shortcut: "Shift Enter" })}
      </TooltipPopup>
    </Tooltip>
  );
}

export function SelectedProjectFolders(props: {
  readonly folders: ReadonlyArray<ExistingFolderSelection>;
  readonly failures: ReadonlyMap<string, string>;
  readonly environmentLabels: ReadonlyMap<EnvironmentId, string>;
  readonly browseEnvironmentId: EnvironmentId | null;
  readonly environments: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly label: string;
  }>;
  readonly pending: boolean;
  readonly onRemove: (folder: ExistingFolderSelection) => void;
  readonly onEnvironmentChange: (environmentId: EnvironmentId) => void;
}) {
  const gt = useGT();
  return (
    <div className="shrink-0 border-b border-border/50 px-3 py-2">
      <div className="flex min-w-0 items-center justify-between gap-2">
        <span className="text-xs text-muted-foreground">
          {gt("{count, plural, one {# folder selected} other {# folders selected}}", {
            count: props.folders.length,
          })}
        </span>
        {props.environments.length > 1 ? (
          <Select
            value={props.browseEnvironmentId}
            disabled={props.pending}
            onValueChange={(value) => {
              if (value !== null) props.onEnvironmentChange(value);
            }}
          >
            <SelectTrigger
              size="xs"
              className="w-auto max-w-52"
              aria-label={gt("Browse environment")}
            >
              <SelectValue>
                {
                  props.environments.find(
                    (environment) => environment.environmentId === props.browseEnvironmentId,
                  )?.label
                }
              </SelectValue>
            </SelectTrigger>
            <SelectPopup>
              {props.environments.map((environment) => (
                <SelectItem key={environment.environmentId} value={environment.environmentId}>
                  {environment.label}
                </SelectItem>
              ))}
            </SelectPopup>
          </Select>
        ) : null}
      </div>
      <ul className="max-h-28 overflow-auto">
        {props.folders.map((folder) => {
          const error = props.failures.get(folder.projectId);
          return (
            <li key={folder.projectId} className="flex min-w-0 items-center justify-between gap-2">
              <span className="min-w-0 flex-1">
                <span className="block truncate text-xs">
                  {props.environmentLabels.get(folder.environmentId) ?? folder.environmentId} ·{" "}
                  {folder.workspaceRoot}
                </span>
                {error ? (
                  <span role="alert" className="block text-xs text-destructive">
                    {error}
                  </span>
                ) : null}
              </span>
              <Button
                size="icon-xs"
                variant="ghost"
                disabled={props.pending}
                aria-label={gt("Remove {path}", { path: folder.workspaceRoot })}
                onClick={() => props.onRemove(folder)}
              >
                <XIcon />
              </Button>
            </li>
          );
        })}
      </ul>
    </div>
  );
}

export function remoteProjectSourceIcon(
  source: AddProjectRemoteSource,
  className: string,
): ReactNode {
  if (source === "url") return <LinkIcon className={className} />;
  const Icon = sourceControlIcon(sourceControlClients.get(source));
  return <Icon className={className} />;
}

export function sourceControlHostIcon(
  definition: NewProjectPublishTarget["definition"],
  className: string,
): ReactNode {
  const Icon = sourceControlIcon(definition);
  return <Icon className={className} />;
}

/** The input's trailing submit button for the add-project, clone, and new-project flows. */
export function CommandPaletteSubmitButton(props: {
  readonly id: string;
  readonly label: ReactNode;
  readonly shortcutLabel: string;
  readonly ariaLabel: string;
  readonly tooltip: ReactNode;
  readonly disabled: boolean;
  readonly onSubmit: () => void;
}) {
  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <Button
            id={props.id}
            variant="outline"
            size="xs"
            className="absolute inset-e-2.5 top-1/2 -translate-y-1/2"
            aria-label={props.ariaLabel}
            disabled={props.disabled}
            onMouseDown={(event) => {
              event.preventDefault();
            }}
            onClick={props.onSubmit}
          />
        }
      >
        <span>{props.label}</span>
        <KbdGroup className="pointer-events-none -me-0.5">
          <Kbd>{props.shortcutLabel}</Kbd>
        </KbdGroup>
      </TooltipTrigger>
      <TooltipPopup side="top">{props.tooltip}</TooltipPopup>
    </Tooltip>
  );
}

/**
 * Picks which host a new project publishes to. The row it sits in toggles on click, so the
 * picker keeps its clicks to itself. The row also cancels pointerdown to keep focus in the
 * input, which drops the mousedown Select opens on, so the picker opens on click instead.
 */
export function NewProjectPublishHostPicker(props: {
  readonly disabled: boolean;
  readonly targets: ReadonlyArray<NewProjectPublishTarget>;
  readonly value: SourceControlProviderKind;
  readonly onValueChange: (kind: SourceControlProviderKind) => void;
}) {
  const gt = useGT();
  const [open, setOpen] = useState(false);
  return (
    <span
      className="flex"
      onClick={(event) => {
        event.stopPropagation();
        // React bubbles the popup's clicks here through its portal; only the
        // trigger opens the picker.
        if (!event.currentTarget.contains(event.target as Node)) return;
        if (!props.disabled) setOpen(true);
      }}
    >
      <Select
        disabled={props.disabled}
        open={open}
        onOpenChange={setOpen}
        value={props.value}
        onValueChange={(kind) => {
          if (kind !== null) props.onValueChange(kind);
        }}
      >
        <SelectTrigger size="xs" variant="ghost" aria-label={gt("Host for the new repository")}>
          <SelectValue>
            {(kind: SourceControlProviderKind) => sourceControlClients.get(kind).label}
          </SelectValue>
        </SelectTrigger>
        <SelectPopup align="end" alignItemWithTrigger={false}>
          {props.targets.map((target) => (
            <SelectItem key={target.definition.kind} hideIndicator value={target.definition.kind}>
              <span className="inline-flex items-center gap-1.5">
                {sourceControlHostIcon(target.definition, "size-3.5")}
                {target.definition.label}
              </span>
            </SelectItem>
          ))}
        </SelectPopup>
      </Select>
    </span>
  );
}

export function NewProjectSummary(props: {
  readonly name: string;
  readonly pathPreview: string | null;
  readonly autoWorkspaces: boolean;
  readonly projectsRoot: string | null;
  readonly environmentLabel: string | null;
}) {
  const gt = useGT();
  const environment = props.environmentLabel;
  return (
    <div className="p-2 pb-0">
      <div className="flex min-h-8 items-center gap-2 rounded-sm px-2 py-1.5">
        <CommandPaletteTitleIcon>
          <FolderGit2Icon className={ITEM_ICON_CLASS} />
        </CommandPaletteTitleIcon>
        <span className="flex min-w-0 flex-1 flex-col">
          <span className="truncate text-foreground text-sm">
            {props.name.length > 0 ? props.name : gt("New project")}
          </span>
          <span className="truncate text-muted-foreground/85 text-xs">
            {props.autoWorkspaces
              ? gt("Let the model choose workspaces")
              : props.name.length > 0 && props.pathPreview !== null
                ? environment === null
                  ? gt("Creates {path}", { path: props.pathPreview })
                  : gt("Creates {path} on {environment}", { path: props.pathPreview, environment })
                : environment === null
                  ? gt("Goes in {root}", { root: String(props.projectsRoot) })
                  : gt("Goes in {root} on {environment}", {
                      root: String(props.projectsRoot),
                      environment,
                    })}
          </span>
        </span>
      </div>
    </div>
  );
}

export function RemoteRepositorySummary(props: {
  readonly source: AddProjectRemoteSource;
  readonly title: string;
  readonly description: string;
}) {
  return (
    <div className="shrink-0 p-2 pb-0">
      <div className="px-2 py-1.5 font-medium text-muted-foreground text-xs">
        <T>Repository</T>
      </div>
      <div className="flex min-h-8 items-center gap-2 rounded-sm px-2 py-1.5">
        <CommandPaletteTitleIcon>
          {remoteProjectSourceIcon(props.source, ITEM_ICON_CLASS)}
        </CommandPaletteTitleIcon>
        <span className="flex min-w-0 flex-1 flex-col">
          <span className="truncate text-foreground text-sm">{props.title}</span>
          <span className="truncate text-muted-foreground/85 text-xs">{props.description}</span>
        </span>
      </div>
    </div>
  );
}
