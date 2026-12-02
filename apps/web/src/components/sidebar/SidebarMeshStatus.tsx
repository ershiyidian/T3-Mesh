import {
  AuthAccessReadScope,
  type EnvironmentId,
  type HostResourcesSnapshot,
} from "@t3tools/contracts";
import { Link } from "@tanstack/react-router";
import { useGT } from "gt-react";
import { ArrowRightIcon, NetworkIcon, RefreshCwIcon } from "lucide-react";
import { cn } from "../../lib/utils";
import { useState } from "react";

import { useAtomValue } from "@effect/atom-react";
import { useEnvironments } from "../../state/environments";
import {
  meshEntryEnvironmentIdAtom,
  meshEnvironment,
  meshViewUnavailableEnvironmentsAtom,
} from "../../state/mesh";
import { peerLinkEnvironment } from "../../state/peerLinks";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentScope } from "../../state/session";
import { ConnectionStatusDot } from "../ConnectionStatusDot";
import { Button } from "../ui/button";
import { Popover, PopoverPopup, PopoverTitle, PopoverTrigger } from "../ui/popover";
import { SidebarMenuButton, SidebarMenuItem } from "../ui/sidebar";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";

function fmtG(b: number) {
  const g = b / 1073741824;
  return g >= 100 ? `${Math.round(g)}` : g.toFixed(1);
}
function ResourceMeter({
  label,
  value,
  barValue,
  detail,
  title,
}: {
  readonly label: string;
  readonly value: number | null;
  readonly barValue?: number | undefined;
  readonly detail?: string | undefined;
  readonly title?: string | undefined;
}) {
  const displayPercent = value === null ? null : Math.max(0, Math.min(100, Math.round(value)));
  const rawBar = barValue ?? value ?? 0;
  const barPercent = Math.max(0, Math.min(100, Math.round(rawBar)));
  return (
    <div className="min-w-0 flex-1" title={title}>
      <div className="flex items-baseline justify-between gap-1 text-3xs leading-tight tabular-nums text-muted-foreground">
        <span>{label}</span>
        <span className="truncate">
          {displayPercent === null ? "—" : `${displayPercent}%`}
          {detail ? ` ${detail}` : ""}
        </span>
      </div>
      <div
        className="mt-1 h-1 overflow-hidden rounded-full bg-muted"
        role="progressbar"
        aria-label={label}
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={barPercent}
      >
        <div
          className={cn(
            "h-full rounded-full",
            barPercent >= 90 ? "bg-destructive" : barPercent >= 75 ? "bg-warning" : "bg-success",
          )}
          style={{ width: `${barPercent}%` }}
        />
      </div>
    </div>
  );
}
function ResourceValues({ data }: { readonly data: HostResourcesSnapshot | null | undefined }) {
  if (!data)
    return (
      <div className="pl-3.5 text-2xs leading-tight text-muted-foreground/50 tabular-nums">-</div>
    );
  const used = Math.max(0, data.totalMemoryBytes - data.availableMemoryBytes);
  const gpu = data.gpuUtilization ?? [];
  const gpuMemory = data.gpuMemory ?? [];
  const gpuCount = Math.max(gpu.length, gpuMemory.length);
  const hasGpu = Array.from(
    { length: gpuCount },
    (_, index) => (gpu[index] ?? null) !== null || (gpuMemory[index] ?? null) !== null,
  ).some(Boolean);
  if (data.cpuUtilization === null && data.totalMemoryBytes <= 0 && !hasGpu)
    return <div className="pl-3.5 text-2xs leading-tight text-muted-foreground/50">-</div>;
  return (
    <div className="grid grid-cols-2 gap-x-3 gap-y-1.5 pb-1 pl-3.5 pt-1">
      {data.cpuUtilization !== null ? (
        <ResourceMeter
          label="CPU"
          value={data.cpuUtilization * 100}
          detail={data.cpuCount > 0 ? `(${data.cpuCount}C)` : undefined}
        />
      ) : null}
      {data.totalMemoryBytes > 0 ? (
        <ResourceMeter
          label="MEM"
          value={(used / data.totalMemoryBytes) * 100}
          detail={`(${fmtG(used)}/${fmtG(data.totalMemoryBytes)}G)`}
        />
      ) : null}
      {Array.from({ length: gpuCount }, (_, index) => {
        const util = gpu[index] ?? null;
        const mem = gpuMemory[index] ?? null;
        if (util === null && mem === null) return null;
        const label = gpuCount > 1 ? `GPU ${index + 1}` : "GPU";
        const memPercent = mem ? (mem.usedBytes / mem.totalBytes) * 100 : undefined;
        const detail = mem ? `(${fmtG(mem.usedBytes)}/${fmtG(mem.totalBytes)}G)` : undefined;
        const title = mem
          ? `${label}: Util ${util === null ? "N/A" : `${Math.round(util)}%`}, VRAM ${fmtG(mem.usedBytes)}/${fmtG(mem.totalBytes)}G (${Math.round(memPercent ?? 0)}%)`
          : undefined;
        return (
          <ResourceMeter
            key={label}
            label={label}
            value={util}
            barValue={memPercent}
            detail={detail}
            title={title}
          />
        );
      })}
    </div>
  );
}

function DirectNodeResources({ environmentId }: { readonly environmentId: EnvironmentId }) {
  const { data } = useEnvironmentQuery(
    serverEnvironment.hostResources({ environmentId, input: { includeGpu: true } }),
  );
  return <ResourceValues data={data} />;
}

function MeshStatusContent({ close }: { readonly close: () => void }) {
  const gt = useGT();
  const { environments } = useEnvironments();
  const meshEntryId = useAtomValue(meshEntryEnvironmentIdAtom);
  const unavailableViewEnvironments = useAtomValue(meshViewUnavailableEnvironmentsAtom);
  const canReadLinks = useEnvironmentScope(meshEntryId, AuthAccessReadScope);
  const meshNodes = useEnvironmentQuery(
    meshEntryId !== null && canReadLinks
      ? meshEnvironment.list({ environmentId: meshEntryId, input: {} })
      : null,
  );
  const knownLinks = useEnvironmentQuery(
    meshEntryId !== null && canReadLinks
      ? peerLinkEnvironment.list({ environmentId: meshEntryId, input: {} })
      : null,
  );
  const links = useEnvironmentQuery(
    meshEntryId !== null && canReadLinks
      ? peerLinkEnvironment.list({ environmentId: meshEntryId, input: { includeResources: true } })
      : null,
  );
  const statusLabel = {
    reachable: gt("Reachable"),
    offline: gt("Offline"),
    expired: gt("Expired"),
    checking: "检测中…",
  };
  type NodeStatus = keyof typeof statusLabel;
  const nodes = new Map<
    string,
    {
      label: string;
      direct: boolean;
      environmentId?: EnvironmentId;
      kind: "server" | "mobile-edge";
      subtitle?: string;
      status: NodeStatus;
      resources?: HostResourcesSnapshot;
    }
  >(
    environments.map((environment) => [
      environment.environmentId,
      {
        label: environment.label,
        direct: environment.connection.phase === "connected",
        environmentId: environment.environmentId,
        kind: "server" as const,
        status:
          environment.connection.phase === "connected"
            ? "reachable"
            : !meshNodes.data &&
                !links.data &&
                !knownLinks.data &&
                (meshNodes.isPending || links.isPending || knownLinks.isPending)
              ? "checking"
              : "offline",
      },
    ]),
  );
  for (const link of links.data?.links ?? knownLinks.data?.links ?? []) {
    const current = nodes.get(link.environmentId);
    if (current?.direct && link.resources === undefined) continue;
    nodes.set(link.environmentId, {
      label: link.label,
      direct: current?.direct ?? false,
      environmentId: link.environmentId,
      kind: "server",
      status: current?.direct
        ? "reachable"
        : link.status === "expired"
          ? "expired"
          : link.status === "reachable" && !link.lastError
            ? "reachable"
            : "offline",
      ...(link.resources === undefined ? {} : { resources: link.resources }),
    });
  }
  for (const node of meshNodes.data?.nodes ?? []) {
    const key = node.environmentId ?? node.nodeId;
    const current = nodes.get(key);
    const status: NodeStatus =
      current?.direct || node.presence === "online"
        ? "reachable"
        : node.presence === "asleep-pushable"
          ? "expired"
          : "offline";
    const subtitle =
      node.kind === "mobile-edge"
        ? [node.platform, node.model, node.osVersion ? `OS ${node.osVersion}` : undefined]
            .filter(Boolean)
            .join(" · ")
        : undefined;
    const resources = node.resources ?? current?.resources;
    nodes.set(key, {
      label: current?.label ?? node.label,
      direct: current?.direct ?? false,
      ...(node.environmentId ? { environmentId: node.environmentId } : {}),
      kind: node.kind,
      ...(subtitle ? { subtitle } : {}),
      status,
      ...(resources ? { resources } : {}),
    });
  }
  const ordered = [...nodes.entries()].toSorted(([, a], [, b]) =>
    a.status !== b.status ? (a.status === "reachable" ? -1 : 1) : a.label.localeCompare(b.label),
  );
  const online = ordered.filter(([, n]) => n.status === "reachable").length;
  const isRefreshing = meshNodes.isPending || links.isPending;
  const refreshAll = () => {
    meshNodes.refresh();
    links.refresh();
  };
  return (
    <div className="min-w-0">
      <div className="flex items-center justify-between gap-2 border-b border-border/60 px-2 pb-1.5">
        <div className="flex items-center gap-2 min-w-0">
          <PopoverTitle>{gt("Node status")}</PopoverTitle>
          <span className="inline-flex items-center gap-1 rounded-full bg-muted/70 px-1.5 py-0.5 text-3xs font-medium text-muted-foreground tabular-nums">
            <span
              className={cn(
                "size-1.5 rounded-full",
                online === ordered.length && ordered.length > 0 ? "bg-success" : "bg-warning",
              )}
            />
            {online}/{ordered.length}
          </span>
        </div>
        <Button
          type="button"
          size="icon-xs"
          variant="ghost"
          aria-label={gt("Refresh")}
          disabled={!canReadLinks || isRefreshing}
          onClick={refreshAll}
        >
          <RefreshCwIcon className={cn("size-3.5", isRefreshing && "animate-spin")} />
        </Button>
      </div>
      <ul className="max-h-[420px] divide-y divide-border/50 overflow-auto">
        {ordered.map(([nodeKey, node]) => (
          <li key={nodeKey} className="flex flex-col gap-0.5 px-2 py-1.5">
            <div className="flex items-center justify-between gap-2">
              <div className="flex min-w-0 items-center gap-1.5">
                <ConnectionStatusDot
                  dotClassName={
                    node.status === "reachable"
                      ? "bg-success"
                      : node.status === "expired"
                        ? "bg-warning"
                        : "bg-muted-foreground/40"
                  }
                />
                <span className="truncate text-xs font-medium text-foreground">{node.label}</span>
                {node.kind === "mobile-edge" ? (
                  <span className="shrink-0 rounded bg-muted px-1 py-0.5 text-3xs text-muted-foreground">
                    mobile
                  </span>
                ) : null}
              </div>
              <span
                className={cn(
                  "shrink-0 text-2xs",
                  node.status === "reachable"
                    ? "text-success"
                    : node.status === "expired"
                      ? "text-warning"
                      : "text-muted-foreground",
                )}
              >
                {statusLabel[node.status]}
              </span>
            </div>
            {node.subtitle ? (
              <div className="pl-3.5 text-3xs leading-tight text-muted-foreground/80">
                {node.subtitle}
              </div>
            ) : node.resources ? (
              <ResourceValues data={node.resources} />
            ) : node.direct && node.environmentId ? (
              <DirectNodeResources environmentId={node.environmentId} />
            ) : node.status === "reachable" ? (
              <ResourceValues data={null} />
            ) : null}
          </li>
        ))}
      </ul>
      {links.isPending && !links.data && !knownLinks.data ? (
        <p role="status" className="sr-only">
          {gt("Loading linked environments…")}
        </p>
      ) : null}
      {links.error ? <p className="px-2 py-1 text-xs text-destructive">{links.error}</p> : null}
      {unavailableViewEnvironments.length > 0 ? (
        <p className="px-2 py-1 text-2xs text-warning tabular-nums">
          {statusLabel.offline}: {unavailableViewEnvironments.length}
        </p>
      ) : null}
      <div className="mt-1 flex items-center justify-between border-t border-border/60 px-2 pt-1.5">
        <span className="text-2xs text-muted-foreground tabular-nums">
          {online}/{ordered.length}
        </span>
        <Link
          to="/settings/connections"
          className="inline-flex items-center gap-1 rounded px-1 py-0.5 text-xs text-muted-foreground hover:text-foreground"
          onClick={close}
        >
          <span>{gt("Connections")}</span>
          <ArrowRightIcon className="size-3" />
        </Link>
      </div>
    </div>
  );
}

export function SidebarMeshStatus() {
  const gt = useGT();
  const [open, setOpen] = useState(false);
  const [opened, setOpened] = useState(false);
  const label = gt("Node status");
  return (
    <SidebarMenuItem className="shrink-0">
      <Popover
        open={open}
        onOpenChange={(next) => {
          if (next) setOpened(true);
          setOpen(next);
        }}
      >
        <Tooltip>
          <TooltipTrigger
            render={
              <PopoverTrigger render={<SidebarMenuButton aria-label={label} size="icon" />}>
                <NetworkIcon />
              </PopoverTrigger>
            }
          />
          <TooltipPopup side="top">{label}</TooltipPopup>
        </Tooltip>
        <PopoverPopup
          side="top"
          align="start"
          className="w-80"
          padding="compact"
          touchBackdrop
          keepMounted
        >
          {opened ? <MeshStatusContent close={() => setOpen(false)} /> : null}
        </PopoverPopup>
      </Popover>
    </SidebarMenuItem>
  );
}
