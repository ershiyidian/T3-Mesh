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

import { useEnvironments, usePrimaryEnvironmentId } from "../../state/environments";
import { peerLinkEnvironment } from "../../state/peerLinks";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentScope } from "../../state/session";
import { ConnectionStatusDot } from "../ConnectionStatusDot";
import { Button } from "../ui/button";
import { Popover, PopoverPopup, PopoverTitle, PopoverTrigger } from "../ui/popover";
import { SidebarMenuButton, SidebarMenuItem } from "../ui/sidebar";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";

function fmtG(b: number) { const g = b / 1073741824; return g >= 100 ? `${Math.round(g)}` : g.toFixed(1); }
function tone(p: number) { return p >= 90 ? "text-destructive" : p >= 75 ? "text-amber-400" : "text-muted-foreground"; }
function ResourceValues({ data }: { readonly data: HostResourcesSnapshot | null | undefined }) {
  if (!data || data.cpuUtilization === null || data.totalMemoryBytes <= 0) return <div className="pl-3.5 text-[11px] leading-tight text-muted-foreground/50 tabular-nums">—</div>;
  const cpu = Math.round(data.cpuUtilization * 100);
  const used = Math.max(0, data.totalMemoryBytes - data.availableMemoryBytes);
  const mem = Math.round((used / data.totalMemoryBytes) * 100);
  const gpu = data.gpuUtilization?.flatMap((v) => (v === null ? [] : [v])) ?? [];
  const maxG = gpu.length ? Math.max(...gpu) : 0;
  return (
    <div className="flex flex-wrap items-center gap-x-2.5 gap-y-0.5 pl-3.5 text-[11px] leading-tight tabular-nums">
      <span className={tone(cpu)}>CPU {cpu}%{data.cpuCount > 0 ? ` (${data.cpuCount}C)` : ""}</span>
      <span className={tone(mem)}>MEM {mem}% ({fmtG(used)}/{fmtG(data.totalMemoryBytes)}G)</span>
      {gpu.length ? <span className={tone(maxG)}>GPU {gpu.map((v) => `${v}%`).join("/")}</span> : null}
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
  const primary = usePrimaryEnvironmentId();
  const canReadLinks = useEnvironmentScope(primary, AuthAccessReadScope);
  const knownLinks = useEnvironmentQuery(
    primary !== null && canReadLinks
      ? peerLinkEnvironment.list({ environmentId: primary, input: {} })
      : null,
  );
  const links = useEnvironmentQuery(
    primary !== null && canReadLinks
      ? peerLinkEnvironment.list({ environmentId: primary, input: { includeResources: true } })
      : null,
  );
  const statusLabel = {
    reachable: gt("Reachable"),
    offline: gt("Offline"),
    expired: gt("Expired"),
  };
  type NodeStatus = keyof typeof statusLabel;
  const nodes = new Map<
    EnvironmentId,
    {
      label: string;
      direct: boolean;
      status: NodeStatus;
      resources?: HostResourcesSnapshot;
    }
  >(
    environments.map((environment) => [
      environment.environmentId,
      {
        label: environment.label,
        direct: environment.connection.phase === "connected",
        status: environment.connection.phase === "connected" ? "reachable" : "offline",
      },
    ]),
  );
  for (const link of links.data?.links ?? knownLinks.data?.links ?? []) {
    const current = nodes.get(link.environmentId);
    if (current?.direct && link.resources === undefined) continue;
    nodes.set(link.environmentId, {
      label: link.label,
      direct: current?.direct ?? false,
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
  const ordered = [...nodes.entries()].toSorted(([, a], [, b]) => (a.status !== b.status ? (a.status === "reachable" ? -1 : 1) : a.label.localeCompare(b.label)));
  const online = ordered.filter(([, n]) => n.status === "reachable").length;
  return (
    <div className="min-w-0">
      <div className="flex items-center justify-between gap-2 border-b border-border/60 px-2 pb-1.5">
        <div className="flex items-center gap-2 min-w-0">
          <PopoverTitle className="text-xs font-semibold">{gt("Node status")}</PopoverTitle>
          <span className="inline-flex items-center gap-1 rounded-full bg-muted/70 px-1.5 py-0.5 text-[10px] font-medium text-muted-foreground tabular-nums">
            <span className={cn("size-1.5 rounded-full", online === ordered.length && ordered.length > 0 ? "bg-success" : "bg-amber-500")} />
            {online}/{ordered.length}
          </span>
        </div>
        <Button type="button" size="icon-xs" variant="ghost" aria-label={gt("Refresh")} disabled={!canReadLinks || links.isPending} onClick={() => links.refresh()}>
          <RefreshCwIcon className={cn("size-3.5", links.isPending && "animate-spin")} />
        </Button>
      </div>
      <ul className="max-h-[420px] divide-y divide-border/50 overflow-auto">
        {ordered.map(([environmentId, node]) => (
          <li key={environmentId} className="flex flex-col gap-0.5 px-2 py-1.5">
            <div className="flex items-center justify-between gap-2">
              <div className="flex min-w-0 items-center gap-1.5">
                <ConnectionStatusDot dotClassName={node.status === "reachable" ? "bg-success" : node.status === "expired" ? "bg-amber-500" : "bg-muted-foreground/40"} />
                <span className="truncate text-xs font-medium text-foreground">{node.label}</span>
              </div>
              <span className={cn("shrink-0 text-[11px]", node.status === "reachable" ? "text-success" : node.status === "expired" ? "text-amber-500" : "text-muted-foreground")}>{statusLabel[node.status]}</span>
            </div>
            {node.resources ? <ResourceValues data={node.resources} /> : node.direct ? <DirectNodeResources environmentId={environmentId} /> : node.status === "reachable" ? <ResourceValues data={null} /> : null}
          </li>
        ))}
      </ul>
      {links.isPending && !links.data && !knownLinks.data ? <p role="status" className="sr-only">{gt("Loading linked environments…")}</p> : null}
      {links.error ? <p className="px-2 py-1 text-xs text-destructive">{links.error}</p> : null}
      <div className="mt-1 flex items-center justify-between border-t border-border/60 px-2 pt-1.5">
        <span className="text-[11px] text-muted-foreground tabular-nums">{online}/{ordered.length}</span>
        <Link to="/settings/connections" className="inline-flex items-center gap-1 rounded px-1 py-0.5 text-xs text-muted-foreground hover:text-foreground" onClick={close}>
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
