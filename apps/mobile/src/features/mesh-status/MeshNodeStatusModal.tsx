import {
  AuthAccessReadScope,
  type EnvironmentId,
  type HostResourcesSnapshot,
} from "@t3tools/contracts";
import { useGT } from "gt-react-native";
import { Modal, Pressable, ScrollView, useWindowDimensions, View } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import { useEnvironments } from "../../state/environments";
import { peerLinkEnvironment } from "../../state/peerLinks";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentScope } from "../../state/session";
import {
  buildMeshNodeList,
  formatGigabytes,
  resourcePercent,
  resourceTone,
  usedMemory,
} from "./meshNodeStatus";

const TONE_CLASSES = {
  success: "bg-success",
  warning: "bg-warning",
  danger: "bg-danger",
} as const;

function DirectNodeResources(props: { readonly environmentId: EnvironmentId }) {
  const { data } = useEnvironmentQuery(
    serverEnvironment.hostResources({
      environmentId: props.environmentId,
      input: { includeGpu: true },
    }),
  );
  return <ResourceValues data={data} />;
}

export function MeshNodeStatusModal(props: {
  readonly onClose: () => void;
  readonly onOpenEnvironments: () => void;
}) {
  const gt = useGT();
  const { environments } = useEnvironments();
  const { width, height } = useWindowDimensions();
  const isWide = width >= 600;
  const primary =
    environments.find((environment) => environment.connection.phase === "connected")
      ?.environmentId ??
    environments[0]?.environmentId ??
    null;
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

  const mapLinks = (items: NonNullable<typeof links.data>["links"] | undefined) =>
    (items ?? []).map((link) => ({
      environmentId: link.environmentId,
      label: link.label,
      status: link.status === "unreachable" ? ("offline" as const) : link.status,
      lastError: link.lastError,
      ...(link.resources === undefined ? {} : { resources: link.resources }),
    }));

  const snapshots = [
    ...(knownLinks.data
      ? [{ links: mapLinks(knownLinks.data.links), pending: knownLinks.isPending }]
      : []),
    {
      links: mapLinks(links.data?.links),
      pending: links.isPending,
    },
  ];

  const nodes = buildMeshNodeList(
    environments.map((environment) => ({
      environmentId: environment.environmentId,
      label: environment.label,
      connected: environment.connection.phase === "connected",
    })),
    snapshots,
  );

  const online = nodes.filter((node) => node.status === "reachable").length;
  const refreshing = knownLinks.isPending || links.isPending;
  const refresh = () => {
    knownLinks.refresh();
    links.refresh();
  };
  const openEnvironments = () => {
    props.onClose();
    props.onOpenEnvironments();
  };

  const cardStyle = isWide
    ? {
        position: "absolute" as const,
        left: 84,
        bottom: 20,
        width: Math.min(390, width - 104),
        maxHeight: Math.min(height * 0.84, 620),
      }
    : {
        width: Math.min(width - 24, 390),
        maxHeight: height * 0.84,
      };

  return (
    <Modal
      visible
      transparent
      animationType="fade"
      statusBarTranslucent
      onRequestClose={props.onClose}
    >
      <View
        className={
          isWide ? "flex-1 bg-black/30" : "flex-1 items-center justify-center bg-black/40 px-3"
        }
      >
        <Pressable
          accessibilityRole="button"
          accessibilityLabel="关闭节点状态"
          onPress={props.onClose}
          style={{ position: "absolute", top: 0, right: 0, bottom: 0, left: 0 }}
        />
        <View
          style={cardStyle}
          className="overflow-hidden rounded-2xl border border-border bg-sheet-solid"
        >
          <View className="flex-row items-center justify-between border-b border-border/60 bg-header px-3 py-2.5">
            <View className="min-w-0 flex-1 flex-row items-center gap-2">
              <Pressable
                accessibilityRole="button"
                accessibilityLabel="关闭节点状态"
                onPress={props.onClose}
                className="size-8 items-center justify-center rounded-full active:bg-subtle"
              >
                <SymbolView
                  name="xmark"
                  size={16}
                  tintColorClassName="accent-header-foreground"
                />
              </Pressable>
              <AppText className="text-base font-t3-semibold text-header-foreground">
                节点状态
              </AppText>
              <View className="flex-row items-center gap-1 rounded-full bg-muted/70 px-2 py-0.5">
                <View
                  className={`size-1.5 rounded-full ${online === nodes.length && nodes.length > 0 ? "bg-success" : "bg-warning"}`}
                />
                <AppText className="text-xs tabular-nums text-foreground-muted">
                  {online}/{nodes.length}
                </AppText>
              </View>
            </View>
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt("Refresh")}
              accessibilityState={{ disabled: refreshing, busy: refreshing }}
              disabled={refreshing}
              onPress={refresh}
              className="size-8 items-center justify-center rounded-full active:bg-subtle"
            >
              <SymbolView
                name="arrow.clockwise"
                size={17}
                tintColorClassName="accent-header-foreground"
              />
            </Pressable>
          </View>
          <ScrollView style={{ flexGrow: 0 }} contentContainerClassName="pb-1">
            {nodes.map((node) => (
              <View
                key={node.environmentId}
                className="gap-1.5 border-b border-border/40 px-3.5 py-2.5"
              >
                <View className="flex-row items-center gap-2">
                  <View
                    className={`size-2 rounded-full ${node.status === "reachable" ? "bg-success" : node.status === "expired" ? "bg-warning" : "bg-foreground-muted/40"}`}
                  />
                  <AppText className="min-w-0 flex-1 text-sm font-t3-medium" numberOfLines={1}>
                    {node.label}
                  </AppText>
                  <AppText
                    className={
                      node.status === "reachable"
                        ? "text-xs text-success"
                        : node.status === "expired"
                          ? "text-xs text-warning"
                          : "text-xs text-foreground-muted"
                    }
                  >
                    {node.status === "reachable"
                      ? "可访问"
                      : node.status === "expired"
                        ? "已过期"
                        : node.status === "checking"
                          ? "检测中…"
                          : "离线"}
                  </AppText>
                </View>
                {node.resources ? (
                  <ResourceValues data={node.resources} />
                ) : node.direct ? (
                  <DirectNodeResources environmentId={node.environmentId} />
                ) : null}
              </View>
            ))}
          </ScrollView>
          <View className="flex-row items-center justify-between border-t border-border/60 px-3.5 py-2.5">
            <AppText className="text-xs tabular-nums text-foreground-muted">
              {online}/{nodes.length}
            </AppText>
            <Button label="连接" icon="arrow.right" size="compact" onPress={openEnvironments} />
          </View>
        </View>
      </View>
    </Modal>
  );
}

function ResourceValues(props: { readonly data: HostResourcesSnapshot | null | undefined }) {
  if (!props.data) {
    return <AppText className="pl-5 text-xs text-foreground-muted/60">—</AppText>;
  }
  const data = props.data;
  const used = usedMemory(data);
  const gpu = data.gpuUtilization ?? [];
  const gpuMemory = data.gpuMemory ?? [];
  const gpuCount = Math.max(gpu.length, gpuMemory.length);
  const gpuMeters = Array.from({ length: gpuCount }, (_, index) => {
    const utilization = gpu[index] ?? null;
    const memory = gpuMemory[index] ?? null;
    if (utilization === null && memory === null) return null;
    return {
      label: gpuCount > 1 ? `GPU ${index + 1}` : "GPU",
      percent: utilization,
      barPercent: memory ? (memory.usedBytes / memory.totalBytes) * 100 : undefined,
      detail: memory
        ? `(${formatGigabytes(memory.usedBytes)}/${formatGigabytes(memory.totalBytes)}G)`
        : undefined,
    };
  }).filter((meter) => meter !== null);

  return (
    <View className="flex-row flex-wrap justify-between gap-y-1.5 pl-4">
      {data.cpuUtilization !== null ? (
        <ResourceMeter
          label="CPU"
          percent={data.cpuUtilization * 100}
          detail={data.cpuCount > 0 ? `(${data.cpuCount}C)` : undefined}
        />
      ) : null}
      {data.totalMemoryBytes > 0 ? (
        <ResourceMeter
          label="MEM"
          percent={(used / data.totalMemoryBytes) * 100}
          detail={`(${formatGigabytes(used)}/${formatGigabytes(data.totalMemoryBytes)}G)`}
        />
      ) : null}
      {gpuMeters.map((meter) => (
        <ResourceMeter key={meter.label} {...meter} />
      ))}
    </View>
  );
}

function ResourceMeter(props: {
  readonly label: string;
  readonly percent: number | null;
  readonly barPercent?: number;
  readonly detail?: string;
}) {
  const visiblePercent = props.percent === null ? null : resourcePercent(props.percent);
  const barPercent = resourcePercent(props.barPercent ?? props.percent ?? 0);
  const tone = resourceTone(barPercent);
  return (
    <View style={{ width: "47.5%" }} className="min-w-0">
      <View className="flex-row items-baseline justify-between gap-1">
        <AppText className="text-[10px] leading-tight text-foreground-muted">{props.label}</AppText>
        <AppText
          className="text-[10px] leading-tight tabular-nums text-foreground-muted"
          numberOfLines={1}
        >
          {visiblePercent === null ? "—" : `${visiblePercent}%`}
          {props.detail ? ` ${props.detail}` : ""}
        </AppText>
      </View>
      <View
        accessibilityRole="progressbar"
        accessibilityLabel={props.label}
        accessibilityValue={{ min: 0, max: 100, now: barPercent }}
        className="mt-1 h-1 overflow-hidden rounded-full bg-muted"
      >
        <View
          className={`h-full rounded-full ${TONE_CLASSES[tone]}`}
          style={{ width: `${barPercent}%` }}
        />
      </View>
    </View>
  );
}
