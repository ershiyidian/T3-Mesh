import { useGT, useMessages } from "gt-react-native";
import { memo } from "react";
import { Pressable, View } from "react-native";
import type {
  EnvironmentProject,
  EnvironmentThreadShell,
} from "@t3tools/client-runtime/state/shell";

import { AppText as Text } from "../../components/ui/AppText";
import { SymbolView } from "../../components/ui/AppSymbol";
import { RowPressable } from "../../components/ui/RowPressable";
import { ProjectFavicon } from "../../components/ProjectFavicon";
import { ProviderInstanceIcon, providerInstanceNameLabel } from "../../components/ProviderIcon";
import { cn } from "../../lib/cn";
import { useUniwindTheme } from "../../lib/useUniwindTheme";
import { useThreadPr } from "../../state/use-thread-pr";
import type { ThreadListProvider } from "../../state/thread-list-environments";
import { PullRequestGlyph } from "../pull-requests/pullRequestGlyphs";
import {
  getThreadListV2RowAppearance,
  selectedThreadRowColors,
  THREAD_LIST_V2_MONO_FONT as MONO_FONT,
} from "./thread-list-v2-row-appearance";
import {
  resolveThreadListV2RowStatus,
  threadHasUnseenCompletion,
  type ThreadListV2ThreadListItem,
} from "./threadListV2";
import type { ThreadRowProviderInstance } from "./thread-provider-instance";
import { QueuedMessageIcon } from "./queued-message-icon";

export const BoringProjectFolderHeader = memo(function BoringProjectFolderHeader(props: {
  readonly title: string;
  readonly count: number;
  readonly collapsed: boolean;
  readonly project: EnvironmentProject | null;
  readonly isScratch: boolean;
  readonly onToggle: () => void;
}) {
  const gt = useGT();
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={props.title}
      accessibilityHint={
        props.collapsed ? gt("Expands the project folder.") : gt("Collapses the project folder.")
      }
      accessibilityState={{ expanded: !props.collapsed }}
      onPress={props.onToggle}
      className="mt-2 flex-row items-center gap-2.5 px-3 py-2"
      style={({ pressed }) => ({ opacity: pressed ? 0.65 : 1 })}
    >
      {props.project && !props.isScratch ? (
        <ProjectFavicon
          environmentId={props.project.environmentId}
          faviconPath={props.project.faviconPath}
          projectIcon={props.project.projectIcon}
          size={20}
          projectTitle={props.project.title}
          workspaceRoot={props.project.workspaceRoot}
        />
      ) : (
        <View className="h-5 w-5 items-center justify-center rounded border border-dashed border-drawer-foreground-muted/50">
          <SymbolView
            name="folder"
            size={11}
            tintColorClassName="accent-drawer-foreground-muted"
            type="monochrome"
          />
        </View>
      )}
      <Text
        className="flex-1 text-sm font-t3-semibold text-drawer-foreground"
        numberOfLines={1}
      >
        {props.title}
      </Text>
      {props.collapsed ? (
        <Text className="text-xs tabular-nums text-drawer-foreground-muted">{props.count}</Text>
      ) : null}
      <SymbolView
        name="chevron.down"
        size={11}
        tintColorClassName="accent-drawer-foreground-muted"
        type="monochrome"
        style={{ transform: [{ rotate: props.collapsed ? "-90deg" : "0deg" }] }}
      />
    </Pressable>
  );
});

export const BoringFolderThreadRow = memo(function BoringFolderThreadRow(props: {
  readonly threadItem: ThreadListV2ThreadListItem;
  readonly multiline: boolean;
  readonly selected: boolean;
  readonly providers: ReadonlyArray<ThreadListProvider> | undefined;
  readonly providerInstance: ThreadRowProviderInstance | null;
  readonly environmentLabel: string | null;
  readonly onSelectThread: (thread: EnvironmentThreadShell) => void;
}) {
  const m = useMessages();
  const gt = useGT();
  const theme = useUniwindTheme();
  const thread = props.threadItem.item.thread;
  const selected = props.selected;
  const rowAppearance = getThreadListV2RowAppearance(theme, true, selected);
  const status = resolveThreadListV2RowStatus(thread);
  const isUnread = status === "ready" && threadHasUnseenCompletion(thread);
  const timeLabel = props.threadItem.timeLabel ? m(props.threadItem.timeLabel) : "";
  const pr = useThreadPr(thread);
  const providerIconUrl = props.providers?.find(
    (candidate) =>
      candidate.instanceId ===
      (thread.runtime?.providerInstanceId ?? thread.modelSelection.instanceId),
  )?.iconUrl;
  const providerNameLabel = props.providerInstance
    ? providerInstanceNameLabel({
        provider: props.providerInstance.driverKind,
        iconUrl: providerIconUrl,
        displayName: props.providerInstance.displayName,
        showBadge: props.providerInstance.showBadge,
      })
    : null;

  const trailingStatus =
    status === "working"
      ? { label: gt("Working"), className: "text-adaptive-sky-600-400" }
      : status === "failed"
        ? { label: gt("Failed"), className: "text-danger-foreground" }
        : status === "approval"
          ? { label: gt("Approval"), className: "text-warning-foreground" }
          : status === "input"
            ? { label: gt("Input"), className: "text-adaptive-indigo-600-300" }
            : isUnread
              ? { label: gt("Done"), className: "text-adaptive-emerald-700-300" }
              : null;

  return (
    <RowPressable
      accessibilityRole="button"
      accessibilityLabel={thread.title}
      accessibilityState={{ selected }}
      onPress={() => props.onSelectThread(thread)}
      className={cn(
        "mx-2 rounded-xl pl-8 pr-3 py-2",
        selected ? "bg-primary/15" : "bg-transparent",
      )}
      interactionClassName={rowAppearance.interactionClassName}
      interactionOpacity={rowAppearance.interactionOpacity}
    >
      <View className="flex-row items-center gap-2">
        <Text
          className={cn(
            "flex-1 text-sm",
            selected
              ? "font-t3-medium text-drawer-foreground"
              : isUnread
                ? "font-t3-medium text-drawer-foreground"
                : "text-drawer-foreground/90",
          )}
          numberOfLines={1}
        >
          {thread.title}
        </Text>
        {props.threadItem.hasQueuedMessages ? <QueuedMessageIcon selected={selected} /> : null}
        {trailingStatus ? (
          <Text className={cn("text-xs font-t3-medium", trailingStatus.className)}>
            {trailingStatus.label}
          </Text>
        ) : timeLabel ? (
          <Text
            className={cn(
              "text-xs tabular-nums",
              selected
                ? selectedThreadRowColors.mutedForegroundClassName
                : rowAppearance.tertiaryForegroundClassName,
            )}
          >
            {timeLabel}
          </Text>
        ) : null}
      </View>
      {props.multiline ? (
        <View className="mt-1 flex-row items-center gap-2">
          {thread.branch ? (
            <Text
              className="shrink text-xs text-drawer-foreground-muted"
              numberOfLines={1}
              style={{ fontFamily: MONO_FONT }}
            >
              {thread.branch}
            </Text>
          ) : null}
          {pr ? (
            <View className="flex-row items-center gap-1">
              <SymbolView
                name={PullRequestGlyph.pullRequest}
                size={11}
                tintColorClassName="accent-drawer-foreground-muted"
              />
              <Text
                className="text-xs text-drawer-foreground-muted"
                style={{ fontFamily: MONO_FONT }}
              >
                {pr.label}
              </Text>
            </View>
          ) : null}
          {props.providerInstance ? (
            <View className="flex-row items-center gap-1">
              <ProviderInstanceIcon
                iconUrl={providerIconUrl}
                provider={props.providerInstance.driverKind}
                size={12}
                displayName={props.providerInstance.displayName}
                accentColor={props.providerInstance.accentColor}
                showBadge={props.providerInstance.showBadge}
                surfaceColor={rowAppearance.providerIconSurfaceColor}
              />
              {providerNameLabel ? (
                <Text className="text-xs text-drawer-foreground-muted" numberOfLines={1}>
                  {providerNameLabel}
                </Text>
              ) : null}
            </View>
          ) : null}
          {!thread.branch && !pr && !props.providerInstance && props.environmentLabel ? (
            <Text className="text-xs text-drawer-foreground-muted" numberOfLines={1}>
              {props.environmentLabel}
            </Text>
          ) : null}
        </View>
      ) : null}
    </RowPressable>
  );
});
