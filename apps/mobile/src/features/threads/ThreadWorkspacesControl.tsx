import { scopedProjectKey, scopeProjectRef } from "@t3tools/client-runtime/environment";
import {
  effectivePrimaryWorkspace,
  threadWorkspaceOptions,
} from "@t3tools/client-runtime/state/projects";
import {
  AuthAccessReadScope,
  AuthOrchestrationOperateScope,
  type ScopedProjectRef,
  type ScopedThreadRef,
} from "@t3tools/contracts";
import { useGT } from "gt-react-native";
import { useState } from "react";
import { ScrollView, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { AppText } from "../../components/ui/AppText";
import { SymbolView } from "../../components/ui/AppSymbol";
import { Button } from "../../components/ui/Button";
import { NavigationRow } from "../../components/ui/NavigationRow";
import { Sheet } from "../../components/ui/Sheet";
import { useProject, useProjects, useServerConfigs } from "../../state/entities";
import { useEnvironments } from "../../state/environments";
import { peerLinkEnvironment } from "../../state/peerLinks";
import { useEnvironmentQuery } from "../../state/query";
import { useEnvironmentScope } from "../../state/session";
import { threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { useQuietThreadStructure } from "../../state/use-thread-detail";

export function ThreadWorkspacesControl({ threadRef }: { readonly threadRef: ScopedThreadRef }) {
  const gt = useGT();
  const structure = useQuietThreadStructure(threadRef);
  const canEdit = useEnvironmentScope(threadRef.environmentId, AuthOrchestrationOperateScope);
  const [open, setOpen] = useState(false);
  const thread = structure?.projection.thread;
  const project = useProject(
    thread ? scopeProjectRef(threadRef.environmentId, thread.projectId) : null,
  );
  const config = useServerConfigs().get(threadRef.environmentId);
  if (!thread || !canEdit) return null;

  const saved = thread.additionalWorkspaces ?? [];
  const primaryWorkspace = effectivePrimaryWorkspace({
    primary: thread.primaryWorkspace,
    selected: saved,
    projectRoot: project?.workspaceRoot,
    scratchRoot: config?.scratchWorkspaceRoot,
    automaticRoot: config?.automaticProjectsRoot,
  });
  return (
    <>
      <NavigationRow
        title={
          saved.length === 0
            ? gt("Workspaces")
            : gt("Workspaces ({count})", { count: saved.length })
        }
        leading={<SymbolView name="folder" size={18} />}
        onPress={() => setOpen(true)}
      />
      {open ? (
        <ThreadWorkspacesSheet
          threadRef={threadRef}
          primary={scopeProjectRef(threadRef.environmentId, thread.projectId)}
          savedPrimary={primaryWorkspace}
          persistedPrimary={thread.primaryWorkspace ?? null}
          saved={saved}
          onClose={() => setOpen(false)}
        />
      ) : null}
    </>
  );
}

function ThreadWorkspacesSheet({
  threadRef,
  primary,
  savedPrimary,
  persistedPrimary,
  saved,
  onClose,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly primary: ScopedProjectRef;
  readonly savedPrimary: ScopedProjectRef | null;
  readonly persistedPrimary: ScopedProjectRef | null;
  readonly saved: ReadonlyArray<ScopedProjectRef>;
  readonly onClose: () => void;
}) {
  const gt = useGT();
  const insets = useSafeAreaInsets();
  const canReadLinks = useEnvironmentScope(threadRef.environmentId, AuthAccessReadScope);
  const projects = useProjects();
  const configs = useServerConfigs();
  const { environments } = useEnvironments();
  const [selection, setSelection] = useState(
    () => new Map(saved.map((ref) => [scopedProjectKey(ref), ref])),
  );
  const [selectedPrimary, setSelectedPrimary] = useState<ScopedProjectRef | null>(savedPrimary);
  const [pending, setPending] = useState(false);
  const [failed, setFailed] = useState(false);
  const update = useAtomCommand(threadEnvironment.updateMetadata, { reportFailure: false });
  const links = useEnvironmentQuery(
    canReadLinks
      ? peerLinkEnvironment.list({
          environmentId: threadRef.environmentId,
          input: { includeWorkspaces: true },
        })
      : null,
  );
  const options = threadWorkspaceOptions({
    primary,
    saved,
    projects,
    configs,
    environments,
    links: links.data?.links ?? [],
  });
  const selectedPrimaryKey = selectedPrimary === null ? null : scopedProjectKey(selectedPrimary);
  const persistedPrimaryKey = persistedPrimary === null ? null : scopedProjectKey(persistedPrimary);
  const savedPrimaryKey = savedPrimary === null ? null : scopedProjectKey(savedPrimary);
  const primaryChanged = selectedPrimaryKey !== persistedPrimaryKey;
  const changed =
    selectedPrimaryKey !== savedPrimaryKey ||
    selection.size !== saved.length ||
    saved.some((ref) => !selection.has(scopedProjectKey(ref)));

  async function save() {
    if (!changed || pending) return;
    setPending(true);
    setFailed(false);
    const result = await update({
      environmentId: threadRef.environmentId,
      input: {
        threadId: threadRef.threadId,
        additionalWorkspaces: [...selection.values()],
        ...(primaryChanged ? { primaryWorkspace: selectedPrimary } : {}),
      },
    });
    setPending(false);
    if (result._tag === "Success") onClose();
    else setFailed(true);
  }

  return (
    <Sheet title={gt("Workspaces")} onClose={onClose} dismissDisabled={pending}>
      <ScrollView contentInsetAdjustmentBehavior="automatic">
        {[...options].map(([key, { ref, title, detail }]) => (
          <View key={key}>
            <NavigationRow
              title={title}
              subtitle={detail}
              accessibilityRole="checkbox"
              accessibilityState={{ checked: selection.has(key) }}
              disabled={pending}
              trailing={selection.has(key) ? <SymbolView name="checkmark" size={18} /> : null}
              onPress={() => {
                const next = new Map(selection);
                if (next.has(key)) {
                  next.delete(key);
                  if (selectedPrimary !== null && scopedProjectKey(selectedPrimary) === key)
                    setSelectedPrimary(null);
                } else next.set(key, ref);
                setSelection(next);
              }}
            />
            {selection.has(key) ? (
              <Button
                label={
                  selectedPrimary !== null && scopedProjectKey(selectedPrimary) === key
                    ? gt("Primary")
                    : gt("Set as primary")
                }
                disabled={
                  pending || (selectedPrimary !== null && scopedProjectKey(selectedPrimary) === key)
                }
                onPress={() => setSelectedPrimary(ref)}
              />
            ) : null}
          </View>
        ))}
        <View className="gap-3 p-4" style={{ paddingBottom: Math.max(16, insets.bottom) }}>
          {links.isPending ? <AppText>{gt("Loading linked workspaces…")}</AppText> : null}
          {!links.isPending && options.size === 0 ? (
            <AppText>{gt("No workspaces available.")}</AppText>
          ) : null}
          {failed ? (
            <AppText accessibilityRole="alert">{gt("Could not save workspaces")}</AppText>
          ) : null}
          <Button
            label={gt("Save workspaces")}
            tone="primary"
            fullWidth
            disabled={!changed}
            loading={pending}
            onPress={() => void save()}
          />
        </View>
      </ScrollView>
    </Sheet>
  );
}
