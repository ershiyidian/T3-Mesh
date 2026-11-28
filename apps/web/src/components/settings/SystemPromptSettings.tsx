import type { ProviderInstanceId } from "@t3tools/contracts";
import { useGT } from "gt-react";
import { useState } from "react";

import { Textarea } from "../ui/textarea";
import { SettingsGroup } from "./SettingsGroup";
import { SettingResetButton, SettingsSection } from "./settingsLayout";
import { useSettingsScope } from "./SettingsScopeContext";
import {
  useScopedSettings,
  useScopedSettingsMixed,
  useUpdateScopedSettings,
} from "./useScopedSettings";

export function SystemPromptSettings() {
  const gt = useGT();
  const settings = useScopedSettings();
  const { scope, targets } = useSettingsScope();
  const scopeKey = targets.map((target) => `${target.environmentId}:${target.projectId}`).join(",");
  const updateSettings = useUpdateScopedSettings();
  const mixed = useScopedSettingsMixed(["systemPrompt"]);
  const isProjectScope = scope.kind === "project" || scope.kind === "checkout";
  const serverValue = mixed ? "" : settings.systemPrompt;
  const [draftState, setDraftState] = useState<{ readonly key: string; readonly value: string } | null>(
    null,
  );
  const draft = draftState?.key === scopeKey ? draftState.value : serverValue;

  const commit = (raw: string) => {
    const value = raw.trim();
    if (mixed ? value.length > 0 : value !== settings.systemPrompt) {
      updateSettings({ systemPrompt: value });
    }
    setDraftState(null);
  };

  return (
    <SettingsSection
      id="system-prompt-agents-md"
      title={isProjectScope ? gt("Project AGENTS.md") : gt("Global AGENTS.md")}
      headerAction={
        mixed || settings.systemPrompt !== "" ? (
          <SettingResetButton
            ariaLabel={gt("Reset AGENTS.md")}
            onClick={() => {
              setDraftState(null);
              updateSettings({ systemPrompt: "" });
            }}
          />
        ) : null
      }
    >
      <SettingsGroup divided={false}>
        <div className="p-3">
          <Textarea
            key={scopeKey}
            aria-label={gt("AGENTS.md")}
            rows={3}
            value={draft}
            placeholder={
              mixed
                ? gt("Different values across projects; entering text overwrites all")
                : isProjectScope
                  ? gt("Project instructions…")
                  : gt("Global instructions…")
            }
            onChange={(event) => {
              setDraftState({ key: scopeKey, value: event.target.value });
            }}
            onBlur={(event) => {
              commit(event.target.value);
            }}
          />
        </div>
      </SettingsGroup>
    </SettingsSection>
  );
}

export function ProviderSystemPromptSettings(props: {
  readonly instanceId: ProviderInstanceId;
  readonly displayName: string;
  readonly readOnly?: boolean;
}) {
  const gt = useGT();
  const settings = useScopedSettings();
  const updateSettings = useUpdateScopedSettings();
  const currentMap = settings.providerSystemPrompts ?? {};
  const currentValue = currentMap[props.instanceId] ?? "";
  const [draftState, setDraftState] = useState<{
    readonly instanceId: ProviderInstanceId;
    readonly value: string;
  } | null>(null);
  const draft = draftState?.instanceId === props.instanceId ? draftState.value : currentValue;

  const saveProviderPrompt = (raw: string) => {
    if (props.readOnly) return;
    const value = raw.trim();
    setDraftState(null);
    if (value === currentValue) return;
    const nextMap: Record<string, string> = { ...currentMap };
    if (value) nextMap[props.instanceId] = value;
    else delete nextMap[props.instanceId];
    updateSettings({ providerSystemPrompts: nextMap });
  };

  return (
    <SettingsSection
      title={gt("AGENTS.md")}
      headerAction={
        !props.readOnly && currentValue !== "" ? (
          <SettingResetButton
            ariaLabel={gt("Reset {name} AGENTS.md", { name: props.displayName })}
            onClick={() => {
              setDraftState(null);
              const nextMap: Record<string, string> = { ...currentMap };
              delete nextMap[props.instanceId];
              updateSettings({ providerSystemPrompts: nextMap });
            }}
          />
        ) : null
      }
    >
      <SettingsGroup divided={false}>
        <div className="p-3">
          <Textarea
            key={`provider-prompt:${props.instanceId}`}
            aria-label={gt("{name} AGENTS.md", { name: props.displayName })}
            rows={4}
            disabled={props.readOnly}
            value={draft}
            placeholder={gt("{name} instructions…", { name: props.displayName })}
            onChange={(event) => {
              setDraftState({ instanceId: props.instanceId, value: event.target.value });
            }}
            onBlur={(event) => {
              saveProviderPrompt(event.target.value);
            }}
          />
        </div>
      </SettingsGroup>
    </SettingsSection>
  );
}
