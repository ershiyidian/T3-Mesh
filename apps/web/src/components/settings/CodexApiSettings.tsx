import {
  AuthAccessWriteScope,
  AuthProvidersManageScope,
  type EnvironmentId,
  type MeshCodexApiUpdate,
} from "@t3tools/contracts";
import * as Redacted from "effect/Redacted";
import { useGT, T } from "gt-react";
import { useState } from "react";
import { useEnvironments } from "../../state/environments";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentScope, useEnvironmentsWithScope } from "../../state/session";
import { useAtomCommand } from "../../state/use-atom-command";
import { Button } from "../ui/button";
import { Checkbox } from "../ui/checkbox";
import { Input } from "../ui/input";
import {
  Dialog,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";
import { toastManager } from "../ui/toast";
import { SettingsRow } from "./settingsLayout";

export function CodexApiSettings({
  environmentId,
  baseUrl,
  hasApiKey,
}: {
  environmentId: EnvironmentId;
  baseUrl: string;
  hasApiKey: boolean;
}) {
  const canShare = useEnvironmentScope(environmentId, AuthAccessWriteScope);
  const [dialog, setDialog] = useState<"configure" | "share" | null>(null);
  return (
    <>
      <SettingsRow
        title={<T>Codex API account</T>}
        control={
          <div className="flex items-center gap-2">
            {hasApiKey && canShare ? (
              <Button size="sm" variant="outline" onClick={() => setDialog("share")}>
                <T>Share API settings</T>
              </Button>
            ) : null}
            <Button size="sm" variant="outline" onClick={() => setDialog("configure")}>
              <T>Configure API</T>
            </Button>
          </div>
        }
      />
      {dialog === "configure" ? (
        <ConfigureCodexApiDialog
          environmentId={environmentId}
          baseUrl={baseUrl}
          hasApiKey={hasApiKey}
          onClose={() => setDialog(null)}
        />
      ) : dialog === "share" ? (
        <ShareCodexApiDialog environmentId={environmentId} onClose={() => setDialog(null)} />
      ) : null}
    </>
  );
}

function ConfigureCodexApiDialog({
  environmentId,
  baseUrl,
  hasApiKey,
  onClose,
}: {
  environmentId: EnvironmentId;
  baseUrl: string;
  hasApiKey: boolean;
  onClose: () => void;
}) {
  const gt = useGT();
  const update = useAtomCommand(serverEnvironment.meshCodexApiUpdate, { reportFailure: false });
  const [address, setAddress] = useState(baseUrl);
  const [key, setKey] = useState("");
  const [saving, setSaving] = useState(false);
  const [failed, setFailed] = useState(false);

  const submit = async (input: MeshCodexApiUpdate) => {
    setSaving(true);
    setFailed(false);
    const result = await update({ environmentId, input });
    setSaving(false);
    if (result._tag === "Success") onClose();
    else setFailed(true);
  };

  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open && !saving) onClose();
      }}
    >
      <DialogPopup showCloseButton={!saving}>
        <form
          onSubmit={(event) => {
            event.preventDefault();
            if (!saving && key.trim()) {
              void submit({ operation: "save", baseUrl: address, apiKey: Redacted.make(key) });
            }
          }}
        >
          <DialogHeader>
            <DialogTitle>
              <T>Configure Codex API</T>
            </DialogTitle>
          </DialogHeader>
          <DialogPanel>
            <label className="block space-y-1.5 text-sm">
              <span>
                <T>API base URL</T>
              </span>
              <Input
                value={address}
                onChange={(event) => setAddress(event.target.value)}
                placeholder="https://api.openai.com/v1"
                disabled={saving}
              />
            </label>
            <label className="block space-y-1.5 text-sm">
              <span>
                <T>API key</T>
              </span>
              <Input
                type="password"
                autoComplete="off"
                value={key}
                onChange={(event) => setKey(event.target.value)}
                disabled={saving}
              />
            </label>
            {failed ? (
              <p role="alert" className="text-sm text-destructive">
                <T>Could not save Codex API settings.</T>
              </p>
            ) : null}
          </DialogPanel>
          <DialogFooter>
            {hasApiKey ? (
              <Button
                type="button"
                variant="ghost-destructive"
                disabled={saving}
                onClick={() => void submit({ operation: "remove" })}
              >
                <T>Remove API settings</T>
              </Button>
            ) : null}
            <Button type="button" variant="outline" disabled={saving} onClick={onClose}>
              <T>Cancel</T>
            </Button>
            <Button type="submit" disabled={saving || !key.trim()}>
              {saving ? gt("Saving…") : gt("Save API settings")}
            </Button>
          </DialogFooter>
        </form>
      </DialogPopup>
    </Dialog>
  );
}

function ShareCodexApiDialog({
  environmentId,
  onClose,
}: {
  environmentId: EnvironmentId;
  onClose: () => void;
}) {
  const gt = useGT();
  const { environments } = useEnvironments();
  const permitted = useEnvironmentsWithScope(environments, AuthProvidersManageScope);
  const targets = environments.filter(
    (device) =>
      device.environmentId !== environmentId &&
      device.serverConfig?.environment.capabilities.meshCodexApiSharing &&
      permitted.has(device.environmentId),
  );
  const readRecipient = useAtomCommand(serverEnvironment.meshCodexApiRecipient, {
    reportFailure: false,
  });
  const seal = useAtomCommand(serverEnvironment.meshCodexApiSeal, { reportFailure: false });
  const install = useAtomCommand(serverEnvironment.meshCodexApiInstall, { reportFailure: false });
  const [selected, setSelected] = useState<ReadonlySet<EnvironmentId>>(new Set());
  const [failed, setFailed] = useState<ReadonlySet<EnvironmentId>>(new Set());
  const [sending, setSending] = useState(false);
  const ready = targets.filter(
    (device) => device.connection.phase === "connected" && selected.has(device.environmentId),
  );

  const share = async () => {
    setSending(true);
    const results = await Promise.allSettled(
      ready.map(async ({ environmentId: targetId }) => {
        const recipient = await readRecipient({ environmentId: targetId, input: {} });
        if (recipient._tag !== "Success" || recipient.value.environmentId !== targetId)
          return false;
        const envelope = await seal({ environmentId, input: recipient.value });
        if (envelope._tag !== "Success") return false;
        const installed = await install({ environmentId: targetId, input: envelope.value });
        return installed._tag === "Success";
      }),
    );
    const unsuccessful = new Set(
      ready
        .filter((_, index) => {
          const result = results[index];
          return result?.status !== "fulfilled" || !result.value;
        })
        .map((device) => device.environmentId),
    );
    const shared = ready.length - unsuccessful.size;
    if (shared > 0) {
      toastManager.add({
        type: "success",
        title: gt("Shared Codex API settings with {count} devices", { count: shared }),
      });
    }
    setSending(false);
    setFailed(unsuccessful);
    setSelected(unsuccessful);
    if (unsuccessful.size === 0) onClose();
  };

  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open && !sending) onClose();
      }}
    >
      <DialogPopup showCloseButton={!sending}>
        <DialogHeader>
          <DialogTitle>
            <T>Share Codex API settings</T>
          </DialogTitle>
          <DialogDescription>
            <T>Choose the devices that can use this API account.</T>
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          {targets.length === 0 ? (
            <p className="text-sm text-muted-foreground">
              <T>Pair another T3 Mesh device with permission to manage its providers.</T>
            </p>
          ) : (
            targets.map((device) => {
              const id = device.environmentId;
              const connected = device.connection.phase === "connected";
              return (
                <label key={id} className="flex items-center gap-3 py-1.5 text-sm">
                  <Checkbox
                    checked={selected.has(id)}
                    disabled={!connected || sending}
                    onCheckedChange={(checked) => {
                      setSelected((previous) => {
                        const next = new Set(previous);
                        if (checked) next.add(id);
                        else next.delete(id);
                        return next;
                      });
                    }}
                  />
                  <span className="min-w-0 flex-1 truncate">{device.label}</span>
                  {!connected ? (
                    <span className="text-muted-foreground">
                      <T>Offline</T>
                    </span>
                  ) : failed.has(id) ? (
                    <span className="text-destructive">
                      <T>Could not share</T>
                    </span>
                  ) : null}
                </label>
              );
            })
          )}
        </DialogPanel>
        <DialogFooter>
          <Button variant="outline" onClick={onClose} disabled={sending}>
            <T>Cancel</T>
          </Button>
          <Button onClick={() => void share()} disabled={sending || ready.length === 0}>
            {sending ? <T>Sharing…</T> : <T>Share API settings</T>}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}
