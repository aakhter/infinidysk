import { useEffect, useState } from "react";
import { useMutation, useQuery } from "@tanstack/react-query";
import { useTranslation } from "react-i18next";
import { CircleAlert, Info, Loader2, Pencil, PlugZap, Plus, Trash2 } from "lucide-react";
import { api, body, type Schemas } from "../api/client";
import { MASK, notAPassword, usePatchSettings, useSettings, uuid } from "../settings";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  ConfirmButton,
  EditorSheet,
  Empty,
  Failure,
  Field,
  IconButton,
  Loading,
  SettingsPanel,
  SettingsSection,
  Status,
  Toggle,
} from "../ui";

type SabCfg = Schemas["ExternalSab"];
type SabServer = Schemas["ExternalSabServer"];
type SabServerStatus = Schemas["ExternalSabServerStatus"];

/** External SABnzbd coordination settings and live server status. */
export function ExternalSabSettings({ title, description }: { title: string; description: string }) {
  const { t } = useTranslation();
  const settings = useSettings();
  const save = usePatchSettings();
  const [editing, setEditing] = useState<SabServer | null>(null);
  const status = useQuery({
    queryKey: ["external-sab-status"],
    queryFn: () => body(api.GET("/api/v1/external-sab/status")),
    refetchInterval: 5000,
  }).data;

  if (settings.isPending || settings.isError)
    return (
      <SettingsSection title={title} description={description}>
        {settings.isError ? <Failure error={settings.error} /> : <Loading />}
      </SettingsSection>
    );

  const view = settings.data;
  const locked = view.locked.some((l) => l === "external_sab" || l.startsWith("external_sab."));
  const cfg = view.settings.external_sab;
  const servers = cfg.servers;
  const existing = editing !== null && servers.some((s) => s.id === editing.id);

  const patchCfg = (patch: Partial<SabCfg>, after?: () => void) =>
    save.mutate(
      { revision: view.revision, changes: { external_sab: { ...cfg, ...patch } } },
      { onSuccess: after },
    );
  const storeServers = (next: SabServer[], after?: () => void) => patchCfg({ servers: next }, after);

  const add = () => {
    save.reset();
    setEditing({
      id: uuid(),
      name: "",
      url: "",
      api_key: "",
      enabled: true,
      pause_on_playback: true,
      prefetch_connection_percent: 70,
      prefetch_min_connections: 2,
    });
  };

  const addButton = (variant: "default" | "outline") => (
    <Button variant={variant} disabled={locked} onClick={add}>
      <Plus />
      {t("external_sab.add")}
    </Button>
  );

  const stateTone =
    status?.state === "playing"
      ? "warning"
      : status?.state === "prefetching"
        ? "success"
        : "muted";
  const stateLabel =
    status?.state === "playing"
      ? t("external_sab.state.playing")
      : status?.state === "prefetching"
        ? t("external_sab.state.prefetching")
        : t("external_sab.state.idle");

  return (
    <SettingsSection title={title} description={description} actions={addButton("default")}>
      {locked && (
        <Alert>
          <Info />
          <AlertDescription>{t("external_sab.locked")}</AlertDescription>
        </Alert>
      )}
      {save.isError && editing === null && <Failure error={save.error} />}

      <SettingsPanel title={t("external_sab.coordination.title")}>
        <p className="text-muted-foreground text-xs">{t("external_sab.coordination.description")}</p>
        <div className="flex items-center justify-between gap-3 pb-2">
          <span className="text-muted-foreground text-xs">{t("external_sab.state.label")}</span>
          <Status tone={cfg.enabled ? stateTone : "muted"}>
            {cfg.enabled ? stateLabel : t("common.disabled")}
          </Status>
        </div>
        <Toggle
          id="ext-sab-enabled"
          label={t("external_sab.coordination.enabled")}
          disabled={locked || save.isPending}
          checked={cfg.enabled}
          onChange={(enabled) => patchCfg({ enabled })}
        />
        <Toggle
          id="ext-sab-verify-plex"
          label={t("external_sab.coordination.verify_plex")}
          hint={t("external_sab.coordination.verify_plex_hint")}
          disabled={locked || save.isPending}
          checked={cfg.verify_plex_sessions}
          onChange={(verify_plex_sessions) => patchCfg({ verify_plex_sessions })}
        />
        <Toggle
          id="ext-sab-skip-cached"
          label={t("external_sab.coordination.skip_cached")}
          hint={t("external_sab.coordination.skip_cached_hint")}
          disabled={locked || save.isPending}
          checked={cfg.skip_when_cached}
          onChange={(skip_when_cached) => patchCfg({ skip_when_cached })}
        />
        <NumberSetting
          id="ext-sab-pause-duration"
          label={t("external_sab.coordination.pause_duration")}
          value={cfg.pause_duration_minutes}
          min={5}
          max={120}
          disabled={locked || save.isPending}
          onCommit={(pause_duration_minutes) => patchCfg({ pause_duration_minutes })}
        />
        <NumberSetting
          id="ext-sab-pause-refresh"
          label={t("external_sab.coordination.pause_refresh")}
          value={cfg.pause_refresh_minutes}
          min={1}
          max={Math.max(1, cfg.pause_duration_minutes - 1)}
          disabled={locked || save.isPending}
          onCommit={(pause_refresh_minutes) => patchCfg({ pause_refresh_minutes })}
        />
        <NumberSetting
          id="ext-sab-start-debounce"
          label={t("external_sab.coordination.start_debounce")}
          value={cfg.start_debounce_seconds}
          min={0}
          max={60}
          disabled={locked || save.isPending}
          onCommit={(start_debounce_seconds) => patchCfg({ start_debounce_seconds })}
        />
        <NumberSetting
          id="ext-sab-stop-debounce"
          label={t("external_sab.coordination.stop_debounce")}
          value={cfg.stop_debounce_seconds}
          min={0}
          max={600}
          disabled={locked || save.isPending}
          onCommit={(stop_debounce_seconds) => patchCfg({ stop_debounce_seconds })}
        />
        <Toggle
          id="ext-sab-rebalance-prefetch"
          label={t("external_sab.coordination.rebalance_on_prefetch")}
          hint={t("external_sab.coordination.rebalance_on_prefetch_hint")}
          disabled={locked || save.isPending}
          checked={cfg.rebalance_on_prefetch}
          onChange={(rebalance_on_prefetch) => patchCfg({ rebalance_on_prefetch })}
        />
        <NumberSetting
          id="ext-sab-prefetch-debounce"
          label={t("external_sab.coordination.prefetch_debounce")}
          value={cfg.prefetch_debounce_seconds}
          min={10}
          max={1800}
          disabled={locked || save.isPending}
          onCommit={(prefetch_debounce_seconds) => patchCfg({ prefetch_debounce_seconds })}
        />
      </SettingsPanel>

      {servers.length === 0 ? (
        <Empty title={t("external_sab.empty.title")} action={!locked && addButton("outline")}>
          {t("external_sab.empty.description")}
        </Empty>
      ) : (
        <ul className="bg-card divide-y rounded-lg border">
          {servers.map((s) => (
            <li key={s.id} className="flex items-start gap-3 px-3 py-2.5">
              <div className={s.enabled === false ? "min-w-0 flex-1 opacity-60" : "min-w-0 flex-1"}>
                <div className="flex flex-wrap items-center gap-2">
                  <span className="truncate font-medium">{s.name}</span>
                  {s.enabled === false && <Badge variant="outline">{t("common.disabled")}</Badge>}
                  {s.pause_on_playback !== false && s.enabled !== false && (
                    <Badge variant="secondary">{t("external_sab.badge.pause")}</Badge>
                  )}
                  {s.enabled !== false && (s.prefetch_connection_percent ?? 100) < 100 && (
                    <Badge variant="outline">
                      {t("external_sab.badge.prefetch_percent", {
                        percent: s.prefetch_connection_percent,
                      })}
                    </Badge>
                  )}
                </div>
                <div className="text-muted-foreground truncate font-mono text-xs">{s.url}</div>
                {s.enabled !== false && (
                  <ServerSummary status={status?.servers.find((st) => st.id === s.id)} />
                )}
              </div>
              <div className="flex shrink-0 gap-0.5 max-sm:[&_button]:size-9">
                <IconButton
                  label={locked ? t("external_sab.view", { name: s.name }) : t("external_sab.edit", { name: s.name })}
                  onClick={() => {
                    save.reset();
                    setEditing(s);
                  }}
                >
                  <Pencil />
                </IconButton>
                {!locked && (
                  <ConfirmButton
                    icon={<Trash2 />}
                    label={t("external_sab.remove.label", { name: s.name })}
                    title={t("external_sab.remove.title", { name: s.name })}
                    message={t("external_sab.remove.message")}
                    confirm={t("common.remove")}
                    onConfirm={() => storeServers(servers.filter((x) => x.id !== s.id))}
                  />
                )}
              </div>
            </li>
          ))}
        </ul>
      )}

      <SabServerSheet
        server={editing}
        existing={existing}
        locked={locked}
        error={editing ? save.error : null}
        saving={save.isPending}
        onSave={(s) =>
          storeServers(
            existing ? servers.map((x) => (x.id === s.id ? s : x)) : [...servers, s],
            () => setEditing(null),
          )
        }
        onClose={() => setEditing(null)}
      />
    </SettingsSection>
  );
}

function ServerSummary({ status }: { status?: SabServerStatus }) {
  const { t } = useTranslation();
  if (!status) return null;
  if (status.last_error) {
    return (
      <div className="flex min-w-0 items-center gap-2 text-xs">
        <Status tone="destructive">{t("external_sab.status.error")}</Status>
        <span lang="en" className="text-muted-foreground truncate">
          {status.last_error}
        </span>
      </div>
    );
  }
  if (status.paused_by_us) {
    return (
      <Status tone="warning" className="text-xs">
        {t("external_sab.status.paused")}
      </Status>
    );
  }
  if (status.rebalanced.length > 0) {
    return (
      <div className="flex flex-wrap items-center gap-2 text-xs">
        <Status tone="success">{t("external_sab.status.rebalanced")}</Status>
        <span className="text-muted-foreground font-mono">
          {status.rebalanced
            .map((r) => `${r.host}: ${r.active_connections}/${r.original_connections}`)
            .join(", ")}
        </span>
      </div>
    );
  }
  return (
    <Status tone="muted" className="text-xs">
      {t("external_sab.status.idle")}
    </Status>
  );
}

function NumberSetting({
  id,
  label,
  value,
  min,
  max,
  disabled,
  onCommit,
}: {
  id: string;
  label: string;
  value: number;
  min: number;
  max: number;
  disabled: boolean;
  onCommit: (next: number) => void;
}) {
  const [draft, setDraft] = useState(String(value));
  useEffect(() => setDraft(String(value)), [value]);
  const commit = () => {
    const parsed = Number.parseInt(draft, 10);
    if (!Number.isFinite(parsed) || parsed < min || parsed > max || parsed === value) {
      setDraft(String(value));
      return;
    }
    onCommit(parsed);
  };
  return (
    <Field id={id} label={label} layout="row">
      <Input
        id={id}
        type="number"
        min={min}
        max={max}
        disabled={disabled}
        className="w-28 font-mono"
        value={draft}
        onChange={(e) => setDraft(e.target.value)}
        onBlur={commit}
        onKeyDown={(e) => {
          if (e.key === "Enter") {
            e.preventDefault();
            commit();
          }
        }}
      />
    </Field>
  );
}

function SabServerSheet({
  server,
  existing,
  locked,
  error,
  saving,
  onSave,
  onClose,
}: {
  server: SabServer | null;
  existing: boolean;
  locked: boolean;
  error: Error | null;
  saving: boolean;
  onSave: (server: SabServer) => void;
  onClose: () => void;
}) {
  const { t } = useTranslation();
  const [draft, setDraft] = useState<SabServer | null>(server);
  useEffect(() => setDraft(server), [server]);
  const set = (patch: Partial<SabServer>) => setDraft((d) => (d ? { ...d, ...patch } : d));
  const isNew = server !== null && !existing;

  return (
    <EditorSheet
      open={server !== null}
      title={
        isNew
          ? t("external_sab.sheet.title_add")
          : locked
            ? (server?.name ?? "")
            : t("external_sab.sheet.title_edit", { name: server?.name })
      }
      description={
        locked ? t("external_sab.sheet.description_locked") : t("external_sab.sheet.description")
      }
      dirty={JSON.stringify(draft) !== JSON.stringify(server)}
      saving={saving}
      error={error}
      submit={isNew ? t("external_sab.sheet.submit_add") : t("common.save_changes")}
      readOnly={locked}
      onSubmit={() => draft && !locked && onSave(draft)}
      onClose={onClose}
    >
      {draft && (
        <>
          <fieldset disabled={locked} className="space-y-4">
            <Field id="ext-sab-name" label={t("external_sab.sheet.name")} layout="horizontal">
              <Input
                id="ext-sab-name"
                required
                value={draft.name}
                onChange={(e) => set({ name: e.target.value })}
              />
            </Field>
            <Field id="ext-sab-url" label={t("external_sab.sheet.url")} layout="horizontal">
              <Input
                id="ext-sab-url"
                type="url"
                className="font-mono"
                // Example URL placeholder. i18next-instrument-ignore-next-line
                placeholder="http://192.168.1.10:8080"
                required
                value={draft.url}
                onChange={(e) => set({ url: e.target.value.trim() })}
              />
            </Field>
            <Field id="ext-sab-key" label={t("external_sab.sheet.api_key")} layout="horizontal">
              <Input
                id="ext-sab-key"
                type="password"
                className="font-mono"
                {...notAPassword}
                // The mask of a saved key. i18next-instrument-ignore-next-line
                placeholder={draft.api_key === MASK ? "••••••••" : undefined}
                required={draft.api_key !== MASK}
                value={draft.api_key === MASK ? "" : draft.api_key}
                onChange={(e) =>
                  set({ api_key: e.target.value || (existing && server?.api_key === MASK ? MASK : "") })
                }
              />
            </Field>
            <Toggle
              id="ext-sab-server-enabled"
              label={t("common.enabled")}
              disabled={locked}
              checked={draft.enabled ?? true}
              onChange={(enabled) => set({ enabled })}
            />
            <Toggle
              id="ext-sab-pause-on-playback"
              label={t("external_sab.sheet.pause_on_playback")}
              disabled={locked}
              checked={draft.pause_on_playback ?? true}
              onChange={(pause_on_playback) => set({ pause_on_playback })}
            />
            <Field
              id="ext-sab-prefetch-percent"
              label={t("external_sab.sheet.prefetch_percent")}
              layout="horizontal"
            >
              <Input
                id="ext-sab-prefetch-percent"
                type="number"
                min={10}
                max={100}
                className="w-28 font-mono"
                value={draft.prefetch_connection_percent ?? 70}
                onChange={(e) => {
                  const v = Number.parseInt(e.target.value, 10);
                  if (Number.isFinite(v)) set({ prefetch_connection_percent: v });
                }}
              />
            </Field>
            <Field
              id="ext-sab-prefetch-min"
              label={t("external_sab.sheet.prefetch_min")}
              layout="horizontal"
            >
              <Input
                id="ext-sab-prefetch-min"
                type="number"
                min={1}
                max={100}
                className="w-28 font-mono"
                value={draft.prefetch_min_connections ?? 2}
                onChange={(e) => {
                  const v = Number.parseInt(e.target.value, 10);
                  if (Number.isFinite(v)) set({ prefetch_min_connections: v });
                }}
              />
            </Field>
          </fieldset>
          <SabTest key={`${draft.url}|${draft.api_key}`} server={draft} />
        </>
      )}
    </EditorSheet>
  );
}

function SabTest({ server }: { server: SabServer }) {
  const { t } = useTranslation();
  const test = useMutation({
    mutationFn: () => body(api.POST("/api/v1/external-sab/test", { body: server })),
  });
  const result = test.data;
  const failed = test.error?.message ?? result?.error;
  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center gap-3">
        <Button
          type="button"
          variant="outline"
          disabled={test.isPending || !server.url || !server.api_key}
          onClick={() => test.mutate()}
        >
          {test.isPending ? <Loader2 className="animate-spin" /> : <PlugZap />}
          {t("common.test_connection")}
        </Button>
        {result?.version && (
          <Status tone="success">
            {t("external_sab.test.connected", { version: result.version })}
          </Status>
        )}
      </div>
      {failed && (
        <p lang="en" className="text-destructive flex items-start gap-2 text-xs">
          <CircleAlert className="mt-0.5 size-4 shrink-0" />
          {failed}
        </p>
      )}
      {result && result.servers.length > 0 && (
        <ul className="text-muted-foreground space-y-1 rounded border p-2 font-mono text-xs">
          {result.servers.map((s) => (
            <li key={s.name} className="flex items-center justify-between gap-2">
              <span className={s.enabled ? "text-foreground truncate" : "truncate opacity-60"}>
                {s.host}
              </span>
              <span>
                {s.connections}
                {!s.enabled ? ` (${t("common.disabled")})` : ""}
              </span>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
