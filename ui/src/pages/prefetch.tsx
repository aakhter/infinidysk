import i18n from "../i18n";
import { useState } from "react";
import { useMutation } from "@tanstack/react-query";
import { api, body, type Schemas } from "../api/client";
import { useSettings, usePatchSettings } from "../settings";
import { Failure, Field, Loading, Locked, SettingsPanel, Toggle } from "../ui";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { PrefetchActivity } from "./prefetch-activity";
import { PlexPredictions } from "./plex-predictions";

export function PrefetchPanel({
  section = "all",
}: {
  section?: "all" | "activity" | "predictions" | "settings";
}) {
  const view = useSettings();
  const save = usePatchSettings();
  const [budget, setBudget] = useState<string | null>(null);
  const [wireBudget, setWireBudget] = useState<string | null>(null);
  const settings = useMutation({
    mutationFn: async (change: Partial<Schemas["PrefetchSettings"]>) => {
      const latest = await body(api.GET("/api/v1/settings"));
      await save.mutateAsync({
        revision: latest.revision,
        changes: { prefetch: { ...latest.settings.prefetch, ...change } },
      });
    },
  });
  if (view.isPending) return <Loading />;
  if (!view.data) return <Failure error={view.error} />;
  const locked = (path: string) =>
    view.data.locked.some((key) => key === path || path.startsWith(key + "."));
  const value = view.data.settings.prefetch;
  return (
    <div className="space-y-6">
      {(section === "all" || section === "settings") && (
        <>
          <SettingsPanel title={i18n.t("prefetch.smart_prefetch_settings")}>
            <p className="text-muted-foreground text-sm">{i18n.t("prefetch.keeps_verified_blocks_in_the_same_native")}{" "}</p>
            <Toggle
              id="prefetch-enabled"
              label={
                <>{i18n.t("prefetch.enable_warming")}{" "}<Locked locked={locked("prefetch.enabled")} />
                </>
              }
              checked={value.enabled ?? false}
              disabled={locked("prefetch.enabled") || settings.isPending}
              onChange={(enabled) => settings.mutate({ enabled })}
            />
            <Field
              id="prefetch-budget"
              label={i18n.t("prefetch.daily_fill_allowance_gb")}
              hint={i18n.t("prefetch.attempted_media_block_fills_including_failed_or")}
            >
              <Input
                id="prefetch-budget"
                type="number"
                min={0.005}
                max={100000}
                step={1}
                value={
                  budget ??
                  String((value.daily_fill_bytes ?? 10000000000) / 1000000000)
                }
                disabled={
                  locked("prefetch.daily_fill_bytes") || settings.isPending
                }
                onChange={(e) => setBudget(e.target.value)}
              />
            </Field>
            <Button
              type="button"
              variant="outline"
              disabled={
                budget === null ||
                !Number.isFinite(Number(budget)) ||
                Number(budget) < 0.005 ||
                Number(budget) > 100000 ||
                locked("prefetch.daily_fill_bytes") ||
                settings.isPending
              }
              onClick={() =>
                settings.mutate(
                  { daily_fill_bytes: Math.round(Number(budget) * 1000000000) },
                  { onSuccess: () => setBudget(null) },
                )
              }
            >{i18n.t("prefetch.apply_allowance")}{" "}</Button>
            <Field
              id="prefetch-wire-budget"
              label={i18n.t("prefetch.daily_provider_response_allowance_gb")}
              hint={i18n.t("prefetch.reserves_credits_before_reading_warming_responses_including")}
            >
              <Input
                id="prefetch-wire-budget"
                type="number"
                min={0.005}
                max={100000}
                step={1}
                value={
                  wireBudget ?? String(value.daily_wire_bytes / 1000000000)
                }
                disabled={
                  locked("prefetch.daily_wire_bytes") || settings.isPending
                }
                onChange={(e) => setWireBudget(e.target.value)}
              />
            </Field>
            <Button
              type="button"
              variant="outline"
              disabled={
                wireBudget === null ||
                !Number.isFinite(Number(wireBudget)) ||
                Number(wireBudget) < 0.005 ||
                Number(wireBudget) > 100000 ||
                locked("prefetch.daily_wire_bytes") ||
                settings.isPending
              }
              onClick={() =>
                settings.mutate(
                  {
                    daily_wire_bytes: Math.round(
                      Number(wireBudget) * 1000000000,
                    ),
                  },
                  { onSuccess: () => setWireBudget(null) },
                )
              }
            >{i18n.t("prefetch.apply_provider_allowance")}{" "}</Button>
            <Field
              id="prefetch-connections"
              label={i18n.t("prefetch.warming_connection_floor")}
              hint={i18n.t("prefetch.1_to_8_articles_under_transfer_pressure")}
            >
              <Input
                id="prefetch-connections"
                type="number"
                min={1}
                max={8}
                value={value.connections_per_job}
                disabled={
                  locked("prefetch.connections_per_job") || settings.isPending
                }
                onChange={(e) => {
                  const connections_per_job = Number(e.target.value);
                  if (
                    Number.isInteger(connections_per_job) &&
                    connections_per_job >= 1 &&
                    connections_per_job <= 8
                  )
                    settings.mutate({ connections_per_job });
                }}
              />
            </Field>
            {settings.error && <Failure error={settings.error} />}
            {!view.data.settings.native_cache.enabled && (
              <p className="text-sm text-muted-foreground">{i18n.t("prefetch.enable_and_configure_the_native_cache_before")}{" "}</p>
            )}
          </SettingsPanel>
          <SettingsPanel title={i18n.t("prefetch.finish_watched_files")}>
            <Toggle
              id="finish-watched"
              label={
                <>{i18n.t("prefetch.finish_caching_watched_files")}{" "}
                  <Locked locked={locked("prefetch.finish_watched.enabled")} />
                </>
              }
              checked={value.finish_watched.enabled}
              disabled={
                locked("prefetch.finish_watched.enabled") || settings.isPending
              }
              onChange={(enabled) =>
                settings.mutate({
                  finish_watched: { ...value.finish_watched, enabled },
                })
              }
            />
            <p className="text-sm text-muted-foreground">{i18n.t("prefetch.queues_a_complete_current_source_after_foreground")}{" "}</p>
            <Field id="finish-watched-percent" label={i18n.t("prefetch.minimum_served_share")}>
              <Input
                id="finish-watched-percent"
                type="number"
                min={1}
                max={100}
                value={value.finish_watched.percent}
                disabled={
                  locked("prefetch.finish_watched.percent") ||
                  settings.isPending
                }
                onChange={(e) => {
                  const percent = Number(e.target.value);
                  if (
                    Number.isInteger(percent) &&
                    percent >= 1 &&
                    percent <= 100
                  )
                    settings.mutate({
                      finish_watched: { ...value.finish_watched, percent },
                    });
                }}
              />
            </Field>
          </SettingsPanel>
        </>
      )}
      {(section === "all" ||
        section === "predictions" ||
        section === "settings") && (
        <PlexPredictions
          showSettings={section !== "predictions"}
          showResults={section !== "settings"}
        />
      )}
      {(section === "all" || section === "activity") && <PrefetchActivity />}
    </div>
  );
}
