import i18n from "../i18n";
import { PredictionResults } from "./prefetch-prediction-results";
import { PlexPrefetchSources } from "./plex-prefetch-sources";
import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { api, body, type Schemas } from "../api/client";
import { useSettings, usePatchSettings } from "../settings";
import { Failure, Field, Locked, SettingsPanel, Toggle } from "../ui";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
type Options = Schemas["PlexPrefetchSettings"];
type Policy = Schemas["PlexPredictionPolicy"];
export function PlexPredictions({
  showSettings = true,
  showResults = true,
}: {
  showSettings?: boolean;
  showResults?: boolean;
}) {
  const view = useSettings(),
    save = usePatchSettings(),
    client = useQueryClient();
  const snapshot = useQuery({
    queryKey: ["plex-predictions"],
    queryFn: () => body(api.GET("/api/v1/prefetch/predictions")),
    refetchInterval: 2000,
  });
  const refresh = useMutation({
    mutationFn: () => body(api.POST("/api/v1/prefetch/predictions")),
    onSuccess: () => {
      void client.invalidateQueries({ queryKey: ["plex-predictions"] });
    },
  });
  const change = useMutation({
    mutationFn: async (patch: {
      options?: Partial<Options>;
      policy?: Partial<Policy>;
    }) => {
      const latest = await body(api.GET("/api/v1/settings")),
        current = latest.settings.prefetch.plex!;
      await save.mutateAsync({
        revision: latest.revision,
        changes: {
          prefetch: {
            ...latest.settings.prefetch,
            plex: {
              ...current,
              ...patch.options,
              policy: { ...current.policy, ...patch.policy },
            },
          },
        },
      });
      void client.invalidateQueries({ queryKey: ["plex-predictions"] });
    },
  });
  if (!view.data) return null;
  const value = view.data.settings.prefetch.plex!,
    policy = value.policy!;
  const locked = (path: string) =>
    view.data.locked.some((key) => key === path || path.startsWith(key + "."));
  return (
    <SettingsPanel title={i18n.t("plex_predictions.plex_predictions")}>
      <p className="text-sm text-muted-foreground">{i18n.t("plex_predictions.uses_verified_viewer_state_and_exact_path")}{" "}</p>
      {showSettings && (
        <>
          {(
            [
              ["enabled", "Enable Plex predictions"],
              ["history", "Predict from recent history"],
              ["realtime", "Predict from active playback"],
            ] as const
          ).map(([key, label]) => (
            <Toggle
              key={key}
              id={`prediction-${key}`}
              label={
                <>
                  {label} <Locked locked={locked(`prefetch.plex.${key}`)} />
                </>
              }
              checked={value[key] ?? false}
              disabled={change.isPending || locked(`prefetch.plex.${key}`)}
              onChange={(checked) =>
                change.mutate({ options: { [key]: checked } })
              }
            />
          ))}
          <Toggle
            id="prediction-local"
            label={
              <>{i18n.t("plex_predictions.resolve_mapped_local_library_pointers")}{" "}
                <Locked locked={locked("prefetch.plex.local_files")} />
              </>
            }
            hint={i18n.t("plex_predictions.recognizes_imported_symlinks_and_signed_strm_pointers")}
            checked={value.local_files === "imported_pointers"}
            disabled={change.isPending || locked("prefetch.plex.local_files")}
            onChange={(checked) =>
              change.mutate({
                options: {
                  local_files: checked ? "imported_pointers" : "disabled",
                },
              })
            }
          />
          <div className="grid gap-4 sm:grid-cols-2">
            <ApplyNumber
              id="prediction-refresh"
              label={i18n.t("plex_predictions.refresh_interval_seconds")}
              value={value.refresh_seconds ?? 60}
              min={30}
              max={3600}
              disabled={
                change.isPending || locked("prefetch.plex.refresh_seconds")
              }
              apply={(n) =>
                change.mutateAsync({ options: { refresh_seconds: n } })
              }
            />
            <ApplyNumber
              id="prediction-next"
              label={i18n.t("plex_predictions.next_episodes_per_show")}
              value={value.next_episodes ?? 2}
              min={1}
              max={20}
              disabled={
                change.isPending || locked("prefetch.plex.next_episodes")
              }
              apply={(n) =>
                change.mutateAsync({ options: { next_episodes: n } })
              }
            />
            {(
              [
                ["lookback_days", "History lookback (days)", 1, 365, 7],
                [
                  "partial_movie_lookback_days",
                  "Partial-movie lookback (days)",
                  0,
                  365,
                  7,
                ],
                [
                  "min_distinct_episodes",
                  "Minimum distinct episodes",
                  1,
                  100,
                  2,
                ],
                ["confidence_percent", "Confidence threshold (%)", 0, 100, 50],
              ] as const
            ).map(([key, label, min, max, fallback]) => (
              <ApplyNumber
                key={key}
                id={`prediction-${key}`}
                label={label}
                value={policy[key] ?? fallback}
                min={min}
                max={max}
                disabled={
                  change.isPending || locked(`prefetch.plex.policy.${key}`)
                }
                apply={(n) => change.mutateAsync({ policy: { [key]: n } })}
              />
            ))}
          </div>
          <p className="text-xs text-muted-foreground">{i18n.t("plex_predictions.confidence_reaches_50_at_the_minimum_episode")}{" "}</p>
          {(
            [
              ["movies", "Include movies"],
              ["television", "Include television"],
              ["full_file", "Warm complete files"],
              [
                "minimum_warm",
                "Keep minimum head and tail coverage for partial warming",
              ],
            ] as const
          ).map(([key, label]) => (
            <Toggle
              key={key}
              id={`prediction-${key}`}
              label={
                <>
                  {label}{" "}
                  <Locked locked={locked(`prefetch.plex.policy.${key}`)} />
                </>
              }
              checked={policy[key] ?? key !== "minimum_warm"}
              disabled={
                change.isPending || locked(`prefetch.plex.policy.${key}`)
              }
              onChange={(checked) =>
                change.mutate({ policy: { [key]: checked } })
              }
            />
          ))}
          <div className="grid gap-3 sm:grid-cols-2">
            {(
              [
                ["head_bytes", "Minimum head (MB)"],
                ["tail_bytes", "Minimum tail (MB)"],
              ] as const
            ).map(([key, label]) => (
              <ApplyNumber
                key={key}
                id={`prediction-${key}`}
                label={label}
                value={policy[key] / 1000000}
                min={0}
                max={1000}
                disabled={
                  change.isPending || locked(`prefetch.plex.policy.${key}`)
                }
                apply={(n) =>
                  change.mutateAsync({ policy: { [key]: n * 1000000 } })
                }
              />
            ))}
          </div>
          <PlexPrefetchSources
            value={value.sources}
            servers={view.data.settings.plex.servers}
            disabled={change.isPending || locked("prefetch.plex.sources")}
            apply={(sources) => change.mutateAsync({ options: { sources } })}
          />
          <Toggle
            id="prediction-restrict-viewers"
            label={
              <>{i18n.t("plex_predictions.limit_predictions_to_selected_viewers")}{" "}
                <Locked
                  locked={locked("prefetch.plex.policy.restrict_viewers")}
                />
              </>
            }
            hint={i18n.t("plex_predictions.when_enabled_an_empty_viewer_list_permits")}
            checked={policy.restrict_viewers}
            disabled={
              change.isPending ||
              locked("prefetch.plex.policy.restrict_viewers")
            }
            onChange={(checked) =>
              change.mutate({ policy: { restrict_viewers: checked } })
            }
          />
          <ApplyList
            id="prediction-viewers"
            label={i18n.t("plex_predictions.viewer_identities")}
            hint={i18n.t("plex_predictions.comma_separated_server_viewer_ids_an_empty")}
            value={policy.viewers ?? []}
            disabled={
              change.isPending || locked("prefetch.plex.policy.viewers")
            }
            apply={(ids) => change.mutateAsync({ policy: { viewers: ids } })}
          />
          <ApplyList
            id="prediction-excluded"
            label={i18n.t("plex_predictions.excluded_show_keys")}
            hint={i18n.t("plex_predictions.comma_separated_plex_show_keys_these_exclusions")}
            value={policy.excluded_shows ?? []}
            disabled={
              change.isPending || locked("prefetch.plex.policy.excluded_shows")
            }
            apply={(ids) =>
              change.mutateAsync({ policy: { excluded_shows: ids } })
            }
          />
          {change.error && <Failure error={change.error} />}
        </>
      )}
      {showResults && (
        <>
          {snapshot.error && <Failure error={snapshot.error} />}
          <div className="flex flex-wrap items-center gap-3">
            <Button
              type="button"
              variant="outline"
              disabled={refresh.isPending || snapshot.data?.refreshing}
              onClick={() => refresh.mutate()}
            >{i18n.t("plex_predictions.refresh_predictions")}{" "}</Button>
            <p className="text-sm text-muted-foreground">
              {snapshot.data?.refreshing
                ? "Refreshing"
                : snapshot.data?.stale
                  ? "Stale result"
                  : "Current result"}
              {snapshot.data?.updated_at
                ? ` · ${new Date(snapshot.data.updated_at).toLocaleString()}`
                : ""}
            </p>
          </div>
          {refresh.error && <Failure error={refresh.error} />}
          {snapshot.data?.error && (
            <p className="text-sm text-warning-text" role="status">
              {snapshot.data.error}{" "}{i18n.t("plex_predictions.showing_the_last_complete_result_when_available")}{" "}</p>
          )}
          {snapshot.data?.warning && (
            <p className="text-sm text-warning-text" role="status">
              {snapshot.data.warning}
            </p>
          )}
          <PredictionResults predictions={snapshot.data?.predictions ?? []} />
          {snapshot.data?.predictions.length === 0 && (
            <p className="text-sm text-muted-foreground">{i18n.t("plex_predictions.no_matching_candidates_in_the_last_complete")}{" "}</p>
          )}
        </>
      )}
    </SettingsPanel>
  );
}
function ApplyNumber({
  id,
  label,
  value,
  min,
  max,
  disabled,
  apply,
}: {
  id: string;
  label: string;
  value: number;
  min: number;
  max: number;
  disabled: boolean;
  apply: (n: number) => Promise<unknown>;
}) {
  const [draft, setDraft] = useState<string | null>(null),
    n = Number(draft);
  return (
    <Field id={id} label={label}>
      <div className="flex gap-2">
        <Input
          id={id}
          type="number"
          min={min}
          max={max}
          value={draft ?? String(value)}
          disabled={disabled}
          onChange={(e) => setDraft(e.target.value)}
        />
        <Button
          type="button"
          variant="outline"
          disabled={
            disabled ||
            draft === null ||
            !Number.isInteger(n) ||
            n < min ||
            n > max
          }
          onClick={() => {
            void apply(n)
              .then(() => setDraft(null))
              .catch(() => {});
          }}
        >{i18n.t("plex_predictions.apply")}{" "}</Button>
      </div>
    </Field>
  );
}
function ApplyList({
  id,
  label,
  hint,
  value,
  disabled,
  apply,
}: {
  id: string;
  label: string;
  hint: string;
  value: string[];
  disabled: boolean;
  apply: (ids: string[]) => Promise<unknown>;
}) {
  const [draft, setDraft] = useState<string | null>(null);
  return (
    <Field id={id} label={label} hint={hint}>
      <div className="flex gap-2">
        <Input
          id={id}
          value={draft ?? value.join(", ")}
          disabled={disabled}
          onChange={(e) => setDraft(e.target.value)}
        />
        <Button
          type="button"
          variant="outline"
          disabled={disabled || draft === null}
          onClick={() => {
            const ids = Array.from(
              new Set(
                (draft ?? "")
                  .split(",")
                  .map((s) => s.trim())
                  .filter(Boolean),
              ),
            );
            void apply(ids)
              .then(() => setDraft(null))
              .catch(() => {});
          }}
        >{i18n.t("plex_predictions.apply")}{" "}</Button>
      </div>
    </Field>
  );
}
