import i18n from "../i18n";
import { FileLink } from "../file-link";
import { useMemo, useRef, useState } from "react";
import { useSearchParams } from "react-router";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ChevronDown, Pause, Play, RefreshCw, Search } from "lucide-react";
import { api, body, type Schemas } from "../api/client";
import { useSettings } from "../settings";
import { bytes, ago } from "../format";
import { Failure, Loading } from "../ui";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Badge } from "@/components/ui/badge";
import { useFileCoverage } from "./prefetch-coverage";
import {
  requested,
  fileName,
  isFullFileWarm,
  recovery,
  rows,
  source,
  state,
  viewers,
  rangeCoverage,
  type Job,
} from "./prefetch-activity-model";

type Operation = Schemas["PrefetchOperation"];
const pretty = (s: string) =>
  s.replaceAll("_", " ").replace(/^./, (c) => c.toUpperCase());
function Filter({
  label,
  value,
  options,
  onChange,
}: {
  label: string;
  value: string;
  options: [string, string][];
  onChange: (s: string) => void;
}) {
  return (
    <select
      aria-label={label}
      value={value}
      onChange={(e) => onChange(e.target.value)}
      className="h-8 min-w-0 rounded-md border bg-background px-2 text-sm"
    >
      {options.map(([v, l]) => (
        <option key={v} value={v}>
          {l}
        </option>
      ))}
    </select>
  );
}
function Meter({ value, label }: { value: number; label: string }) {
  return (
    <div
      role="progressbar"
      aria-label={label}
      aria-valuemin={0}
      aria-valuemax={100}
      aria-valuenow={Math.round(value)}
      className="h-1.5 overflow-hidden rounded-full bg-muted"
    >
      <div
        className="h-full rounded-full bg-primary transition-[width]"
        style={{ width: `${Math.min(100, Math.max(0, value))}%` }}
      />
    </div>
  );
}
export function PrefetchActivity() {
  const settings = useSettings(),
    client = useQueryClient();
  const [params, setParams] = useSearchParams();
  const history = params.get("view") === "history",
    gaps = params.get("kind") === "gaps";
  const search = params.get("q") ?? "",
    filter = params.get("state") ?? "all",
    origin = params.get("source") ?? "all",
    viewer = params.get("viewer") ?? "all",
    reason = params.get("reason") ?? "all";
  const sort = params.get("sort") ?? "newest",
    grouped = params.get("group") !== "off";
  const page = Math.max(0, Math.floor(Number(params.get("page")) || 0)),
    pageSize = Number(params.get("limit")) === 50 ? 50 : 20;
  const [item, setItem] = useState("");
  const paramsRef = useRef(params);
  const observedParams = useRef(params);
  if (observedParams.current !== params) {
    observedParams.current = params;
    paramsRef.current = params;
  }
  const change = (values: Record<string, string>) => {
    const next = new URLSearchParams(paramsRef.current);
    next.delete("page");
    for (const [k, v] of Object.entries(values)) {
      if (v) next.set(k, v);
      else next.delete(k);
    }
    paramsRef.current = next;
    setParams(next, { replace: true });
  };
  const query = useQuery({
    queryKey: ["prefetch"],
    queryFn: () => body(api.GET("/api/v1/prefetch")),
    refetchInterval: 5000,
  });
  const refresh = () => client.invalidateQueries({ queryKey: ["prefetch"] });
  const pause = useMutation({
    mutationFn: (paused: boolean) =>
      body(api.POST("/api/v1/prefetch/pause", { body: { paused } })),
    onSuccess: refresh,
  });
  const control = useMutation({
    mutationFn: ({ id, operation }: { id: string; operation: Operation }) =>
      body(
        api.POST("/api/v1/prefetch/{id}", {
          params: { path: { id } },
          body: { operation },
        }),
      ),
    onSuccess: refresh,
  });
  const enqueue = useMutation({
    mutationFn: () =>
      body(
        api.POST("/api/v1/prefetch", {
          body: { item, ranges: [], priority: 50, intent: crypto.randomUUID() },
        }),
      ),
    onSuccess: () => {
      setItem("");
      void refresh();
    },
  });
  const data = query.data,
    now = Date.now();
  const followups = new Map(data?.followup.entries.map((entry) => [entry.item, entry]));
  const minimumFileBytes =
    (settings.data?.settings.native_cache.min_file_mb ?? 0) * 1_000_000;
  const currentRows = useMemo(
    () =>
      data
        ? rows(data, false, false, false).filter(
            (r) => r.job.size >= minimumFileBytes,
          )
        : [],
    [data, minimumFileBytes],
  );
  const allRows = useMemo(
    () => (history && data ? rows(data, true, gaps, grouped) : currentRows),
    [data, history, gaps, grouped, currentRows],
  );
  const displayState = (job: Job) =>
    state(job, data?.rates ?? [], data?.paused ?? false, now,
      Boolean(settings.data?.settings.prefetch.enabled && data?.waiting_for_playback));
  const filtered = allRows.filter((r) => {
    const j = r.job;
    return (
      (filter === "all" ||
        ["fully-cached", "partial", "unknown"].includes(filter) ||
        (history ? displayState(j) === filter : r.runs.some((run) => displayState(run.job) === filter))) &&
      (origin === "all" || r.runs.some((run) => source(run.job) === origin)) &&
      (viewer === "all" ||
        r.runs.some((run) => viewers(run.job).includes(viewer))) &&
      (reason === "all" ||
        (reason === "unrecorded" ? !j.reason : j.reason === reason)) &&
      (!search ||
        [
          fileName(data, j.item),
          j.item,
          ...r.runs.map((run) => source(run.job)),
          ...r.runs.flatMap((run) => viewers(run.job)),
        ]
          .join(" ")
          .toLowerCase()
          .includes(search.toLowerCase()))
    );
  });
  const coverageFilter = ["fully-cached", "partial", "unknown"].includes(
    filter,
  );
  filtered.sort((a, b) =>
    sort === "oldest"
      ? a.at - b.at
      : sort === "name"
        ? fileName(data, a.job.item).localeCompare(fileName(data, b.job.item))
        : sort === "progress"
          ? b.job.verified_bytes / Math.max(1, requested(b.job)) -
            a.job.verified_bytes / Math.max(1, requested(a.job))
          : b.at - a.at,
  );
  const pageIndex = (count: number) =>
    Math.min(page, Math.max(0, Math.ceil(count / pageSize) - 1));
  const requestedPage = pageIndex(filtered.length);
  const targets = coverageFilter
    ? filtered
    : history
      ? []
      : filtered.slice(requestedPage * pageSize, (requestedPage + 1) * pageSize);
  const coverage = useFileCoverage(
    targets.map((row) => row.job),
    coverageFilter || !history,
  );
  const visible = coverageFilter
    ? filtered.filter(({ job }) => {
        const current = coverage.results.get(`${job.item}:${job.revision}`);
        if (!current) return false;
        if (filter === "unknown") return current.ranges == null;
        if (current.ranges == null) return false;
        const cached = rangeCoverage(
          { ranges: [{ start: 0, end: job.size }] },
          current.ranges,
        );
        return filter === "fully-cached"
          ? job.size > 0 && cached >= job.size
          : cached > 0 && cached < job.size;
      })
    : filtered;
  const safePage = pageIndex(visible.length);
  const pageRows = visible.slice(safePage * pageSize, (safePage + 1) * pageSize);
  if (settings.isPending || query.isPending) return <Loading />;
  if (!data || !settings.data)
    return (
      <Failure
        error={
          query.error ??
          settings.error ??
          new Error("Warming status is unavailable")
        }
      />
    );
  const cfg = settings.data.settings.prefetch;
  const active = currentRows.map((r) => r.job),
    running = data.rates.filter((r) => r.active).length;
  const today = new Date().toISOString().slice(0, 10);
  const completed = rows(data, true, false, false)
    .concat(rows(data, true, true, false))
    .filter(
      (r) =>
        r.job.state === "complete" &&
        new Date(r.at).toISOString().slice(0, 10) === today,
    ).length;
  const queueState = !cfg.enabled
    ? "Disabled"
    : data.recovery_mode
      ? "Recovery hold"
      : data.paused
        ? "Paused"
        : data.waiting_for_playback && active.length
          ? "Waiting for playback"
          : "Active";
  const metric = (label: string, value: string, foot: string) => (
    <div className="min-w-0 rounded-lg border bg-card p-4">
      <p className="text-xs text-muted-foreground">{label}</p>
      <p className="mt-2 text-xl font-medium tabular-nums">{value}</p>
      <p className="mt-1 text-xs text-muted-foreground">{foot}</p>
    </div>
  );
  const actions = (j: Job) =>
    !data.jobs.some(
      (current) =>
        current.id === j.id &&
        current.run === j.run &&
        current.state === j.state,
    )
      ? []
      : ((j.state === "queued"
          ? ["pause", "cancel"]
          : j.state === "paused"
            ? ["resume", "cancel"]
            : j.state === "failed"
              ? ["retry", "cancel"]
              : ["complete", "expired"].includes(j.state)
                ? ["retry"]
                : []) as Operation[]);
  const allHistory = rows(data, true, false, grouped),
    gapHistory = rows(data, true, true, false);
  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-sm text-muted-foreground">{i18n.t("prefetch_activity.warm_files_before_playback_and_see_what")}{" "}</p>
        <div className="flex gap-2">
          <Button
            variant="outline"
            size="sm"
            disabled={query.isFetching}
            onClick={() => {
              void query.refetch();
              if (coverageFilter || !history) coverage.refresh();
            }}
          >
            <RefreshCw />{i18n.t("prefetch_activity.refresh")}{" "}</Button>
          <Button
            variant="outline"
            size="sm"
            disabled={pause.isPending}
            onClick={() => pause.mutate(!data.paused)}
          >
            {data.paused ? <Play /> : <Pause />}
            {data.paused ? "Resume queue" : "Pause queue"}
          </Button>
        </div>
      </div>
      {query.error && <Failure error={query.error} />}{" "}
      {pause.error && <Failure error={pause.error} />}{" "}
      {control.error && <Failure error={control.error} />}
      {!data.state_available && (
        <p role="alert" className="text-sm text-warning-text">{i18n.t("prefetch_activity.queue_storage_is_unavailable_new_work_is")}{" "}</p>
      )}
      {data.wire_blocked && (
        <p role="status" className="text-sm text-warning-text">{i18n.t("prefetch_activity.provider_allowance_reached_or_unavailable_new_provider")}{" "}</p>
      )}
      <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
        {metric(
          "Queue status",
          queueState,
          `${active.filter((j) => ["queued", "waiting_for_playback"].includes(displayState(j))).length} waiting · ${active.filter((j) => displayState(j) === "deferred").length} deferred`,
        )}
        {metric(
          "Warming now",
          String(running),
          data.recent_wire_bytes_per_second == null
            ? "Collecting provider speed"
            : `${bytes(data.recent_wire_bytes_per_second)}/s provider response`,
        )}
        {metric(
          "Completed today",
          String(completed),
          "Within retained warming and gap-fill attempts",
        )}
        <div className="rounded-lg border bg-card p-4">
          <p className="text-xs text-muted-foreground">{i18n.t("prefetch_activity.daily_fill_budget")}</p>
          <p className="mt-2 text-xl font-medium tabular-nums">
            {bytes(data.charged_fill_bytes)}{" "}
            <span className="text-sm text-muted-foreground">
              / {bytes(cfg.daily_fill_bytes)}
            </span>
          </p>
          <div className="mt-2">
            <Meter
              value={
                (data.charged_fill_bytes / Math.max(1, cfg.daily_fill_bytes)) *
                100
              }
              label={i18n.t("prefetch_activity.daily_fill_budget")}
            />
          </div>
          <p className="mt-1 text-xs text-muted-foreground">{i18n.t("prefetch_activity.resets_at_midnight_utc")}{" "}</p>
        </div>
      </div>
      <div
        role="tablist"
        aria-label={i18n.t("prefetch_activity.warming_records")}
        className="flex gap-1 border-b pb-2"
      >
        <Button
          role="tab"
          aria-selected={!history}
          variant={!history ? "secondary" : "ghost"}
          onClick={() =>
            change({
              view: "",
              state: "",
              reason: "",
              kind: "",
              q: "",
              source: "",
              viewer: "",
            })
          }
        >{i18n.t("prefetch_activity.activity")}{" "}{active.length}
        </Button>
        <Button
          role="tab"
          aria-selected={history}
          variant={history ? "secondary" : "ghost"}
          onClick={() =>
            change({
              view: "history",
              state: "",
              reason: "",
              q: "",
              source: "",
              viewer: "",
            })
          }
        >{i18n.t("prefetch_activity.warming_history")}{" "}{allHistory.length + gapHistory.length}
        </Button>
      </div>
      <section
        className="space-y-3"
        aria-label={history ? "Warming history" : "Current warming"}
      >
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <h2 className="text-lg font-medium">
              {history ? "Warming history" : "Current warming"}
            </h2>
            <p className="mt-1 text-xs text-muted-foreground">
              {history
                ? gaps
                  ? "Playback gap fills cache the missing range, not the whole file."
                  : "Repeated warming of the same file and range is grouped. Open Details to see each attempt."
                : "Active and waiting jobs. Completed attempts are in Warming history."}
            </p>
          </div>
          {history && (
            <Filter
              label={i18n.t("prefetch_activity.history_type")}
              value={gaps ? "gaps" : "warming"}
              options={[
                ["warming", "File warming"],
                ["gaps", "Playback gap fills"],
              ]}
              onChange={(v) => change({ kind: v, state: "", reason: "" })}
            />
          )}
        </div>
        <div className="flex flex-wrap gap-2 rounded-lg border bg-card p-3">
          <div className="relative min-w-40 flex-1">
            <Search className="absolute left-2 top-2 size-4 text-muted-foreground" />
            <Input
              type="search"
              aria-label={i18n.t("prefetch_activity.search_warming")}
              placeholder={i18n.t("prefetch_activity.search_files_sources_or_viewers")}
              className="pl-8"
              value={search}
              onChange={(e) => change({ q: e.target.value })}
            />
          </div>
          <Filter
            label={i18n.t("prefetch_activity.filter_warming")}
            value={filter}
            options={[
              ["all", "All states"],
              ...((history
                ? [
                    ["complete", "Completed"],
                    ["fully-cached", "Fully cached now"],
                    ["partial", "Partially cached now"],
                    ["unknown", "Coverage unknown"],
                    ["failed", "Failed"],
                    ["cancelled", "Cancelled"],
                    ["expired", "Expired"],
                    ["superseded", "Source replaced"],
                  ]
                : [
                    ["running", "Running"],
                    ["queued", "Queued"],
                    ["waiting_for_playback", "Waiting for playback"],
                    ["deferred", "Deferred"],
                    ["paused", "Paused"],
                  ]) as [string, string][]),
            ]}
            onChange={(v) => {
              change({ state: v });
            }}
          />
          <Filter
            label={i18n.t("prefetch_activity.filter_source")}
            value={origin}
            options={[
              ["all", "All sources"],
              ...[
                ...new Set(
                  allRows.flatMap((r) => r.runs.map((run) => source(run.job))),
                ),
              ]
                .sort()
                .map((s) => [s, s] as [string, string]),
            ]}
            onChange={(v) => change({ source: v })}
          />
          <Filter
            label={i18n.t("prefetch_activity.filter_viewer")}
            value={viewer}
            options={[
              ["all", "All viewers"],
              ...[
                ...new Set(
                  allRows.flatMap((r) =>
                    r.runs.flatMap((run) => viewers(run.job)),
                  ),
                ),
              ]
                .sort()
                .map((s) => [s, s] as [string, string]),
            ]}
            onChange={(v) => change({ viewer: v })}
          />
          {history && gaps && (
            <Filter
              label={i18n.t("prefetch_activity.filter_outcome_reason")}
              value={reason}
              options={[
                ["all", "All outcome reasons"],
                ["unrecorded", "Reason not recorded"],
                ...[
                  ...new Set(
                    allRows
                      .map((r) => r.job.reason)
                      .filter((s): s is string => !!s),
                  ),
                ]
                  .sort()
                  .map((s) => [s, s] as [string, string]),
              ]}
              onChange={(v) => change({ reason: v })}
            />
          )}
          <Filter
            label={i18n.t("prefetch_activity.sort_warming")}
            value={sort}
            options={[
              ["newest", "Newest first"],
              ["oldest", "Oldest first"],
              ["name", "File name"],
              ["progress", "Most attempt progress"],
            ]}
            onChange={(v) => change({ sort: v })}
          />
          <Button
            variant="ghost"
            size="sm"
            onClick={() =>
              change({
                q: "",
                state: "",
                source: "",
                viewer: "",
                reason: "",
                sort: "",
              })
            }
          >{i18n.t("prefetch_activity.clear_filters")}{" "}</Button>
        </div>
        {history && !gaps && (
          <label className="flex items-center gap-2 text-xs text-muted-foreground">
            <input
              type="checkbox"
              checked={grouped}
              onChange={(e) => change({ group: e.target.checked ? "" : "off" })}
            />{i18n.t("prefetch_activity.group_repeat_runs")}{" "}</label>
        )}
        {history && !data.history_available && (
          <p role="alert" className="text-sm text-warning-text">{i18n.t("prefetch_activity.saved_history_is_unavailable_only_retained_queue")}{" "}</p>
        )}
        {coverageFilter && (
          <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
            <p>
              {coverage.pending
                ? `Checking current cache coverage… ${coverage.results.size} of ${coverage.total}`
                : `Checked ${coverage.results.size} files. Unknown or changed revisions are never counted as cached.`}
            </p>
          </div>
        )}
        <div className="overflow-hidden rounded-lg border bg-card">
          <div className="hidden gap-4 border-b px-4 py-2 text-xs font-medium text-muted-foreground sm:grid sm:grid-cols-[minmax(0,3fr)_7rem_minmax(10rem,1fr)_8.5rem]">
            <span>{i18n.t("prefetch_activity.file_and_source")}</span>
            <span className="hidden sm:block">{i18n.t("prefetch_activity.status")}</span>
            <span>{i18n.t("prefetch_activity.progress")}</span>
            <span className="hidden sm:block">{i18n.t("prefetch_activity.actions")}</span>
          </div>
          {pageRows.map((row) => {
              const groupedJobs = !history && row.runs.length > 1;
              const gapOnly = groupedJobs && row.runs.every(({ job }) => job.family === "backfill");
              const fullFile = groupedJobs && !gapOnly
                ? (isFullFileWarm(row.job) ? row.job : row.runs.find(({ job }) => isFullFileWarm(job))?.job)
                : undefined;
              const displayed = gapOnly ? row.runs.map((run) => run.job) : [fullFile ?? row.job];
              const summed = (read: (job: Job) => number) => displayed.reduce((sum, job) => sum + read(job), 0);
              const j = row.job,
                rate = data.rates.find(
                  (r) => r.job === j.id && r.run === j.run,
                ),
                total = summed(requested),
                verified = summed((job) => job.verified_bytes),
                pct = Math.min(
                  100,
                  (verified / Math.max(1, total)) * 100,
                ),
                status = displayState(j);
              const name = fileName(data, j.item);
              const current = history
                ? undefined
                : coverage.results.get(
                    `${j.item}:${j.revision}`,
                  );
              const cachedNow = current?.ranges == null
                ? undefined
                : rangeCoverage(
                    { ranges: [{ start: 0, end: j.size }] },
                    current.ranges,
                  );
              const displayedBytes = cachedNow ?? verified;
              const displayedTotal = cachedNow == null ? total : j.size;
              const displayedPct = cachedNow == null
                ? pct
                : (cachedNow / Math.max(1, j.size)) * 100;
              const recordedRepair = data.health_checks?.[j.item]?.repair;
              const originalRemoved =
                !data.names[j.item] &&
                (recordedRepair === "replaced" || recordedRepair === "deleted");
              const recoveryFor = (job: Job) => recovery(
                job,
                data.health_checks?.[job.item],
                followups.get(job.item),
                data.followup.stale || !data.followup.available,
              );
              const outcome = recoveryFor(j);
              return (
                <article
                  key={row.key}
                  aria-label={`Warming file ${name}`}
                  className="border-b last:border-0"
                >
                  <div className="grid min-w-0 gap-4 p-4 sm:grid sm:grid-cols-[minmax(0,3fr)_7rem_minmax(10rem,1fr)_8.5rem]">
                    <div className="min-w-0">
                      <FileLink
                        item={originalRemoved ? undefined : j.item}
                        className="break-words text-sm font-medium hover:text-primary"
                      >
                        {name}
                      </FileLink>
                      <div className="mt-2 flex flex-wrap gap-1">
                        {[
                          ...new Set(row.runs.map((run) => source(run.job))),
                        ].map((s) => (
                          <Badge key={s} variant="secondary">
                            {s}
                          </Badge>
                        ))}
                        {[
                          ...new Set(
                            row.runs.flatMap((run) => viewers(run.job)),
                          ),
                        ].map((v) => (
                          <Badge key={v} variant="outline">
                            {v}
                          </Badge>
                        ))}
                        {row.runs.length > 1 && (
                          <Badge variant="outline">
                            {row.runs.length} {gapOnly ? "gap jobs" : groupedJobs ? "jobs" : "runs"}
                          </Badge>
                        )}
                      </div>
                      <p className="mt-2 text-xs text-muted-foreground">
                        {ago(row.at)}
                      </p>
                    </div>
                    <div>
                      <Badge
                        variant={
                          status === "failed" ? "destructive" : "outline"
                        }
                        className={
                          status === "complete"
                            ? "text-success-text"
                            : status === "running"
                              ? "text-primary"
                              : ""
                        }
                      >
                        {status === "failed" && outcome ? "Warming failed" : pretty(status)}
                      </Badge>
                      {outcome && (
                        <p className={`mt-2 text-xs font-medium ${outcome.tone === "success" ? "text-success-text" : "text-warning-text"}`}>
                          {outcome.label}
                        </p>
                      )}
                      {j.reason && (
                        <p className="mt-2 break-words text-xs text-muted-foreground">
                          {j.reason}
                        </p>
                      )}
                    </div>
                    <div className="min-w-0 space-y-2">
                      <p className="text-xs tabular-nums">
                        {!history && (
                          <span className="mr-2 text-muted-foreground">
                            {cachedNow == null ? "Attempt progress" : "Cached now"}
                          </span>
                        )}
                        {bytes(displayedBytes)}{" "}
                        <span className="text-muted-foreground">
                          / {bytes(displayedTotal)}
                        </span>
                        <span className="ml-2 text-muted-foreground">
                          {Math.round(displayedPct)}%
                        </span>
                      </p>
                      <Meter
                        value={displayedPct}
                        label={`${cachedNow == null ? "Attempt progress" : "Current cache coverage"} ${name}`}
                      />
                      <p className="text-xs text-muted-foreground">
                        {rate?.active
                          ? `${rate.recent_fill_bytes_per_second == null ? "Collecting speed" : bytes(rate.recent_fill_bytes_per_second) + "/s"}`
                          : `${bytes(summed((job) => job.source_bytes))} from source · ${bytes(summed((job) => job.cached_bytes))} reused from cache`}
                      </p>
                      {rate?.stalled && (
                        <p className="text-xs text-warning-text">{i18n.t("prefetch_activity.waiting_for_progress")}{" "}</p>
                      )}
                    </div>
                    <div className="flex flex-wrap gap-1">
                      {!groupedJobs && actions(j).map((operation) => (
                        <Button
                          key={operation}
                          size="sm"
                          variant="ghost"
                          disabled={control.isPending}
                          onClick={() =>
                            control.mutate({ id: j.id, operation })
                          }
                        >
                          {pretty(operation)}
                        </Button>
                      ))}
                    </div>
                  </div>
                  <details className="px-4 pb-3 text-xs">
                    <summary className="cursor-pointer text-muted-foreground">{i18n.t("prefetch_activity.details")}{" "}{row.runs.length > 1
                        ? ` · ${row.runs.length} ${gapOnly ? "gap jobs" : groupedJobs ? "jobs" : "attempts"}`
                        : ""}
                    </summary>
                    <div className="mt-3 space-y-2 break-words text-muted-foreground">
                      {outcome && (outcome.at != null || outcome.replacement || outcome.warmed != null) && (
                        <div className="space-y-1">
                          <p>
                            {outcome.label}
                            {outcome.at == null ? "" : ` · ${new Date(outcome.at).toLocaleString()}`}
                          </p>
                          {outcome.replacement && (
                            <p>{i18n.t("prefetch_activity.replacement")}{" "}
                              <FileLink item={outcome.replacement} className="text-primary">
                                {fileName(data, outcome.replacement)}
                              </FileLink>
                            </p>
                          )}
                          {outcome.warmed != null && (
                            <p>{i18n.t("prefetch_activity.replacement_fully_warmed")}{" "}{new Date(outcome.warmed).toLocaleString()}</p>
                          )}
                        </div>
                      )}
                      <p>{i18n.t("prefetch_activity.file")}{" "}<span className="font-mono">{j.item}</span>{" "}{i18n.t("prefetch_activity.revision")}{" "}
                        <span className="font-mono break-all">
                          {j.revision}
                        </span>
                      </p>
                      <p>{i18n.t("prefetch_activity.requested_ranges")}{" "}
                        {j.ranges
                          .map((r) => `${bytes(r.start)}–${bytes(r.end)}`)
                          .join(", ")}
                      </p>
                      <p>{i18n.t("prefetch_activity.attempt_progress")}{" "}{bytes(verified)} / {bytes(total)}{" "}{i18n.t("prefetch_activity.verified")}{" "}</p>
                      {j.attribution?.playback.map((p, i) => (
                        <p key={i}>{i18n.t("prefetch_activity.plex_reported")}{" "}{p.viewer_name || p.viewer}
                          {p.player ? ` on ${p.player}` : ""}{" "}{i18n.t("prefetch_activity.at")}{" "}
                          {new Date(p.observed_at).toLocaleString()}.
                        </p>
                      ))}
                      {groupedJobs && row.runs.map(({ job }) => (
                        <div key={job.id} className="flex flex-wrap items-center gap-2">
                          <span>{source(job)} · {pretty(displayState(job))} · {job.ranges.map((r) => `${bytes(r.start)}–${bytes(r.end)}`).join(", ")} · {bytes(job.verified_bytes)}{" "}{i18n.t("prefetch_activity.verified")}</span>
                          {job.reason && <span>{job.reason}</span>}
                          {actions(job).map((operation) => (
                            <Button key={operation} size="sm" variant="ghost" disabled={control.isPending}
                              onClick={() => control.mutate({ id: job.id, operation })}>
                              {pretty(operation)}
                            </Button>
                          ))}
                        </div>
                      ))}
                      {!groupedJobs && row.runs.length > 1 &&
                        row.runs.map((run) => {
                          const pastOutcome = run.job === j ? undefined : recoveryFor(run.job);
                          return (
                            <p key={`${run.job.id}:${run.job.run}`}>
                              {new Date(run.at).toLocaleString()} ·{" "}
                              {pretty(run.job.state)} ·{" "}
                              {bytes(run.job.verified_bytes)}{" "}{i18n.t("prefetch_activity.verified_2")}{" "}
                              {source(run.job)}
                              {run.job.reason && <> · {run.job.reason}</>}
                              {pastOutcome && <> · {pastOutcome.label}</>}
                            </p>
                          );
                        })}
                    </div>
                  </details>
                </article>
              );
            })}
          {!visible.length && (
            <div className="p-8 text-center">
              <p className="text-sm font-medium">
                {history ? "No matching history" : "No matching active jobs"}
              </p>
              <p className="mt-1 text-xs text-muted-foreground">
                {history
                  ? "Try another filter or history type."
                  : "Completed jobs are in Warming history."}
              </p>
            </div>
          )}
        </div>
        <div className="flex flex-wrap items-center justify-between gap-3 text-xs text-muted-foreground">
          <p>
            {visible.length
              ? `${safePage * pageSize + 1}–${Math.min((safePage + 1) * pageSize, visible.length)} of ${visible.length}`
              : "0 results"}{" "}
            · {history ? "retained outcomes" : "active jobs"}
          </p>
          <div className="flex items-center gap-2">
            <Filter
              label={i18n.t("prefetch_activity.rows_per_page")}
              value={String(pageSize)}
              options={[
                ["20", "20 per page"],
                ["50", "50 per page"],
              ]}
              onChange={(v) => change({ limit: v })}
            />
            <Button
              size="sm"
              variant="outline"
              disabled={!safePage}
              onClick={() => change({ page: String(safePage - 1) })}
            >{i18n.t("prefetch_activity.previous")}{" "}</Button>
            <Button
              size="sm"
              variant="outline"
              disabled={(safePage + 1) * pageSize >= visible.length}
              onClick={() => change({ page: String(safePage + 1) })}
            >{i18n.t("prefetch_activity.next")}{" "}</Button>
          </div>
        </div>
      </section>
      <details className="rounded-lg border bg-card p-4">
        <summary className="flex cursor-pointer items-center gap-2 text-sm font-medium">
          <ChevronDown className="size-4" />{i18n.t("prefetch_activity.queue_diagnostics_and_repair_follow_up")}{" "}</summary>
        <div className="mt-3 space-y-2 text-xs text-muted-foreground">
          <p>{i18n.t("prefetch_activity.provider_response_allowance")}{" "}
            {data.reserved_wire_bytes == null
              ? "Unknown"
              : bytes(data.reserved_wire_bytes)}{" "}{i18n.t("prefetch_activity.reserved")}{" "}{bytes(cfg.daily_wire_bytes)}{i18n.t("prefetch_activity.received_since_restart")}{" "}
            {bytes(data.received_wire_bytes)}.
          </p>
          <p>{i18n.t("prefetch_activity.playback_gap_fills_waiting_to_be_saved")}{" "}{data.pending_backfills}{i18n.t("prefetch_activity.dropped_hints")}{" "}{data.dropped_backfills}.
          </p>
          <p>{i18n.t("prefetch_activity.history_shows_up_to_100_saved_outcomes")}{" "}</p>
          {data.followup.error && <p>{data.followup.error}</p>}
          {data.followup.stale && (
            <p>{i18n.t("prefetch_activity.repair_follow_up_needs_a_fresh_inspection")}</p>
          )}
          {!data.followup.stale && data.followup.entries.map((r) => (
            <p key={r.item}>
              <FileLink className="text-primary" item={r.item}>
                {data.names[r.item] || r.item.slice(0, 8)}
              </FileLink>{" "}
              · {pretty(r.status)} · {pretty(r.regrab.stage)}
              {r.warmed_at && (
                <>{" "}{i18n.t("prefetch_activity.full_warm")}{" "}{new Date(r.warmed_at).toLocaleString()}</>
              )}
              {r.replacement_item && (
                <>
                  {" "}{i18n.t("prefetch_activity.replacement_2")}{" "}
                  <FileLink
                    item={r.replacement_item}
                    className="text-primary"
                  >
                    {data.names[r.replacement_item] ||
                      r.replacement_item.slice(0, 8)}
                  </FileLink>
                </>
              )}
            </p>
          ))}
        </div>
      </details>
      <details className="rounded-lg border bg-card p-4">
        <summary className="cursor-pointer text-sm font-medium">{i18n.t("prefetch_activity.warm_a_file_manually")}{" "}</summary>
        <div className="mt-3 flex flex-wrap gap-2">
          <Input
            aria-label={i18n.t("prefetch_activity.file_id_to_warm")}
            className="min-w-0 flex-1"
            placeholder={i18n.t("prefetch_activity.imported_file_id")}
            value={item}
            onChange={(e) => setItem(e.target.value)}
          />
          <Button
            disabled={
              !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(
                item,
              ) || enqueue.isPending
            }
            onClick={() => enqueue.mutate()}
          >{i18n.t("prefetch_activity.queue_warming")}{" "}</Button>
        </div>
        {enqueue.error && <Failure error={enqueue.error} />}
      </details>
    </div>
  );
}
