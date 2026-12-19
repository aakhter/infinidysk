import i18n from "../i18n";
import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import { api, body, type Schemas } from "../api/client";
import { bytes } from "../format";
import { Failure, Field, Locked, SettingsPanel, Toggle } from "../ui";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";

import { OriginalCacheSettings } from "./original-cache-settings";
import { Link } from "react-router";
import { NativeCacheRecovery } from "./native-cache-recovery";
import { NativeCacheProbe, NativeCacheTools } from "./native-cache-tools";

type Settings = Schemas["NativeCacheSettings"];
type Entry = Schemas["NativeCacheEntry"];

export function NativeCachePanel({
  value,
  locked,
  onChange,
}: {
  value: Settings;
  locked: (path: string) => boolean;
  onChange: (value: Settings) => void;
}) {
  const patch = (change: Partial<Settings>) =>
    onChange({ ...value, ...change });
  const folder = (
    index: number,
    change: Partial<Schemas["NativeCacheFolder"]>,
  ) =>
    patch({
      folders: value.folders.map((f, i) =>
        i === index ? { ...f, ...change } : f,
      ),
    });
  return (
    <>
      <SettingsPanel title={i18n.t("native_cache.playback_cache")}>
        <Toggle
          id="native-cache-enabled"
          label={
            <>{i18n.t("native_cache.enable_native_cache")}{" "}
              <Locked locked={locked("native_cache.enabled")} />
            </>
          }
          hint={i18n.t("native_cache.verified_media_is_shared_by_fuse_webdav")}
          checked={value.enabled}
          disabled={locked("native_cache.enabled")}
          onChange={(enabled) => patch({ enabled })}
        />
        <Toggle
          id="native-prefer-v2-writes"
          label={<>{i18n.t("native_cache.write_new_blocks_to_v2_storage")}{" "}<Locked locked={locked("native_cache.prefer_native_writes")} /></>}
          hint={i18n.t("native_cache.new_blocks_use_writable_v2_folders_after")}
          checked={value.prefer_native_writes ?? false}
          disabled={locked("native_cache.prefer_native_writes")}
          onChange={(prefer_native_writes) => patch({ prefer_native_writes })}
        />
        {value.recovery_mode && (
          <p role="status" className="text-sm text-warning-text">{i18n.t("native_cache.recovery_mode_is_selected_writes_and_eviction")}{" "}</p>
        )}
      </SettingsPanel>
      <OriginalCacheSettings
        value={value.legacy}
        locked={locked}
        onChange={(legacy) => patch({ legacy })}
      />
      <details
        className="group border-t pt-4"
        open={value.legacy ? undefined : true}
      >
        <summary className="cursor-pointer p-4 text-sm font-medium focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">{i18n.t("native_cache.advanced_cache_settings")}{" "}<span className="mt-1 block text-xs font-normal text-muted-foreground">{i18n.t("native_cache.buffer_limits_new_storage_folders_and_recovery")}{" "}</span>
        </summary>
        <div className="space-y-5 border-t p-4">
          <SettingsPanel title={i18n.t("native_cache.storage_layout_and_recovery")}>
            <p className="text-sm text-muted-foreground">{i18n.t("native_cache.keeps_verified_media_chunks_for_playback_over")}{" "}</p>
            <Toggle
              id="native-recovery-mode"
              label={
                <>{i18n.t("native_cache.recovery_mode")}{" "}
                  <Locked locked={locked("native_cache.recovery_mode")} />
                </>
              }
              hint={i18n.t("native_cache.requires_a_restart_reconstructs_coverage_only_from")}
              checked={value.recovery_mode}
              disabled={locked("native_cache.recovery_mode")}
              onChange={(recovery_mode) => patch({ recovery_mode })}
            />
            <Field
              id="native-catalogue"
              label={i18n.t("native_cache.local_catalogue_directory")}
              hint={i18n.t("native_cache.keep_this_on_local_storage_separate_from")}
            >
              <Input
                id="native-catalogue"
                value={value.metadata_path}
                disabled={locked("native_cache.metadata_path")}
                onChange={(e) => patch({ metadata_path: e.target.value })}
              />
            </Field>
            <div className="grid gap-4 sm:grid-cols-2">
              {(
                [
                  ["buffer_mb", "Buffer budget (MB)"],
                  ["min_file_mb", "Minimum file size (MB)"],
                  ["chunk_mb", "Chunk target (MB)"],
                  ["io_timeout_ms", "Storage wait limit (ms)"],
                ] as const
              ).map(([key, label]) => (
                <Field
                  key={key}
                  id={`native-${key}`}
                  label={label}
                  hint={
                    key === "chunk_mb"
                      ? "Rounded up to a verified block boundary. Existing entries retain their layout."
                      : undefined
                  }
                >
                  <Input
                    id={`native-${key}`}
                    type="number"
                    min={
                      key === "min_file_mb"
                        ? 0
                        : key === "buffer_mb"
                          ? 9
                          : key === "io_timeout_ms"
                            ? 100
                            : 4
                    }
                    value={value[key]}
                    disabled={locked(`native_cache.${key}`)}
                    onChange={(e) => patch({ [key]: Number(e.target.value) })}
                  />
                </Field>
              ))}
            </div>
            <p className="text-sm text-muted-foreground">{i18n.t("native_cache.disable_the_disk_segment_cache_before_enabling")}{" "}</p>
            <div className="space-y-4">
              {value.folders.map((f, i) => (
                <div key={f.id} className="space-y-3 rounded-lg border p-4">
                  <div className="flex items-center justify-between">
                    <span className="text-sm font-medium">{i18n.t("native_cache.cache_folder")}{" "}{i + 1}
                    </span>
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      disabled={locked("native_cache.folders")}
                      onClick={() =>
                        patch({
                          folders: value.folders.filter((_, j) => j !== i),
                        })
                      }
                    >{i18n.t("native_cache.remove")}{" "}</Button>
                  </div>
                  <Field id={`native-folder-${f.id}-path`} label={i18n.t("native_cache.path")}>
                    <Input
                      id={`native-folder-${f.id}-path`}
                      value={f.path}
                      disabled={locked("native_cache.folders")}
                      onChange={(e) => folder(i, { path: e.target.value })}
                    />
                  </Field>
                  <div className="grid gap-3 sm:grid-cols-2">
                    <Field label={i18n.t("native_cache.quota_gb")}>
                      <Input
                        type="number"
                        min={1}
                        value={f.quota_bytes / 1e9}
                        disabled={locked("native_cache.folders")}
                        onChange={(e) =>
                          folder(i, {
                            quota_bytes: Number(e.target.value) * 1e9,
                          })
                        }
                      />
                    </Field>
                    <Field label={i18n.t("native_cache.keep_free_gb")}>
                      <Input
                        type="number"
                        min={0}
                        value={f.min_free_bytes / 1e9}
                        disabled={locked("native_cache.folders")}
                        onChange={(e) =>
                          folder(i, {
                            min_free_bytes: Number(e.target.value) * 1e9,
                          })
                        }
                      />
                    </Field>
                    <Field label={i18n.t("native_cache.placement_priority")}>
                      <Input
                        type="number"
                        value={f.priority}
                        disabled={locked("native_cache.folders")}
                        onChange={(e) =>
                          folder(i, { priority: Number(e.target.value) })
                        }
                      />
                    </Field>
                    <Field
                      label={i18n.t("native_cache.maximum_age_hours")}
                      hint={i18n.t("native_cache.zero_keeps_files_until_space_is_needed")}
                    >
                      <Input
                        type="number"
                        min={0}
                        value={f.max_age_hours}
                        disabled={locked("native_cache.folders")}
                        onChange={(e) =>
                          folder(i, { max_age_hours: Number(e.target.value) })
                        }
                      />
                    </Field>
                  </div>
                  <Toggle
                    id={`native-folder-${f.id}-enabled`}
                    label={i18n.t("native_cache.enabled")}
                    checked={f.enabled}
                    disabled={locked("native_cache.folders")}
                    onChange={(enabled) => folder(i, { enabled })}
                  />
                  <Toggle
                    id={`native-folder-${f.id}-readonly`}
                    label={i18n.t("native_cache.read_only")}
                    checked={f.read_only}
                    disabled={locked("native_cache.folders")}
                    onChange={(read_only) => folder(i, { read_only })}
                  />
                </div>
              ))}
              <Button
                type="button"
                variant="outline"
                disabled={locked("native_cache.folders")}
                onClick={() =>
                  patch({
                    folders: [
                      ...value.folders,
                      {
                        id: crypto.randomUUID(),
                        path: "",
                        enabled: true,
                        read_only: false,
                        priority: 0,
                        quota_bytes: 100e9,
                        min_free_bytes: 1e9,
                        max_age_hours: 0,
                        high_percent: 90,
                        low_percent: 80,
                      },
                    ],
                  })
                }
              >{i18n.t("native_cache.add_cache_folder")}{" "}</Button>
            </div>
          </SettingsPanel>
          {!value.legacy && value.folders.length > 0 && <LegacyCacheImport />}
        </div>
      </details>
      {!value.legacy && (
        <p className="text-sm">
          <Link
            className="text-primary underline underline-offset-4"
            to="/native-cache"
          >{i18n.t("native_cache.view_cache_activity_and_cached_files")}{" "}</Link>
        </p>
      )}
    </>
  );
}
export function NativeCacheBrowser({
  folders,
}: {
  folders: Schemas["NativeCacheFolder"][];
}) {
  const queryClient = useQueryClient();
  const [offset, setOffset] = useState(0);
  const [selected, setSelected] = useState<Entry | null>(null);
  const [evict, setEvict] = useState<Entry | null>(null);
  const status = useQuery({
    queryKey: ["native-cache-status"],
    queryFn: () => body(api.GET("/api/v1/native-cache")),
    refetchInterval: 5000,
  });
  const entries = useQuery({
    queryKey: ["native-cache-files", offset],
    queryFn: () =>
      body(
        api.GET("/api/v1/native-cache/files", {
          params: { query: { offset, limit: 50 } },
        }),
      ),
    enabled: status.data?.available === true,
    refetchInterval: 5000,
  });
  const coverage = useQuery({
    queryKey: ["native-cache-coverage", selected],
    queryFn: () =>
      body(api.POST("/api/v1/native-cache/coverage", { body: selected! })),
    enabled: selected !== null,
  });
  const action = useMutation({
    mutationFn: ({
      entry,
      operation,
    }: {
      entry: Entry;
      operation: Schemas["NativeCacheOperation"];
    }) =>
      body(
        api.POST("/api/v1/native-cache/files", { body: { entry, operation } }),
      ),
    onSuccess: async (changed) => {
      if (!changed)
        toast.info(
          status.data?.recovery_mode
            ? "Cache recovery mode keeps payloads read only."
            : "The file is active, pinned, or already removed.",
        );
      setSelected(null);
      await queryClient.invalidateQueries({ queryKey: ["native-cache-files"] });
      await queryClient.invalidateQueries({
        queryKey: ["native-cache-status"],
      });
    },
    onError: (error) => toast.error(error.message),
  });
  return (
    <>
      <AlertDialog
        open={evict !== null}
        onOpenChange={(open) => {
          if (!open) setEvict(null);
        }}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{i18n.t("native_cache.evict_cached_file")}</AlertDialogTitle>
            <AlertDialogDescription>{i18n.t("native_cache.future_playback_will_fetch_this_file_from")}{" "}</AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{i18n.t("native_cache.cancel")}</AlertDialogCancel>
            <AlertDialogAction
              onClick={() => {
                if (evict) action.mutate({ entry: evict, operation: "evict" });
                setEvict(null);
              }}
            >{i18n.t("native_cache.evict")}{" "}</AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
      <SettingsPanel title={i18n.t("native_cache.cached_files")}>
        {status.error && <Failure error={status.error} />}
        {status.data?.reason && (
          <p className="text-sm text-destructive">{status.data.reason}</p>
        )}
        {!status.data?.available ? (
          <p className="text-sm text-muted-foreground">{i18n.t("native_cache.the_final_media_cache_is_inactive_enable")}{" "}</p>
        ) : (
          <>
            <p className="text-sm text-muted-foreground">
              {status.data.stats?.files ?? 0}{" "}{i18n.t("native_cache.files")}{" "}
              {bytes(status.data.stats?.bytes ?? 0)}{" "}{i18n.t("native_cache.verified_bytes_coverage_is_a_catalogue_snapshot")}{" "}</p>
            {status.data.stats?.io && (
              <div className="space-y-1 rounded-lg border p-3 text-xs text-muted-foreground">
                <p className="text-sm font-medium text-foreground">{i18n.t("native_cache.storage_i_o_since_restart")}{" "}</p>
                <p>
                  {bytes(status.data.stats.io.verified_read_bytes)}{" "}{i18n.t("native_cache.verified_block_reads")}{" "}{bytes(status.data.stats.io.synced_write_bytes)}{" "}{i18n.t("native_cache.synced_writes")}{" "}</p>
                <p>
                  {status.data.stats.io.active}{" "}{i18n.t("native_cache.running")}{" "}
                  {status.data.stats.io.queued}{" "}{i18n.t("native_cache.queued")}{" "}
                  {status.data.stats.io.available_buffer_blocks}{" "}{i18n.t("native_cache.buffer_blocks_available")}{" "}{status.data.stats.io.failed}{" "}{i18n.t("native_cache.failed_requests")}{" "}</p>
                <p>{i18n.t("native_cache.tracks_physical_cache_work_including_work_still")}{" "}</p>
              </div>
            )}
            <NativeCacheTools />
            <NativeCacheRecovery folders={folders} />
            {entries.error && <Failure error={entries.error} />}
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b text-left text-muted-foreground">
                    <th className="p-2">{i18n.t("native_cache.file")}</th>
                    <th className="p-2">{i18n.t("native_cache.coverage")}</th>
                    <th className="p-2">{i18n.t("native_cache.actions")}</th>
                  </tr>
                </thead>
                <tbody>
                  {entries.data?.map((entry) => (
                    <tr
                      key={`${entry.item}-${entry.revision}`}
                      className="border-b"
                    >
                      <td className="p-2 font-mono text-xs">
                        {entry.item.slice(0, 8)} · {entry.revision.slice(0, 8)}
                      </td>
                      <td className="p-2">
                        {bytes(entry.cached_bytes)} / {bytes(entry.size_bytes)}
                      </td>
                      <td className="flex gap-1 p-2">
                        <Button
                          type="button"
                          variant="ghost"
                          size="sm"
                          onClick={() => setSelected(entry)}
                        >{i18n.t("native_cache.ranges")}{" "}</Button>
                        <Button
                          type="button"
                          variant="ghost"
                          size="sm"
                          disabled={action.isPending}
                          onClick={() =>
                            action.mutate({
                              entry,
                              operation: entry.pinned ? "unpin" : "pin",
                            })
                          }
                        >
                          {entry.pinned ? "Unpin" : "Pin"}
                        </Button>
                        <Button
                          type="button"
                          variant="ghost"
                          size="sm"
                          disabled={entry.pinned || action.isPending}
                          onClick={() => setEvict(entry)}
                        >{i18n.t("native_cache.evict")}{" "}</Button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <div className="flex gap-2">
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={offset === 0}
                onClick={() => setOffset(Math.max(0, offset - 50))}
              >{i18n.t("native_cache.previous")}{" "}</Button>
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={(entries.data?.length ?? 0) < 50}
                onClick={() => setOffset(offset + 50)}
              >{i18n.t("native_cache.next")}{" "}</Button>
            </div>
            {selected && (
              <div className="space-y-1 rounded-lg border p-3">
                <p className="text-sm font-medium">{i18n.t("native_cache.verified_ranges_end_exclusive")}{" "}</p>
                {coverage.error && <Failure error={coverage.error} />}
                <p className="break-words font-mono text-xs">
                  {coverage.data
                    ?.map((r) => `${r.start}–${r.end}`)
                    .join(", ") || "No verified ranges"}
                </p>
                <NativeCacheProbe
                  key={`${selected.item}-${selected.revision}`}
                  entry={selected}
                />
              </div>
            )}
          </>
        )}
      </SettingsPanel>
    </>
  );
}

function LegacyCacheImport() {
  type Request = Schemas["LegacyCacheImport"];
  const saved = () => {
    try {
      return JSON.parse(
        localStorage.getItem("legacy-cache-import") || "null",
      ) as {
        request: Request;
        bytes: number;
        rejected: number;
        complete: boolean;
      } | null;
    } catch {
      return null;
    }
  };
  const [progress, setProgress] = useState(saved);
  const [path, setPath] = useState(progress?.request.metadata_path || "");
  const [folders, setFolders] = useState(
    progress?.request.folders || [{ id: "", path: "" }],
  );
  const [running, setRunning] = useState(false);
  const [failure, setFailure] = useState<string | null>(null);
  const active = useRef(false);
  const queryClient = useQueryClient();
  useEffect(
    () => () => {
      active.current = false;
    },
    [],
  );
  const run = async () => {
    if (active.current) return;
    active.current = true;
    setRunning(true);
    setFailure(null);
    let state = progress || {
      request: {
        metadata_path: path,
        folders,
        cursor: { after_key: "", offset: -1 },
      },
      bytes: 0,
      rejected: 0,
      complete: false,
    };
    try {
      while (active.current && !state.complete) {
        const report = await body(
          api.POST("/api/v1/native-cache/import-legacy", {
            body: state.request,
          }),
        );
        state = {
          ...state,
          request: { ...state.request, cursor: report.cursor },
          bytes: state.bytes + report.processed_bytes,
          rejected:
            state.rejected + report.rejected_entries + report.rejected_blocks,
          complete: report.complete,
        };
        localStorage.setItem("legacy-cache-import", JSON.stringify(state));
        setProgress(state);
        void queryClient.invalidateQueries({
          queryKey: ["native-cache-files"],
        });
        if (report.paused) {
          setFailure(
            "Import paused because cache storage or buffers are unavailable. Free space or wait for playback to finish, then resume.",
          );
          break;
        }
      }
    } catch (error) {
      setFailure(
        error instanceof Error ? error.message : "Legacy cache import failed",
      );
    } finally {
      active.current = false;
      setRunning(false);
    }
  };
  return (
    <SettingsPanel title={i18n.t("native_cache.import_a_1_x_native_cache")}>
      <p className="text-sm text-muted-foreground">{i18n.t("native_cache.import_the_c_installation_first_keep_1")}{" "}</p>
      <Field id="legacy-native-metadata" label={i18n.t("native_cache.1_x_native_metadata_directory")}>
        <Input
          id="legacy-native-metadata"
          value={path}
          disabled={running || !!progress}
          onChange={(event) => setPath(event.target.value)}
          placeholder="/legacy-config/native-cache-metadata"
        />
      </Field>
      {folders.map((folder, index) => (
        <div key={index} className="grid gap-2 sm:grid-cols-2">
          <Field id={`legacy-folder-${index}-id`} label={i18n.t("native_cache.1_x_folder_id")}>
            <Input
              id={`legacy-folder-${index}-id`}
              value={folder.id}
              disabled={running || !!progress}
              onChange={(event) =>
                setFolders(
                  folders.map((value, i) =>
                    i === index ? { ...value, id: event.target.value } : value,
                  ),
                )
              }
            />
          </Field>
          <Field
            id={`legacy-folder-${index}-path`}
            label={i18n.t("native_cache.1_x_cache_folder_path")}
          >
            <Input
              id={`legacy-folder-${index}-path`}
              value={folder.path}
              disabled={running || !!progress}
              onChange={(event) =>
                setFolders(
                  folders.map((value, i) =>
                    i === index
                      ? { ...value, path: event.target.value }
                      : value,
                  ),
                )
              }
            />
          </Field>
        </div>
      ))}
      {!progress && (
        <Button
          type="button"
          variant="outline"
          disabled={running || folders.length >= 32}
          onClick={() => setFolders([...folders, { id: "", path: "" }])}
        >{i18n.t("native_cache.add_source_folder")}{" "}</Button>
      )}
      {progress && (
        <p className="text-sm" role="status">
          {progress.complete ? "Import complete" : "Import progress saved"} ·{" "}
          {bytes(progress.bytes)}{" "}{i18n.t("native_cache.processed")}{" "}{progress.rejected}{" "}{i18n.t("native_cache.rejected_entries_or_blocks")}{" "}</p>
      )}
      {failure && (
        <p className="text-sm text-destructive" role="alert">
          {failure}
        </p>
      )}
      <div className="flex flex-wrap gap-2">
        <Button
          type="button"
          disabled={
            running ||
            progress?.complete ||
            !path ||
            folders.some((folder) => !folder.id || !folder.path)
          }
          onClick={() => void run()}
        >
          {progress ? "Resume import" : "Copy verified cache"}
        </Button>
        {running && (
          <Button
            type="button"
            variant="outline"
            onClick={() => {
              active.current = false;
            }}
          >{i18n.t("native_cache.pause_after_this_batch")}{" "}</Button>
        )}
        {progress && !running && (
          <Button
            type="button"
            variant="outline"
            onClick={() => {
              localStorage.removeItem("legacy-cache-import");
              setProgress(null);
              setFailure(null);
            }}
          >{i18n.t("native_cache.start_another_import")}{" "}</Button>
        )}
      </div>
    </SettingsPanel>
  );
}
