import i18n from "../i18n";
import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import { api, body, type Schemas } from "../api/client";
import { Failure, Panel } from "../ui";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";

export function ContentSweep() {
  const client = useQueryClient();
  const [category, setCategory] = useState("");
  const [limit, setLimit] = useState("");
  const query = useQuery({queryKey: ["content-sweep"], queryFn: () => body(api.GET("/api/v1/health/content-sweep")), refetchInterval: 5000});
  const action = useMutation({
    mutationFn: (control: Schemas["ContentSweepOperation"]) => body(api.POST("/api/v1/health/content-sweep", {body: {...control, revision: query.data!.revision}})),
    onSuccess: async () => {await client.invalidateQueries({queryKey: ["content-sweep"]});},
    onError: async error => {toast.error(error.message); await client.invalidateQueries({queryKey: ["content-sweep"]});},
  });
  const state = query.data?.state;
  const valid = !limit || (/^\d+$/.test(limit) && Number(limit) > 0 && Number(limit) <= 10000000);
  return <Panel className="mb-6 space-y-3 p-4">
    <h2 className="font-medium">{i18n.t("content_sweep.imported_content_sweep")}</h2>
    <p className="text-sm text-muted-foreground">{i18n.t("content_sweep.samples_decoded_articles_from_each_imported_media")}</p>
    {query.isError && <Failure error={query.error} />}
    {state && <>
      <p className="text-sm">{state.status} · {state.checked} / {query.data?.total ?? 0}{" "}{i18n.t("content_sweep.processed")}{" "}{state.healthy}{" "}{i18n.t("content_sweep.sampled_healthy")}{" "}{state.damaged}{" "}{i18n.t("content_sweep.damaged")}{" "}{state.unverifiable}{" "}{i18n.t("content_sweep.unverified")}{" "}{state.skipped}{" "}{i18n.t("content_sweep.skipped")}</p>
      <div className="flex flex-wrap items-end gap-2">
        <label className="space-y-1 text-sm">{i18n.t("content_sweep.category_blank_for_all")}<Input aria-label={i18n.t("content_sweep.sweep_category")} value={category} maxLength={128} onChange={e => setCategory(e.target.value)} disabled={state.status === "running" || action.isPending} /></label>
        <label className="space-y-1 text-sm">{i18n.t("content_sweep.files_per_run_blank_for_all")}<Input aria-label={i18n.t("content_sweep.sweep_limit")} inputMode="numeric" value={limit} onChange={e => setLimit(e.target.value)} disabled={state.status === "running" || action.isPending} /></label>
        <Button disabled={action.isPending || state.status === "running" || !valid || /[/\\\x00-\x1f]/.test(category) || [".", ".."].includes(category)} onClick={() => action.mutate({operation: "start", category: category || null, limit: limit ? Number(limit) : null})}>{i18n.t("content_sweep.start_new_sweep")}</Button>
        {state.status === "running" && <Button variant="outline" disabled={action.isPending} onClick={() => action.mutate({operation: "pause"})}>{i18n.t("content_sweep.pause_sweep")}</Button>}
        {state.status === "paused" && <Button variant="outline" disabled={action.isPending} onClick={() => action.mutate({operation: "resume"})}>{i18n.t("content_sweep.resume_sweep")}</Button>}
      </div>
      <p className="text-xs text-muted-foreground">{i18n.t("content_sweep.starting_a_new_sweep_replaces_its_candidate")}</p>
      {state.recent.length > 0 && <details><summary className="cursor-pointer text-sm">{i18n.t("content_sweep.recent_findings")}{state.recent.length})</summary><ul className="mt-2 space-y-1 text-xs">{state.recent.slice().reverse().map((finding, i) => <li className="break-all" key={`${finding.item}-${i}`}>{finding.outcome}{" "}{i18n.t("content_sweep.source")}{" "}{finding.item}</li>)}</ul></details>}
    </>}
  </Panel>;
}
