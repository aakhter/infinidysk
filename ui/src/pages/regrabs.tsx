import i18n from "../i18n";
import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import { api, body, type Schemas } from "../api/client";
import { ago } from "../format";
import { Failure, Loading, Panel, TextConfirmDialog } from "../ui";
import { Button } from "@/components/ui/button";

type Journal = Schemas["RegrabStatus"];
type Cursor = Schemas["RegrabCursor"];

export function Regrabs() {
  const client = useQueryClient();
  const [cursors, setCursors] = useState<(Cursor | null)[]>([null]);
  const cursor = cursors.at(-1);
  const [abandon, setAbandon] = useState<Journal | null>(null);
  const query = useQuery({
    queryKey: ["regrabs", cursor],
    queryFn: () => body(api.GET("/api/v1/health/regrabs", {params: {query: cursor ?? {}}})),
    refetchInterval: 15000,
  });
  const control = useMutation({
    mutationFn: ({row, operation}: {row: Journal; operation: Schemas["RegrabOperation"]}) => body(api.POST("/api/v1/health/regrabs/{id}", {
      params: {path: {id: row.item}}, body: {revision: row.revision, operation},
    })),
    onSuccess: async () => {
      setAbandon(null);
      await Promise.all([client.invalidateQueries({queryKey: ["regrabs"]}), client.invalidateQueries({queryKey: ["file"]})]);
    },
    onError: async error => {toast.error(error.message); await client.invalidateQueries({queryKey: ["regrabs"]});},
  });
  return <section className="mb-6 space-y-3">
    <h2 className="font-medium">{i18n.t("regrabs.replacement_recovery")}</h2>
    <p className="text-sm text-muted-foreground">{i18n.t("regrabs.saved_requests_remain_here_after_their_source")}</p>
    {query.isPending ? <Loading /> : query.isError ? <Failure error={query.error} /> : <>
      {query.data.entries.length === 0 && <p className="text-sm text-muted-foreground">{i18n.t("regrabs.no_replacement_records_on_this_page")}</p>}
      {query.data.entries.map(row => <Panel key={row.item} className="space-y-2 p-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <span className="text-sm font-medium">{row.stage.replaceAll("_", " ")}</span>
          <span className="text-xs text-muted-foreground">{i18n.t("regrabs.updated")}{" "}{ago(row.updated_at)}</span>
        </div>
        <p className="break-all font-mono text-xs">{i18n.t("regrabs.source")}{" "}{row.item}</p>
        {row.observation && <p className="text-sm">{row.observation}</p>}
        {row.command_id != null && <p className="text-xs text-muted-foreground">{i18n.t("regrabs.arr_command")}{" "}{row.command_id}</p>}
        {!["unreadable", "unsupported", "replaced"].includes(row.stage) && <div className="flex flex-wrap gap-2">
          <Button type="button" size="sm" variant="outline" disabled={control.isPending} onClick={() => control.mutate({row, operation: "observe"})}>{i18n.t("regrabs.check_now")}</Button>
          {row.abandoned ? <Button type="button" size="sm" variant="outline" disabled={control.isPending} onClick={() => control.mutate({row, operation: "resume"})}>{i18n.t("regrabs.resume_recovery")}</Button> :
            <Button type="button" size="sm" variant="ghost" disabled={control.isPending} onClick={() => setAbandon(row)}>{i18n.t("regrabs.abandon_recovery")}</Button>}
        </div>}
      </Panel>)}
      <div className="flex flex-wrap gap-2">
        <Button type="button" size="sm" variant="outline" disabled={cursors.length === 1 || query.isFetching} onClick={() => setCursors(values => values.slice(0, -1))}>{i18n.t("regrabs.newer_requests")}</Button>
        <Button type="button" size="sm" variant="outline" disabled={!query.data.next || query.isFetching} onClick={() => {if (query.data.next) setCursors(values => [...values, query.data.next!]);}}>{i18n.t("regrabs.older_requests")}</Button>
        <Button type="button" size="sm" variant="ghost" disabled={query.isFetching} onClick={() => {if (cursors.length > 1) setCursors([null]); else void query.refetch();}}>{i18n.t("regrabs.latest_requests")}</Button>
      </div>
    </>}
    <TextConfirmDialog open={abandon !== null} onOpenChange={open => {if (!open) setAbandon(null);}}
      title={i18n.t("regrabs.abandon_replacement_recovery")}
      message={i18n.t("regrabs.stops_future_automatic_recovery_for_this_request")}
      expected={i18n.t("regrabs.abandon")} confirm={i18n.t("regrabs.abandon_recovery")} onConfirm={() => {if (abandon) control.mutate({row: abandon, operation: "abandon"});}} />
  </section>;
}
