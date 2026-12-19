import i18n from "../i18n";
import { useQuery } from "@tanstack/react-query";
import { ChevronRight } from "lucide-react";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { api, body, type Schemas } from "../api/client";
import { ago, stamp } from "../format";
import { Failure, Loading, Panel } from "../ui";

type Repair = Schemas["LegacyRepairStatus"];

const statusLabels = {
  pending: "Awaiting replacement proof",
  held: "Replacement observed · Retirement held",
  unbound: "Replacement observed · No source linked",
  absent: "Replacement observed · Source absent",
  retired: "Old source retired",
};

function repairStatus(row: Repair): keyof typeof statusLabels {
  if (row.retired_at != null) return "retired";
  if (row.resolved_at == null) return "pending";
  if (row.source_present) return "held";
  return row.item_id == null ? "unbound" : "absent";
}

function RepairRecords({ rows }: { rows: Repair[] }) {
  const groups: Record<keyof typeof statusLabels, Repair[]> = {
    pending: [],
    held: [],
    unbound: [],
    absent: [],
    retired: [],
  };
  for (const row of rows) groups[repairStatus(row)].push(row);

  return (
    <Panel className="divide-y">
      {(Object.keys(groups) as (keyof typeof statusLabels)[]).map((status) => {
        const records = groups[status];
        if (records.length === 0) return null;
        return (
          <details key={status} className="group">
            <summary className="flex cursor-pointer list-none items-center gap-2 px-4 py-3 text-sm focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring [&::-webkit-details-marker]:hidden">
              <ChevronRight aria-hidden="true" className="size-4 shrink-0 text-muted-foreground group-open:rotate-90" />
              <span className="flex-1 font-medium">{statusLabels[status]}</span>
              <span className="shrink-0 text-xs tabular-nums text-muted-foreground">
                {records.length} {records.length === 1 ? "record" : "records"}
              </span>
            </summary>
            <Table className="border-t">
              <TableHeader>
                <TableRow>
                  <TableHead className="pl-4">{i18n.t("legacy_repairs.evidence")}</TableHead>
                  <TableHead className="hidden sm:table-cell">{i18n.t("legacy_repairs.original_source")}</TableHead>
                  <TableHead className="w-32 pr-4 text-right">{i18n.t("legacy_repairs.checked")}</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {records.map((row) => (
                  <TableRow key={row.evidence_id}>
                    <TableCell className="whitespace-normal pl-4">
                      <span className="block break-all font-mono text-xs" title={row.evidence_id}>{row.evidence_id.slice(0, 16)}</span>
                      <span className="block text-xs text-muted-foreground">{row.kind}</span>
                      {row.item_id && (
                        <span className="block break-all font-mono text-xs text-muted-foreground sm:hidden">{row.item_id}</span>
                      )}
                    </TableCell>
                    <TableCell className="hidden font-mono text-xs sm:table-cell">{row.item_id ?? "–"}</TableCell>
                    <TableCell className="whitespace-normal pr-4 text-right text-xs text-muted-foreground" title={row.observed_at > 0 ? stamp(row.observed_at) : undefined}>
                      {row.observed_at > 0 ? ago(row.observed_at) : "–"}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </details>
        );
      })}
    </Panel>
  );
}

export function LegacyRepairs() {
  const query = useQuery({
    queryKey: ["legacy-repairs"],
    queryFn: () => body(api.GET("/api/v1/health/legacy-repairs")),
    refetchInterval: 15_000,
  });
  if (query.isSuccess && query.data.length === 0) return null;

  return (
    <section className="mb-6 space-y-3" aria-labelledby="legacy-repairs-heading">
      <div className="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1">
        <h2 id="legacy-repairs-heading" className="font-medium">{i18n.t("legacy_repairs.repairs_carried_over_from_1_x")}</h2>
        {query.data?.length === 128 && <p className="text-xs text-muted-foreground">{i18n.t("legacy_repairs.showing_the_latest_128_records")}</p>}
      </div>
      {query.isPending ? <Loading /> : query.isError ? <Failure error={query.error} /> : <RepairRecords rows={query.data} />}
    </section>
  );
}
