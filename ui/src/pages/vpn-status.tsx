import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Loader2, RefreshCw, ShieldAlert, ShieldCheck, ShieldOff } from "lucide-react";
import { useTranslation } from "react-i18next";
import { api, body, type Schemas } from "../api/client";
import { ago } from "../format";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Failure, Status, type Tone } from "../ui";

export type VpnStatus = Schemas["NetworkVpnStatus"];

const VPN_QUERY_KEY = ["network", "vpn"] as const;

export function useVpnStatus() {
  return useQuery({
    queryKey: VPN_QUERY_KEY,
    queryFn: () => body(api.GET("/api/v1/network/vpn")),
    refetchInterval: 10_000,
  });
}

export function useEgressCheck() {
  const client = useQueryClient();
  return useMutation({
    mutationFn: () => body(api.POST("/api/v1/network/egress-check")),
    onSuccess: (next) => client.setQueryData(VPN_QUERY_KEY, next),
  });
}

export function VpnStatusContent({ compact = false }: { compact?: boolean }) {
  const { t } = useTranslation();
  const status = useVpnStatus();
  const check = useEgressCheck();

  if (status.isError) return <Failure error={status.error} />;
  const data = status.data;
  if (!data) return null;

  const tone: Tone = !data.supported
    ? "muted"
    : data.protected
      ? "success"
      : data.guard_enabled
        ? "destructive"
        : "warning";

  const label = !data.supported
    ? t("system.vpn.unsupported")
    : data.protected
      ? t("system.vpn.protected")
      : t("system.vpn.unprotected");

  const egress = data.last_egress;
  const location = egress
    ? [egress.city, egress.region, egress.country].filter(Boolean).join(", ")
    : "";

  return (
    <div className="space-y-1.5">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex min-w-0 flex-wrap items-center gap-x-2.5 gap-y-1">
          <Status tone={tone}>
            <span className="font-medium">{label}</span>
          </Status>
          {data.default_interface && (
            <span className="text-muted-foreground font-mono text-xs">{data.default_interface}</span>
          )}
          {data.routing_mode === "split_default" && (
            <Badge variant="outline" className="text-xs">
              {t("system.vpn.split_default")}
            </Badge>
          )}
          {data.guard_enabled && (
            <Badge variant="outline" className="text-xs">
              {t("system.vpn.guard_on")}
            </Badge>
          )}
          {data.provider_proxy_enabled && (
            <Badge variant="outline" className="text-xs">
              {t("system.vpn.proxy_on")}
            </Badge>
          )}
        </div>
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={check.isPending}
          onClick={() => check.mutate()}
        >
          {check.isPending ? <Loader2 className="animate-spin" /> : <RefreshCw />}
          {t("system.vpn.check_egress")}
        </Button>
      </div>
      {data.reason && (
        <p lang="en" className={data.guard_enabled && !data.protected ? "text-destructive text-xs" : "text-muted-foreground text-xs"}>
          {data.reason}
        </p>
      )}
      {check.isError && <Failure error={check.error} />}
      {egress && (
        <div className="text-muted-foreground flex flex-wrap items-baseline gap-x-2 gap-y-0.5 text-xs">
          {egress.ok ? (
            <>
              <span className="text-foreground font-mono">{egress.ip}</span>
              {location && <span>{location}</span>}
              {egress.org && <span className={compact ? "truncate" : undefined}>{egress.org}</span>}
              {egress.source && <span>· {egress.source}</span>}
              <span className="tabular-nums">· {ago(egress.checked_at_ms)}</span>
            </>
          ) : (
            <span lang="en" className="text-destructive">
              {egress.error ?? t("system.vpn.egress_failed")}
            </span>
          )}
        </div>
      )}
    </div>
  );
}

export function VpnStatusIcon() {
  const { data } = useVpnStatus();
  if (!data?.supported) return <ShieldOff className="text-muted-foreground size-4" />;
  if (data.protected) return <ShieldCheck className="text-success size-4" />;
  return <ShieldAlert className={data.guard_enabled ? "text-destructive size-4" : "text-warning-text size-4"} />;
}
