import i18n from "../i18n";
import { Link, useSearchParams } from "react-router";
import { Button } from "@/components/ui/button";
import { PageHeader } from "../ui";
import { SmartPrefetchSettings } from "./smart-prefetch-settings";
import { PrefetchPanel } from "./prefetch";
export function SmartPrefetch() {
  const [params, setParams] = useSearchParams();
  const chosen = params.get("tab");
  const section =
    chosen === "predictions" || chosen === "settings" ? chosen : "activity";
  return (
    <>
      <PageHeader
        title={i18n.t("smart_prefetch.smart_prefetch")}
        description={i18n.t("smart_prefetch.warming_activity_plex_predictions_and_the_policies")}
      >
        <Button variant="outline" asChild>
          <Link to="/native-cache">{i18n.t("smart_prefetch.native_cache")}</Link>
        </Button>
      </PageHeader>
      <nav
        className="mb-6 flex flex-wrap gap-2"
        aria-label={i18n.t("smart_prefetch.smart_prefetch_views")}
      >
        {(
          [
            ["activity", "Activity and history"],
            ["predictions", "Predictions"],
            ["settings", "Settings"],
          ] as const
        ).map(([value, label]) => (
          <Button
            key={value}
            variant={section === value ? "secondary" : "ghost"}
            aria-current={section === value ? "page" : undefined}
            onClick={() => {
              const next = new URLSearchParams(params);
              next.set("tab", value);
              setParams(next);
            }}
          >
            {label}
          </Button>
        ))}
      </nav>
      {section === "settings" ? (
        <SmartPrefetchSettings />
      ) : (
        <PrefetchPanel section={section} />
      )}
    </>
  );
}
