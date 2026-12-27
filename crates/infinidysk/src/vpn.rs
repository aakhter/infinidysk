//! VPN tunnel interface inspection, pre-dial guard, and on-demand public egress IP lookup.
//!
//! The tunnel check reads local kernel state (`/proc/net/route` and `/sys/class/net/<iface>/flags`
//! on Linux) so it runs in microseconds with zero external traffic and never flakes on third-party
//! IP service outages. The public egress IP check is strictly on-demand and informational.

use std::net::Ipv4Addr;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::config;

const EGRESS_TIMEOUT: Duration = Duration::from_secs(6);

/// Public egress IP lookup result (informational only; never gates `/healthz` or downloads).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[schema(as = NetworkEgressInfo)]
pub struct NetworkEgressInfo {
    pub ok: bool,
    pub ip: Option<String>,
    pub city: Option<String>,
    pub region: Option<String>,
    pub country: Option<String>,
    pub org: Option<String>,
    pub source: Option<String>,
    pub error: Option<String>,
    pub checked_at_ms: i64,
}

/// Live VPN tunnel routing status and optional last egress IP check result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[schema(as = NetworkVpnStatus)]
#[allow(clippy::struct_excessive_bools)]
pub struct NetworkVpnStatus {
    pub supported: bool,
    pub guard_enabled: bool,
    pub protected: bool,
    pub default_interface: Option<String>,
    /// `split_default` (`0.0.0.0/1` + `128.0.0.0/1`), `default` (`0.0.0.0/0`), or `none`.
    pub routing_mode: String,
    pub interface_prefixes: Vec<String>,
    pub active_tunnel_interfaces: Vec<String>,
    pub provider_proxy_enabled: bool,
    pub reason: Option<String>,
    pub last_egress: Option<NetworkEgressInfo>,
}

/// Parsed summary of the kernel IPv4 default routing table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RouteSummary {
    pub default_interface: Option<String>,
    /// Set when `0.0.0.0/1` and `128.0.0.0/1` exist on different interfaces.
    pub split_interfaces: Option<(String, String)>,
    pub routing_mode: &'static str,
}

/// Parses Linux `/proc/net/route` into the effective default internet route.
///
/// `OpenVPN` commonly installs split `/1` routes (`0.0.0.0/1` and `128.0.0.0/1`) over `tun0`
/// while leaving a lower-priority `0.0.0.0/0` fallback row on `eth0`. Checking only
/// `0.0.0.0/0` would falsely report `eth0`.
#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
pub(crate) fn parse_proc_net_route(contents: &str) -> RouteSummary {
    const RTF_UP: u32 = 0x1;

    let mut lower_half: Option<(u32, String)> = None; // 0.0.0.0/1
    let mut upper_half: Option<(u32, String)> = None; // 128.0.0.0/1
    let mut default_route: Option<(u32, String)> = None; // 0.0.0.0/0

    let lower_dest = Ipv4Addr::UNSPECIFIED;
    let upper_dest = Ipv4Addr::new(128, 0, 0, 0);
    let half_mask = Ipv4Addr::new(128, 0, 0, 0);
    let zero_mask = Ipv4Addr::UNSPECIFIED;

    for line in contents.lines().skip(1) {
        let mut cols = line.split_whitespace();
        let (
            Some(iface),
            Some(dest_hex),
            Some(_gw),
            Some(flags_hex),
            Some(_refcnt),
            Some(_use),
            Some(metric_str),
            Some(mask_hex),
        ) = (
            cols.next(),
            cols.next(),
            cols.next(),
            cols.next(),
            cols.next(),
            cols.next(),
            cols.next(),
            cols.next(),
        )
        else {
            continue;
        };
        let (Ok(dest_raw), Ok(flags), Ok(metric), Ok(mask_raw)) = (
            u32::from_str_radix(dest_hex, 16),
            u32::from_str_radix(flags_hex, 16),
            metric_str.parse::<u32>(),
            u32::from_str_radix(mask_hex, 16),
        ) else {
            continue;
        };
        if (flags & RTF_UP) == 0 {
            continue;
        }
        let dest = Ipv4Addr::from(dest_raw.to_ne_bytes());
        let mask = Ipv4Addr::from(mask_raw.to_ne_bytes());

        let slot = if mask == half_mask && dest == lower_dest {
            Some(&mut lower_half)
        } else if mask == half_mask && dest == upper_dest {
            Some(&mut upper_half)
        } else if mask == zero_mask && dest == lower_dest {
            Some(&mut default_route)
        } else {
            None
        };
        if let Some(slot) = slot
            && slot.as_ref().is_none_or(|(best, _)| metric < *best)
        {
            *slot = Some((metric, iface.to_owned()));
        }
    }

    match (lower_half, upper_half, default_route) {
        (Some((_, lower)), Some((_, upper)), _) => {
            if lower == upper {
                RouteSummary {
                    default_interface: Some(lower),
                    split_interfaces: None,
                    routing_mode: "split_default",
                }
            } else {
                RouteSummary {
                    default_interface: Some(lower.clone()),
                    split_interfaces: Some((lower, upper)),
                    routing_mode: "split_default",
                }
            }
        }
        (_, _, Some((_, iface))) => RouteSummary {
            default_interface: Some(iface),
            split_interfaces: None,
            routing_mode: "default",
        },
        _ => RouteSummary {
            default_interface: None,
            split_interfaces: None,
            routing_mode: "none",
        },
    }
}

#[cfg(target_os = "linux")]
fn interface_is_up(iface: &str) -> bool {
    const IFF_UP: u32 = 0x1;
    let Ok(raw) = std::fs::read_to_string(format!("/sys/class/net/{iface}/flags")) else {
        return false;
    };
    let trimmed = raw.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    u32::from_str_radix(hex, 16).is_ok_and(|flags| (flags & IFF_UP) != 0)
}

#[cfg(target_os = "linux")]
fn active_tunnel_interfaces(prefixes: &[String]) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir("/sys/class/net") else {
        return Vec::new();
    };
    let mut found: Vec<String> = entries
        .filter_map(Result::ok)
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|name| {
            prefixes.iter().any(|p| name.starts_with(p.as_str())) && interface_is_up(name)
        })
        .collect();
    found.sort();
    found
}

#[cfg(target_os = "linux")]
fn read_route_summary() -> Result<RouteSummary, String> {
    let contents = std::fs::read_to_string("/proc/net/route")
        .map_err(|error| format!("Could not read /proc/net/route: {error}"))?;
    Ok(parse_proc_net_route(&contents))
}

#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
fn matches_prefix(iface: &str, prefixes: &[String]) -> bool {
    prefixes.iter().any(|p| iface.starts_with(p.as_str()))
}

#[cfg_attr(not(any(target_os = "linux", test)), allow(dead_code))]
fn evaluate(
    cfg: &config::VpnGuard,
    route: &RouteSummary,
    is_up: impl Fn(&str) -> bool,
    active_tunnel_interfaces: Vec<String>,
    provider_proxy_enabled: bool,
) -> NetworkVpnStatus {
    let allowed = if cfg.interface_prefixes.is_empty() {
        "none".to_owned()
    } else {
        cfg.interface_prefixes.join(", ")
    };

    let (protected, reason) = match (&route.split_interfaces, &route.default_interface) {
        (Some((lower, upper)), _) => {
            let mut problems = Vec::new();
            for iface in [lower.as_str(), upper.as_str()] {
                if !matches_prefix(iface, &cfg.interface_prefixes) {
                    problems.push(format!(
                        "default split route uses {iface}, not an allowed VPN interface ({allowed})"
                    ));
                } else if !is_up(iface) {
                    problems.push(format!("VPN interface {iface} is down"));
                }
            }
            if problems.is_empty() {
                (true, None)
            } else {
                (false, Some(problems.join("; ")))
            }
        }
        (None, Some(iface)) => {
            if !matches_prefix(iface, &cfg.interface_prefixes) {
                (
                    false,
                    Some(format!(
                        "Default route uses {iface}, not an allowed VPN interface ({allowed})"
                    )),
                )
            } else if !is_up(iface) {
                (false, Some(format!("VPN interface {iface} is down")))
            } else {
                (true, None)
            }
        }
        (None, None) => (false, Some("No default internet route found".to_owned())),
    };

    NetworkVpnStatus {
        supported: true,
        guard_enabled: cfg.enabled,
        protected,
        default_interface: route.default_interface.clone(),
        routing_mode: route.routing_mode.to_owned(),
        interface_prefixes: cfg.interface_prefixes.clone(),
        active_tunnel_interfaces,
        provider_proxy_enabled,
        reason,
        last_egress: None,
    }
}

fn inspect_local(cfg: &config::VpnGuard, provider_proxy_enabled: bool) -> NetworkVpnStatus {
    #[cfg(target_os = "linux")]
    {
        let tunnels = active_tunnel_interfaces(&cfg.interface_prefixes);
        match read_route_summary() {
            Ok(route) => evaluate(cfg, &route, interface_is_up, tunnels, provider_proxy_enabled),
            Err(reason) => NetworkVpnStatus {
                supported: true,
                guard_enabled: cfg.enabled,
                protected: false,
                default_interface: None,
                routing_mode: "none".to_owned(),
                interface_prefixes: cfg.interface_prefixes.clone(),
                active_tunnel_interfaces: tunnels,
                provider_proxy_enabled,
                reason: Some(reason),
                last_egress: None,
            },
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        NetworkVpnStatus {
            supported: false,
            guard_enabled: cfg.enabled,
            protected: false,
            default_interface: None,
            routing_mode: "none".to_owned(),
            interface_prefixes: cfg.interface_prefixes.clone(),
            active_tunnel_interfaces: Vec::new(),
            provider_proxy_enabled,
            reason: Some("VPN tunnel interface inspection is only supported on Linux".to_owned()),
            last_egress: None,
        }
    }
}

/// Shared live VPN guard state used by `/healthz`, NNTP pre-dial checks, and admin API.
pub struct VpnGuardState {
    cfg: RwLock<config::VpnGuard>,
    last_egress: tokio::sync::Mutex<Option<NetworkEgressInfo>>,
}

impl VpnGuardState {
    #[must_use]
    pub fn new(cfg: config::VpnGuard) -> Self {
        Self {
            cfg: RwLock::new(cfg),
            last_egress: tokio::sync::Mutex::new(None),
        }
    }

    pub fn configure(&self, cfg: config::VpnGuard) {
        *self
            .cfg
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = cfg;
    }

    fn snapshot(&self) -> config::VpnGuard {
        self.cfg
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.snapshot().enabled
    }

    /// Returns `Ok(())` when the guard is disabled or default internet routing uses an
    /// active allowed VPN tunnel interface; otherwise returns the refusal reason.
    pub fn check(&self) -> Result<(), String> {
        let cfg = self.snapshot();
        if !cfg.enabled {
            return Ok(());
        }
        let status = inspect_local(&cfg, false);
        if status.protected {
            Ok(())
        } else {
            let reason = status
                .reason
                .unwrap_or_else(|| "no active VPN tunnel route".to_owned());
            Err(format!("VPN guard blocked provider connection: {reason}"))
        }
    }

    #[must_use]
    pub fn dial_guard(self: &Arc<Self>) -> Arc<infinidysk_nntp::DialGuardFn> {
        let state = Arc::clone(self);
        Arc::new(move || state.check())
    }

    pub async fn status(&self, provider_proxy_enabled: bool) -> NetworkVpnStatus {
        let cfg = self.snapshot();
        let mut status = inspect_local(&cfg, provider_proxy_enabled);
        status.last_egress.clone_from(&*self.last_egress.lock().await);
        status
    }

    /// Performs an on-demand public egress IP lookup, stores the result, and returns
    /// fresh VPN status including the lookup.
    pub async fn check_egress(&self, provider_proxy_enabled: bool) -> NetworkVpnStatus {
        let info = fetch_egress().await;
        *self.last_egress.lock().await = Some(info.clone());
        let cfg = self.snapshot();
        let mut status = inspect_local(&cfg, provider_proxy_enabled);
        status.last_egress = Some(info);
        status
    }
}

#[derive(Deserialize)]
struct IpInfoResponse {
    ip: Option<String>,
    city: Option<String>,
    region: Option<String>,
    country: Option<String>,
    org: Option<String>,
}

#[derive(Deserialize)]
struct IpWhoIsConnection {
    asn: Option<u64>,
    org: Option<String>,
    isp: Option<String>,
}

#[derive(Deserialize)]
struct IpWhoIsResponse {
    success: Option<bool>,
    message: Option<String>,
    ip: Option<String>,
    city: Option<String>,
    region: Option<String>,
    country_code: Option<String>,
    connection: Option<IpWhoIsConnection>,
}

#[derive(Deserialize)]
struct IpifyResponse {
    ip: Option<String>,
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.and_then(|s| {
        let trimmed = s.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_owned())
    })
}

async fn fetch_egress() -> NetworkEgressInfo {
    let checked_at_ms = infinidysk_db::now_ms();
    let client = match reqwest::Client::builder()
        .no_proxy()
        .timeout(EGRESS_TIMEOUT)
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            return NetworkEgressInfo {
                ok: false,
                ip: None,
                city: None,
                region: None,
                country: None,
                org: None,
                source: None,
                error: Some(format!("Could not build HTTP client: {error}")),
                checked_at_ms,
            };
        }
    };

    let mut errors = Vec::new();

    match client.get("https://ipinfo.io/json").send().await {
        Ok(resp) if resp.status().is_success() => match resp.json::<IpInfoResponse>().await {
            Ok(body) if non_empty(body.ip.clone()).is_some() => {
                return NetworkEgressInfo {
                    ok: true,
                    ip: non_empty(body.ip),
                    city: non_empty(body.city),
                    region: non_empty(body.region),
                    country: non_empty(body.country),
                    org: non_empty(body.org),
                    source: Some("ipinfo.io".to_owned()),
                    error: None,
                    checked_at_ms,
                };
            }
            Ok(_) => errors.push("ipinfo.io returned no IP".to_owned()),
            Err(err) => errors.push(format!("ipinfo.io parse error: {err}")),
        },
        Ok(resp) => errors.push(format!("ipinfo.io HTTP {}", resp.status())),
        Err(err) => errors.push(format!("ipinfo.io: {err}")),
    }

    match client.get("https://ipwho.is/").send().await {
        Ok(resp) if resp.status().is_success() => match resp.json::<IpWhoIsResponse>().await {
            Ok(body) if body.success.unwrap_or(false) && non_empty(body.ip.clone()).is_some() => {
                let org = body.connection.and_then(|c| {
                    let name = non_empty(c.org).or_else(|| non_empty(c.isp));
                    match (c.asn, name) {
                        (Some(asn), Some(n)) => Some(format!("AS{asn} {n}")),
                        (Some(asn), None) => Some(format!("AS{asn}")),
                        (None, n) => n,
                    }
                });
                return NetworkEgressInfo {
                    ok: true,
                    ip: non_empty(body.ip),
                    city: non_empty(body.city),
                    region: non_empty(body.region),
                    country: non_empty(body.country_code),
                    org,
                    source: Some("ipwho.is".to_owned()),
                    error: None,
                    checked_at_ms,
                };
            }
            Ok(body) => {
                let msg = non_empty(body.message).unwrap_or_else(|| "lookup failed".to_owned());
                errors.push(format!("ipwho.is: {msg}"));
            }
            Err(err) => errors.push(format!("ipwho.is parse error: {err}")),
        },
        Ok(resp) => errors.push(format!("ipwho.is HTTP {}", resp.status())),
        Err(err) => errors.push(format!("ipwho.is: {err}")),
    }

    match client.get("https://api.ipify.org?format=json").send().await {
        Ok(resp) if resp.status().is_success() => match resp.json::<IpifyResponse>().await {
            Ok(body) if non_empty(body.ip.clone()).is_some() => {
                return NetworkEgressInfo {
                    ok: true,
                    ip: non_empty(body.ip),
                    city: None,
                    region: None,
                    country: None,
                    org: None,
                    source: Some("api.ipify.org".to_owned()),
                    error: None,
                    checked_at_ms,
                };
            }
            Ok(_) => errors.push("api.ipify.org returned no IP".to_owned()),
            Err(err) => errors.push(format!("api.ipify.org parse error: {err}")),
        },
        Ok(resp) => errors.push(format!("api.ipify.org HTTP {}", resp.status())),
        Err(err) => errors.push(format!("api.ipify.org: {err}")),
    }

    NetworkEgressInfo {
        ok: false,
        ip: None,
        city: None,
        region: None,
        country: None,
        org: None,
        source: None,
        error: Some(errors.join("; ")),
        checked_at_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NAS02_ROUTE_TABLE: &str = "\
Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT
tun0\t00000000\t0100640A\t0003\t0\t0\t0\t00000080\t0\t0\t0
eth0\t00000000\t011C1DAC\t0003\t0\t0\t0\t00000000\t0\t0\t0
eth0\t0000000A\t011C1DAC\t0003\t0\t0\t0\t0000FFFF\t0\t0\t0
tun0\t0000640A\t00000000\t0001\t0\t0\t0\t00F0FFFF\t0\t0\t0
eth0\t00004064\t011C1DAC\t0003\t0\t0\t0\t0000C0FF\t0\t0\t0
tun0\t00000080\t0100640A\t0003\t0\t0\t0\t00000080\t0\t0\t0
eth0\t00001DAC\t011C1DAC\t0003\t0\t0\t0\t0000FFFF\t0\t0\t0
eth0\t001C1DAC\t00000000\t0001\t0\t0\t0\t00FCFFFF\t0\t0\t0
eth0\t178B0FBB\t011C1DAC\t0007\t0\t0\t0\tFFFFFFFF\t0\t0\t0
eth0\t0037A8C0\t011C1DAC\t0003\t0\t0\t0\t00FFFFFF\t0\t0\t0
";

    #[test]
    fn parses_openvpn_split_default_route_from_nas02() {
        let summary = parse_proc_net_route(NAS02_ROUTE_TABLE);
        assert_eq!(summary.default_interface.as_deref(), Some("tun0"));
        assert_eq!(summary.routing_mode, "split_default");
        assert!(summary.split_interfaces.is_none());

        let status = evaluate(
            &config::VpnGuard::default(),
            &summary,
            |iface| iface == "tun0",
            vec!["tun0".to_owned()],
            false,
        );
        assert!(status.protected);
        assert!(status.reason.is_none());
    }

    #[test]
    fn eth0_only_default_route_is_unprotected() {
        let table = "\
Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT
eth0\t00000000\t011C1DAC\t0003\t0\t0\t0\t00000000\t0\t0\t0
";
        let summary = parse_proc_net_route(table);
        assert_eq!(summary.default_interface.as_deref(), Some("eth0"));
        assert_eq!(summary.routing_mode, "default");

        let status = evaluate(
            &config::VpnGuard::default(),
            &summary,
            |_| true,
            Vec::new(),
            false,
        );
        assert!(!status.protected);
        assert!(
            status
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("eth0"))
        );
    }

    #[test]
    fn down_tunnel_interface_is_unprotected() {
        let summary = parse_proc_net_route(NAS02_ROUTE_TABLE);
        let status = evaluate(
            &config::VpnGuard::default(),
            &summary,
            |_| false,
            Vec::new(),
            false,
        );
        assert!(!status.protected);
        assert!(
            status
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("tun0") && r.contains("down"))
        );
    }

    #[test]
    fn wg0_default_route_is_protected() {
        let table = "\
Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT
wg0\t00000000\t00000000\t0001\t0\t0\t0\t00000000\t0\t0\t0
";
        let summary = parse_proc_net_route(table);
        assert_eq!(summary.default_interface.as_deref(), Some("wg0"));
        assert_eq!(summary.routing_mode, "default");

        let status = evaluate(
            &config::VpnGuard::default(),
            &summary,
            |iface| iface == "wg0",
            vec!["wg0".to_owned()],
            false,
        );
        assert!(status.protected);
    }

    #[test]
    fn empty_route_table_is_unprotected() {
        let summary = parse_proc_net_route("Iface\tDestination\tGateway\tFlags\n");
        assert_eq!(summary.default_interface, None);
        assert_eq!(summary.routing_mode, "none");

        let status = evaluate(
            &config::VpnGuard::default(),
            &summary,
            |_| true,
            Vec::new(),
            false,
        );
        assert!(!status.protected);
        assert!(
            status
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("No default"))
        );
    }
}
