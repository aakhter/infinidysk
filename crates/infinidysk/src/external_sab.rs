//! Coordinates external SABnzbd instances with active playback and prefetch so streaming
//! and warming do not contend with background downloads on shared Usenet accounts or VPN
//! tunnels.
//!
//! - **Idle**: SABnzbd runs unpaused with its original per-server connection counts.
//! - **Prefetching**: optionally scales matching SABnzbd NNTP server connection counts down
//!   using a write-ahead SQLite snapshot (`external_sab.rebalance_snapshot`) so original
//!   counts are restored after idle or on startup after an unexpected crash.
//! - **Playing**: issues SABnzbd's timed pause (`mode=config&name=set_pause&value=<minutes>`)
//!   refreshed periodically so SABnzbd auto-resumes if this process exits unexpectedly.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::{Duration, Instant};

use infinidysk_db::{Db, now_ms};
use infinidysk_nntp::Client;
use infinidysk_vfs::Vfs;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::config::{ConfigStore, ExternalSab, ExternalSabServer};
use crate::metrics::Metrics;

const POLL_INTERVAL: Duration = Duration::from_secs(1);
const PLEX_CACHE_TTL: Duration = Duration::from_secs(5);
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const THROTTLE_CLEAR_DELAY: Duration = Duration::from_secs(1);
const SNAPSHOT_KEY: &str = "external_sab.rebalance_snapshot";

/// Persisted mapping: `external_sab_server_id -> (sab_nntp_server_name -> original_connections)`.
type RebalanceSnapshot = HashMap<Uuid, HashMap<String, u32>>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = ExternalSabState)]
pub enum CoordinationState {
    #[default]
    Idle,
    Prefetching,
    Playing,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[schema(as = ExternalSabRebalancedServer)]
pub struct RebalancedServer {
    pub server_name: String,
    pub host: String,
    pub original_connections: u32,
    pub active_connections: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, ToSchema)]
#[schema(as = ExternalSabServerStatus)]
pub struct ServerStatus {
    pub id: Uuid,
    pub name: String,
    pub enabled: bool,
    pub paused_by_us: bool,
    pub rebalanced: Vec<RebalancedServer>,
    pub last_error: Option<String>,
    pub last_checked_ms: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, ToSchema)]
#[schema(as = ExternalSabStatus)]
pub struct Status {
    pub enabled: bool,
    pub state: CoordinationState,
    pub active_playback: bool,
    pub active_prefetch: bool,
    pub last_transition_ms: Option<i64>,
    pub next_refresh_ms: Option<i64>,
    pub servers: Vec<ServerStatus>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[schema(as = ExternalSabNntpServer)]
pub struct SabNntpServer {
    pub name: String,
    pub host: String,
    pub connections: u32,
    pub enabled: bool,
    pub priority: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[schema(as = ExternalSabTestResult)]
pub struct TestResult {
    pub version: Option<String>,
    pub servers: Vec<SabNntpServer>,
    pub error: Option<String>,
}

struct Runtime {
    state: CoordinationState,
    paused_by_us: HashSet<Uuid>,
    /// Last known server addresses for resuming/restoring if removed from settings while active.
    known_targets: HashMap<Uuid, ExternalSabServer>,
    snapshot: RebalanceSnapshot,
    active_rebalanced: HashMap<Uuid, Vec<RebalancedServer>>,
    last_errors: HashMap<Uuid, (Option<String>, i64)>,
    last_transition_ms: Option<i64>,
    last_pause_refresh: Option<Instant>,
    last_pause_refresh_ms: Option<i64>,
    demand_since: Option<Instant>,
    idle_since: Option<Instant>,
    prefetch_idle_since: Option<Instant>,
    plex_cache: Option<(Instant, Option<bool>)>,
}

impl Default for Runtime {
    fn default() -> Self {
        Self {
            state: CoordinationState::Idle,
            paused_by_us: HashSet::new(),
            known_targets: HashMap::new(),
            snapshot: HashMap::new(),
            active_rebalanced: HashMap::new(),
            last_errors: HashMap::new(),
            last_transition_ms: None,
            last_pause_refresh: None,
            last_pause_refresh_ms: None,
            demand_since: None,
            idle_since: None,
            prefetch_idle_since: None,
            plex_cache: None,
        }
    }
}

pub struct Service {
    db: Db,
    config: Arc<RwLock<ConfigStore>>,
    client: Arc<Client>,
    vfs: Arc<Vfs>,
    metrics: Arc<Metrics>,
    plex: Arc<crate::plex::Service>,
    prefetch: Arc<infinidysk_prefetch::Queue>,
    http: reqwest::Client,
    status: StdRwLock<Status>,
}

impl Service {
    pub fn new(
        db: Db,
        config: Arc<RwLock<ConfigStore>>,
        client: Arc<Client>,
        vfs: Arc<Vfs>,
        metrics: Arc<Metrics>,
        plex: Arc<crate::plex::Service>,
        prefetch: Arc<infinidysk_prefetch::Queue>,
    ) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(HTTP_TIMEOUT)
            .build()?;
        Ok(Self {
            db,
            config,
            client,
            vfs,
            metrics,
            plex,
            prefetch,
            http,
            status: StdRwLock::new(Status::default()),
        })
    }

    #[must_use]
    pub fn status(&self) -> Status {
        self.status
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn set_status(&self, status: Status) {
        *self
            .status
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = status;
    }

    pub async fn test_server(&self, server: &ExternalSabServer) -> TestResult {
        let base = server.url.trim().trim_end_matches('/');
        let key = &server.api_key.0;
        let version = match fetch_version(&self.http, base, key).await {
            Ok(v) => v,
            Err(error) => {
                return TestResult {
                    version: None,
                    servers: Vec::new(),
                    error: Some(error),
                };
            }
        };
        let (servers, error) = match fetch_servers(&self.http, base, key).await {
            Ok(list) => (list, None),
            Err(err) => (Vec::new(), Some(err)),
        };
        TestResult {
            version: Some(version),
            servers,
            error,
        }
    }

    pub async fn run(self: Arc<Self>, cancel: CancellationToken) {
        let mut rt = Runtime::default();
        // Startup crash recovery: restore any connection counts left reduced before exit.
        let initial_servers = {
            let store = self.config.read().await;
            let servers = store.settings().external_sab.servers.clone();
            drop(store);
            servers
        };
        reconcile_snapshot(&self.db, &self.http, &mut rt, &initial_servers).await;

        let mut tick = tokio::time::interval(POLL_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                () = cancel.cancelled() => {
                    let servers = {
                        let store = self.config.read().await;
                        let out = store.settings().external_sab.servers.clone();
                        drop(store);
                        out
                    };
                    restore_rebalanced(&self.db, &self.http, &mut rt, &servers).await;
                    resume_all_servers(&self.http, &mut rt, &servers).await;
                    let cfg = {
                        let store = self.config.read().await;
                        let out = store.settings().external_sab.clone();
                        drop(store);
                        out
                    };
                    self.publish_status(&cfg, &rt, false, false);
                    return;
                }
                _ = tick.tick() => {}
            }

            let (cfg, plex_servers, provider_hosts) = {
                let store = self.config.read().await;
                let s = store.settings();
                let hosts: HashSet<String> = s
                    .providers
                    .iter()
                    .filter(|p| p.enabled)
                    .map(|p| p.hostname.trim().to_ascii_lowercase())
                    .collect();
                let out = (s.external_sab.clone(), s.plex.servers.clone(), hosts);
                drop(store);
                out
            };

            if !cfg.enabled {
                if !rt.paused_by_us.is_empty()
                    || !rt.snapshot.is_empty()
                    || rt.state != CoordinationState::Idle
                {
                    restore_rebalanced(&self.db, &self.http, &mut rt, &cfg.servers).await;
                    resume_all_servers(&self.http, &mut rt, &cfg.servers).await;
                    rt.state = CoordinationState::Idle;
                    rt.last_transition_ms = Some(now_ms());
                    rt.last_pause_refresh = None;
                    rt.last_pause_refresh_ms = None;
                    rt.demand_since = None;
                    rt.idle_since = None;
                    rt.prefetch_idle_since = None;
                }
                self.publish_status(&cfg, &rt, false, false);
                continue;
            }

            let active_playback = self.playback_demand(&cfg, &plex_servers, &mut rt).await;
            let active_prefetch = if cfg.rebalance_on_prefetch {
                self.prefetch_demand().await
            } else {
                false
            };
            step_state(
                &self.db,
                &self.http,
                &self.client,
                &cfg,
                &provider_hosts,
                &mut rt,
                active_playback,
                active_prefetch,
                &cancel,
            )
            .await;
            self.publish_status(&cfg, &rt, active_playback, active_prefetch);
        }
    }

    async fn playback_demand(
        &self,
        cfg: &ExternalSab,
        plex_servers: &[infinidysk_plex::Server],
        rt: &mut Runtime,
    ) -> bool {
        let open = self.vfs.sessions().open();
        if open.is_empty() {
            return false;
        }
        if cfg.skip_when_cached {
            let fetch_bps = self.metrics.live().fetch_bps();
            let any_uncached = open.iter().any(|s| s.served() > s.native_cache_bytes());
            if fetch_bps == 0 && !any_uncached {
                return false;
            }
        }
        if cfg.verify_plex_sessions {
            let enabled_plex: Vec<_> = plex_servers.iter().filter(|s| s.enabled).collect();
            if !enabled_plex.is_empty() {
                let now = Instant::now();
                let verified = match rt.plex_cache {
                    Some((at, result)) if now.duration_since(at) < PLEX_CACHE_TTL => result,
                    _ => {
                        let result = check_plex_sessions(&self.plex.client, &enabled_plex).await;
                        rt.plex_cache = Some((now, result));
                        result
                    }
                };
                if let Some(has_session) = verified {
                    return has_session;
                }
            }
        }
        true
    }

    async fn prefetch_demand(&self) -> bool {
        let st = self.prefetch.status().await;
        let now = now_ms();
        !st.paused
            && !st.waiting_for_playback
            && !st.wire_blocked
            && (st.recent_wire_bytes_per_second.is_some_and(|r| r > 0.0)
                || st
                    .jobs
                    .iter()
                    .any(|j| j.state == infinidysk_prefetch::State::Queued && j.next_attempt <= now))
    }

    fn publish_status(
        &self,
        cfg: &ExternalSab,
        rt: &Runtime,
        active_playback: bool,
        active_prefetch: bool,
    ) {
        let next_refresh_ms =
            if rt.state == CoordinationState::Playing && !rt.paused_by_us.is_empty() {
                rt.last_pause_refresh_ms
                    .map(|ts| ts + i64::from(cfg.pause_refresh_minutes) * 60_000)
            } else {
                None
            };
        let servers = cfg
            .servers
            .iter()
            .map(|s| {
                let (last_error, last_checked_ms) = rt
                    .last_errors
                    .get(&s.id)
                    .map_or((None, None), |(e, ts)| (e.clone(), Some(*ts)));
                ServerStatus {
                    id: s.id,
                    name: s.name.clone(),
                    enabled: s.enabled,
                    paused_by_us: rt.paused_by_us.contains(&s.id),
                    rebalanced: rt.active_rebalanced.get(&s.id).cloned().unwrap_or_default(),
                    last_error,
                    last_checked_ms,
                }
            })
            .collect();
        self.set_status(Status {
            enabled: cfg.enabled,
            state: rt.state,
            active_playback,
            active_prefetch,
            last_transition_ms: rt.last_transition_ms,
            next_refresh_ms,
            servers,
        });
    }
}

async fn load_snapshot(db: &Db) -> RebalanceSnapshot {
    let entries = match db.config().await {
        Ok(list) => list,
        Err(err) => {
            warn!(reason = %err, "failed to read external SAB rebalance snapshot");
            return HashMap::new();
        }
    };
    entries
        .into_iter()
        .find(|(k, _)| k == SNAPSHOT_KEY)
        .and_then(|(_, raw)| match serde_json::from_str(&raw) {
            Ok(snap) => Some(snap),
            Err(err) => {
                warn!(reason = %err, "failed to parse external SAB rebalance snapshot");
                None
            }
        })
        .unwrap_or_default()
}

async fn save_snapshot(db: &Db, snapshot: &RebalanceSnapshot) -> Result<(), String> {
    if snapshot.is_empty() {
        db.write_config(&[], &[SNAPSHOT_KEY])
            .await
            .map_err(|e| format!("failed to clear snapshot: {e}"))
    } else {
        let json = serde_json::to_string(snapshot)
            .map_err(|e| format!("failed to encode snapshot: {e}"))?;
        db.write_config(&[(SNAPSHOT_KEY, &json)], &[])
            .await
            .map_err(|e| format!("failed to save snapshot: {e}"))
    }
}

async fn reconcile_snapshot(
    db: &Db,
    http: &reqwest::Client,
    rt: &mut Runtime,
    current: &[ExternalSabServer],
) {
    let saved = load_snapshot(db).await;
    if saved.is_empty() {
        return;
    }
    info!(
        servers = saved.len(),
        "recovering external SABnzbd connection counts from previous run"
    );
    rt.snapshot = saved;
    restore_rebalanced(db, http, rt, current).await;
}

#[allow(clippy::too_many_arguments)]
async fn step_state(
    db: &Db,
    http: &reqwest::Client,
    client: &Client,
    cfg: &ExternalSab,
    provider_hosts: &HashSet<String>,
    rt: &mut Runtime,
    active_playback: bool,
    active_prefetch: bool,
    cancel: &CancellationToken,
) {
    let now = Instant::now();
    match rt.state {
        CoordinationState::Idle => {
            rt.idle_since = None;
            rt.prefetch_idle_since = None;
            if active_playback {
                let since = *rt.demand_since.get_or_insert(now);
                if now.duration_since(since)
                    >= Duration::from_secs(u64::from(cfg.start_debounce_seconds))
                {
                    enter_playing(http, client, cfg, rt, cancel).await;
                }
            } else {
                rt.demand_since = None;
                if cfg.rebalance_on_prefetch && active_prefetch {
                    enter_prefetching(db, http, client, cfg, provider_hosts, rt, cancel).await;
                }
            }
        }
        CoordinationState::Prefetching => {
            rt.idle_since = None;
            if active_playback {
                rt.prefetch_idle_since = None;
                let since = *rt.demand_since.get_or_insert(now);
                if now.duration_since(since)
                    >= Duration::from_secs(u64::from(cfg.start_debounce_seconds))
                {
                    enter_playing(http, client, cfg, rt, cancel).await;
                }
            } else {
                rt.demand_since = None;
                if !cfg.rebalance_on_prefetch {
                    restore_rebalanced(db, http, rt, &cfg.servers).await;
                    rt.state = CoordinationState::Idle;
                    rt.last_transition_ms = Some(now_ms());
                    rt.prefetch_idle_since = None;
                } else if active_prefetch {
                    rt.prefetch_idle_since = None;
                } else {
                    let since = *rt.prefetch_idle_since.get_or_insert(now);
                    if now.duration_since(since)
                        >= Duration::from_secs(u64::from(cfg.prefetch_debounce_seconds))
                    {
                        restore_rebalanced(db, http, rt, &cfg.servers).await;
                        rt.state = CoordinationState::Idle;
                        rt.last_transition_ms = Some(now_ms());
                        rt.prefetch_idle_since = None;
                    }
                }
            }
        }
        CoordinationState::Playing => {
            rt.demand_since = None;
            rt.prefetch_idle_since = None;
            if active_playback {
                rt.idle_since = None;
                let refresh_every = Duration::from_secs(u64::from(cfg.pause_refresh_minutes) * 60);
                if rt
                    .last_pause_refresh
                    .is_some_and(|at| now.duration_since(at) >= refresh_every)
                {
                    refresh_pauses(http, cfg, rt).await;
                }
            } else {
                let since = *rt.idle_since.get_or_insert(now);
                if now.duration_since(since)
                    >= Duration::from_secs(u64::from(cfg.stop_debounce_seconds))
                {
                    // Restore original connection counts BEFORE resuming SABnzbd so it
                    // resumes with full capacity immediately.
                    restore_rebalanced(db, http, rt, &cfg.servers).await;
                    resume_all_servers(http, rt, &cfg.servers).await;
                    rt.state = CoordinationState::Idle;
                    rt.last_transition_ms = Some(now_ms());
                    rt.last_pause_refresh = None;
                    rt.last_pause_refresh_ms = None;
                    rt.idle_since = None;
                }
            }
        }
    }
}

async fn enter_prefetching(
    db: &Db,
    http: &reqwest::Client,
    client: &Client,
    cfg: &ExternalSab,
    provider_hosts: &HashSet<String>,
    rt: &mut Runtime,
    cancel: &CancellationToken,
) {
    let mut scaled_any = false;
    for server in cfg
        .servers
        .iter()
        .filter(|s| s.enabled && s.prefetch_connection_percent < 100)
    {
        let base = server.url.trim().trim_end_matches('/');
        let key = &server.api_key.0;
        let checked = now_ms();
        let nntp_servers = match fetch_servers(http, base, key).await {
            Ok(list) => list,
            Err(err) => {
                warn!(server = %server.name, reason = %err, "could not list external SABnzbd servers for prefetch rebalance");
                rt.last_errors.insert(server.id, (Some(err), checked));
                continue;
            }
        };

        let mut planned: Vec<(SabNntpServer, u32)> = Vec::new();
        for nntp in nntp_servers {
            if !nntp.enabled || nntp.connections == 0 {
                continue;
            }
            if !provider_hosts.contains(&nntp.host.trim().to_ascii_lowercase()) {
                continue;
            }
            let orig = rt
                .snapshot
                .get(&server.id)
                .and_then(|m| m.get(&nntp.name).copied())
                .unwrap_or(nntp.connections);
            let target = ((orig.saturating_mul(u32::from(server.prefetch_connection_percent)))
                / 100)
                .max(server.prefetch_min_connections)
                .min(orig);
            if target < orig {
                planned.push((
                    SabNntpServer {
                        connections: orig,
                        ..nntp
                    },
                    target,
                ));
            }
        }
        if planned.is_empty() {
            rt.last_errors.insert(server.id, (None, checked));
            continue;
        }

        // Write-ahead: persist original connection counts BEFORE mutating SABnzbd.
        {
            let entry = rt.snapshot.entry(server.id).or_default();
            for (nntp, _) in &planned {
                entry.entry(nntp.name.clone()).or_insert(nntp.connections);
            }
        }
        if let Err(err) = save_snapshot(db, &rt.snapshot).await {
            warn!(server = %server.name, reason = %err, "aborting prefetch rebalance because snapshot could not be persisted");
            rt.last_errors.insert(server.id, (Some(err), checked));
            continue;
        }
        rt.known_targets.insert(server.id, server.clone());

        let mut rebalanced = Vec::new();
        let mut last_err = None;
        for (nntp, target) in planned {
            match set_server_connections(http, base, key, &nntp.name, target).await {
                Ok(()) => {
                    info!(
                        sab = %server.name,
                        nntp = %nntp.host,
                        from = nntp.connections,
                        to = target,
                        "scaled external SABnzbd connections for prefetch"
                    );
                    rebalanced.push(RebalancedServer {
                        server_name: nntp.name,
                        host: nntp.host,
                        original_connections: nntp.connections,
                        active_connections: target,
                    });
                    scaled_any = true;
                }
                Err(err) => {
                    warn!(sab = %server.name, nntp = %nntp.host, reason = %err, "failed to scale external SABnzbd connections");
                    last_err = Some(err);
                }
            }
        }
        if !rebalanced.is_empty() {
            rt.active_rebalanced.insert(server.id, rebalanced);
        }
        rt.last_errors.insert(server.id, (last_err, checked));
    }
    if scaled_any {
        tokio::select! {
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(THROTTLE_CLEAR_DELAY) => {}
        }
        client.clear_limit_throttles();
    }
    rt.state = CoordinationState::Prefetching;
    rt.last_transition_ms = Some(now_ms());
    rt.prefetch_idle_since = None;
}

async fn restore_rebalanced(
    db: &Db,
    http: &reqwest::Client,
    rt: &mut Runtime,
    current: &[ExternalSabServer],
) {
    if rt.snapshot.is_empty() {
        rt.active_rebalanced.clear();
        return;
    }
    let server_ids: Vec<Uuid> = rt.snapshot.keys().copied().collect();
    for id in server_ids {
        let Some(target) = current
            .iter()
            .find(|s| s.id == id)
            .cloned()
            .or_else(|| rt.known_targets.get(&id).cloned())
        else {
            warn!(server_id = %id, "cannot restore external SABnzbd connections: server no longer configured");
            rt.snapshot.remove(&id);
            rt.active_rebalanced.remove(&id);
            continue;
        };
        let Some(entries) = rt.snapshot.get(&id).cloned() else {
            continue;
        };
        let base = target.url.trim().trim_end_matches('/');
        let key = &target.api_key.0;
        let checked = now_ms();
        let mut remaining = entries.clone();
        let mut last_err = None;
        for (nntp_name, orig_conns) in entries {
            match set_server_connections(http, base, key, &nntp_name, orig_conns).await {
                Ok(()) => {
                    info!(
                        sab = %target.name,
                        nntp = %nntp_name,
                        connections = orig_conns,
                        "restored external SABnzbd connections"
                    );
                    remaining.remove(&nntp_name);
                }
                Err(err) => {
                    warn!(sab = %target.name, nntp = %nntp_name, reason = %err, "failed to restore external SABnzbd connections");
                    last_err = Some(err);
                }
            }
        }
        if remaining.is_empty() {
            rt.snapshot.remove(&id);
            rt.active_rebalanced.remove(&id);
        } else {
            rt.snapshot.insert(id, remaining);
        }
        rt.last_errors.insert(id, (last_err, checked));
    }
    if let Err(err) = save_snapshot(db, &rt.snapshot).await {
        warn!(reason = %err, "failed to update external SAB rebalance snapshot after restore");
    }
}

async fn enter_playing(
    http: &reqwest::Client,
    client: &Client,
    cfg: &ExternalSab,
    rt: &mut Runtime,
    cancel: &CancellationToken,
) {
    let mut paused_any = false;
    for server in cfg
        .servers
        .iter()
        .filter(|s| s.enabled && s.pause_on_playback)
    {
        let base = server.url.trim().trim_end_matches('/');
        let key = &server.api_key.0;
        let checked = now_ms();
        if !rt.paused_by_us.contains(&server.id) {
            match is_paused(http, base, key).await {
                Ok(true) => {
                    debug!(
                        server = %server.name,
                        "external SABnzbd is already paused manually; skipping auto-pause"
                    );
                    rt.last_errors.insert(server.id, (None, checked));
                    continue;
                }
                Ok(false) => {}
                Err(err) => {
                    warn!(server = %server.name, reason = %err, "could not query external SABnzbd pause state");
                    rt.last_errors.insert(server.id, (Some(err), checked));
                    continue;
                }
            }
        }
        match set_timed_pause(http, base, key, cfg.pause_duration_minutes).await {
            Ok(()) => {
                info!(
                    server = %server.name,
                    minutes = cfg.pause_duration_minutes,
                    "paused external SABnzbd for playback"
                );
                rt.paused_by_us.insert(server.id);
                rt.known_targets.insert(server.id, server.clone());
                rt.last_errors.insert(server.id, (None, checked));
                paused_any = true;
            }
            Err(err) => {
                warn!(server = %server.name, reason = %err, "failed to pause external SABnzbd");
                rt.last_errors.insert(server.id, (Some(err), checked));
            }
        }
    }
    if paused_any {
        tokio::select! {
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(THROTTLE_CLEAR_DELAY) => {}
        }
        client.clear_limit_throttles();
    }
    rt.state = CoordinationState::Playing;
    let ts = now_ms();
    rt.last_transition_ms = Some(ts);
    rt.last_pause_refresh = Some(Instant::now());
    rt.last_pause_refresh_ms = Some(ts);
    rt.demand_since = None;
}

async fn refresh_pauses(http: &reqwest::Client, cfg: &ExternalSab, rt: &mut Runtime) {
    let ids: Vec<Uuid> = rt.paused_by_us.iter().copied().collect();
    for id in ids {
        let Some(server) = cfg
            .servers
            .iter()
            .find(|s| s.id == id && s.enabled && s.pause_on_playback)
            .cloned()
            .or_else(|| rt.known_targets.get(&id).cloned())
        else {
            continue;
        };
        let base = server.url.trim().trim_end_matches('/');
        let checked = now_ms();
        match set_timed_pause(http, base, &server.api_key.0, cfg.pause_duration_minutes).await {
            Ok(()) => {
                debug!(
                    server = %server.name,
                    minutes = cfg.pause_duration_minutes,
                    "refreshed external SABnzbd timed pause"
                );
                rt.last_errors.insert(id, (None, checked));
            }
            Err(err) => {
                warn!(server = %server.name, reason = %err, "failed to refresh external SABnzbd pause");
                rt.last_errors.insert(id, (Some(err), checked));
            }
        }
    }
    rt.last_pause_refresh = Some(Instant::now());
    rt.last_pause_refresh_ms = Some(now_ms());
}

async fn resume_all_servers(
    http: &reqwest::Client,
    rt: &mut Runtime,
    current: &[ExternalSabServer],
) {
    let ids: Vec<Uuid> = rt.paused_by_us.drain().collect();
    for id in ids {
        let target = current
            .iter()
            .find(|s| s.id == id)
            .cloned()
            .or_else(|| rt.known_targets.get(&id).cloned());
        if !rt.snapshot.contains_key(&id) {
            rt.known_targets.remove(&id);
        }
        let Some(server) = target else {
            continue;
        };
        let base = server.url.trim().trim_end_matches('/');
        let checked = now_ms();
        match resume(http, base, &server.api_key.0).await {
            Ok(()) => {
                info!(server = %server.name, "resumed external SABnzbd after playback");
                rt.last_errors.insert(id, (None, checked));
            }
            Err(err) => {
                warn!(server = %server.name, reason = %err, "failed to resume external SABnzbd");
                rt.last_errors.insert(id, (Some(err), checked));
            }
        }
    }
}

/// Checks Plex `/status/sessions` on each enabled server. Returns `None` if every server
/// errored (caller should fall back to VFS demand).
async fn check_plex_sessions(
    client: &infinidysk_plex::Client,
    servers: &[&infinidysk_plex::Server],
) -> Option<bool> {
    let mut responded = false;
    for server in servers {
        match client.sessions(server).await {
            Ok(sessions) => {
                responded = true;
                if sessions
                    .iter()
                    .any(|s| matches!(s.state.as_str(), "playing" | "paused"))
                {
                    return Some(true);
                }
            }
            Err(err) => {
                debug!(
                    server = %server.name,
                    reason = %err,
                    "external SAB Plex session verification failed"
                );
            }
        }
    }
    responded.then_some(false)
}

async fn sab_get_json(
    http: &reqwest::Client,
    base_url: &str,
    params: &[(&str, String)],
) -> Result<Value, String> {
    let resp = http
        .get(format!("{base_url}/api"))
        .query(params)
        .send()
        .await
        .map_err(|e| format!("request failed: {}", e.without_url()))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("HTTP {status}"));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| format!("invalid JSON response: {}", e.without_url()))?;
    if let Some(false) = body.get("status").and_then(Value::as_bool) {
        let msg = body
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("SABnzbd rejected request");
        return Err(msg.to_owned());
    }
    Ok(body)
}

async fn fetch_version(http: &reqwest::Client, base_url: &str, api_key: &str) -> Result<String, String> {
    let body = sab_get_json(
        http,
        base_url,
        &[
            ("mode", "version".to_owned()),
            ("output", "json".to_owned()),
            ("apikey", api_key.to_owned()),
        ],
    )
    .await?;
    body.get("version")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| "missing version field".to_owned())
}

async fn fetch_servers(
    http: &reqwest::Client,
    base_url: &str,
    api_key: &str,
) -> Result<Vec<SabNntpServer>, String> {
    let body = sab_get_json(
        http,
        base_url,
        &[
            ("mode", "get_config".to_owned()),
            ("section", "servers".to_owned()),
            ("output", "json".to_owned()),
            ("apikey", api_key.to_owned()),
        ],
    )
    .await?;
    let list = body
        .pointer("/config/servers")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing config.servers array".to_owned())?;
    let mut out = Vec::with_capacity(list.len());
    for entry in list {
        let Some(name) = entry.get("name").and_then(Value::as_str) else {
            continue;
        };
        let host = entry
            .get("host")
            .and_then(Value::as_str)
            .unwrap_or(name)
            .to_owned();
        let connections = u32::try_from(
            entry
                .get("connections")
                .and_then(Value::as_u64)
                .unwrap_or(0),
        )
        .unwrap_or(u32::MAX);
        let enabled = match entry.get("enable") {
            Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
            Some(Value::Bool(b)) => *b,
            _ => false,
        };
        let priority = i32::try_from(
            entry
                .get("priority")
                .and_then(Value::as_i64)
                .unwrap_or(0),
        )
        .unwrap_or(0);
        out.push(SabNntpServer {
            name: name.to_owned(),
            host,
            connections,
            enabled,
            priority,
        });
    }
    Ok(out)
}

async fn set_server_connections(
    http: &reqwest::Client,
    base_url: &str,
    api_key: &str,
    server_name: &str,
    connections: u32,
) -> Result<(), String> {
    let _ = sab_get_json(
        http,
        base_url,
        &[
            ("mode", "set_config".to_owned()),
            ("section", "servers".to_owned()),
            ("keyword", server_name.to_owned()),
            ("connections", connections.to_string()),
            ("output", "json".to_owned()),
            ("apikey", api_key.to_owned()),
        ],
    )
    .await?;
    Ok(())
}

async fn is_paused(http: &reqwest::Client, base_url: &str, api_key: &str) -> Result<bool, String> {
    let body = sab_get_json(
        http,
        base_url,
        &[
            ("mode", "queue".to_owned()),
            ("limit", "1".to_owned()),
            ("output", "json".to_owned()),
            ("apikey", api_key.to_owned()),
        ],
    )
    .await?;
    body.pointer("/queue/paused")
        .and_then(Value::as_bool)
        .ok_or_else(|| "missing queue.paused field".to_owned())
}

async fn set_timed_pause(
    http: &reqwest::Client,
    base_url: &str,
    api_key: &str,
    minutes: u32,
) -> Result<(), String> {
    let _ = sab_get_json(
        http,
        base_url,
        &[
            ("mode", "config".to_owned()),
            ("name", "set_pause".to_owned()),
            ("value", minutes.to_string()),
            ("output", "json".to_owned()),
            ("apikey", api_key.to_owned()),
        ],
    )
    .await?;
    Ok(())
}

async fn resume(http: &reqwest::Client, base_url: &str, api_key: &str) -> Result<(), String> {
    let _ = sab_get_json(
        http,
        base_url,
        &[
            ("mode", "resume".to_owned()),
            ("output", "json".to_owned()),
            ("apikey", api_key.to_owned()),
        ],
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use axum::Json;
    use axum::Router;
    use axum::extract::{Query, State};
    use axum::routing::get;
    use tokio::net::TcpListener;

    use super::*;

    #[derive(Clone)]
    struct MockSab {
        state: Arc<Mutex<MockState>>,
    }

    struct MockState {
        paused: bool,
        calls: Vec<String>,
        pause_values: Vec<String>,
        conns: HashMap<String, u32>,
    }

    #[allow(clippy::significant_drop_tightening)]
    async fn mock_api(
        State(mock): State<MockSab>,
        Query(q): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        let mode = q.get("mode").map_or("", String::as_str);
        let resp = {
            let mut st = mock.state.lock().unwrap();
            st.calls.push(mode.to_owned());
            match mode {
                "version" => serde_json::json!({ "version": "5.1.3" }),
                "queue" => serde_json::json!({ "queue": { "paused": st.paused } }),
                "config" if q.get("name").map(String::as_str) == Some("set_pause") => {
                    st.paused = true;
                    if let Some(v) = q.get("value") {
                        st.pause_values.push(v.clone());
                    }
                    serde_json::json!({ "status": true })
                }
                "resume" => {
                    st.paused = false;
                    serde_json::json!({ "status": true })
                }
                "set_config" if q.get("section").map(String::as_str) == Some("servers") => {
                    if let (Some(name), Some(val)) = (
                        q.get("keyword"),
                        q.get("connections").and_then(|v| v.parse::<u32>().ok()),
                    ) {
                        st.conns.insert(name.clone(), val);
                    }
                    serde_json::json!({ "status": true })
                }
                "get_config" if q.get("section").map(String::as_str) == Some("servers") => {
                    let eweka = *st.conns.get("news.eweka.nl").unwrap_or(&25);
                    let astra = *st.conns.get("ssl-us.astraweb.com").unwrap_or(&30);
                    serde_json::json!({
                        "config": {
                            "servers": [
                                { "name": "news.eweka.nl", "host": "news.eweka.nl", "connections": eweka, "enable": 1, "priority": 0 },
                                { "name": "ssl-us.astraweb.com", "host": "ssl-us.astraweb.com", "connections": astra, "enable": 1, "priority": 0 },
                                { "name": "disabled.example", "host": "disabled.example", "connections": 8, "enable": 0, "priority": 5 }
                            ]
                        }
                    })
                }
                _ => serde_json::json!({ "status": false, "error": "unsupported" }),
            }
        };
        Json(resp)
    }

    async fn start_mock(paused: bool, eweka: u32, astra: u32) -> (String, MockSab) {
        let mut conns = HashMap::new();
        conns.insert("news.eweka.nl".to_owned(), eweka);
        conns.insert("ssl-us.astraweb.com".to_owned(), astra);
        let mock = MockSab {
            state: Arc::new(Mutex::new(MockState {
                paused,
                calls: Vec::new(),
                pause_values: Vec::new(),
                conns,
            })),
        };
        let app = Router::new()
            .route("/api", get(mock_api))
            .with_state(mock.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), mock)
    }

    async fn temp_db() -> Db {
        let dir = std::env::temp_dir().join(format!("infinidysk-extsab-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        Db::connect(&format!("sqlite://{}?mode=rwc", dir.join("db.sqlite").display()))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn sab_client_version_servers_pause_and_resume() {
        let (url, mock) = start_mock(false, 25, 30).await;
        let http = reqwest::Client::builder().no_proxy().build().unwrap();

        assert_eq!(fetch_version(&http, &url, "k").await.unwrap(), "5.1.3");
        let servers = fetch_servers(&http, &url, "k").await.unwrap();
        assert_eq!(servers.len(), 3);
        assert!(servers[0].enabled);
        assert!(!servers[2].enabled);
        assert_eq!(servers[0].connections, 25);

        assert!(!is_paused(&http, &url, "k").await.unwrap());
        set_timed_pause(&http, &url, "k", 30).await.unwrap();
        assert!(is_paused(&http, &url, "k").await.unwrap());
        resume(&http, &url, "k").await.unwrap();
        assert!(!is_paused(&http, &url, "k").await.unwrap());

        let pause_values = mock.state.lock().unwrap().pause_values.clone();
        assert_eq!(pause_values, vec!["30"]);
    }

    #[tokio::test]
    async fn skips_manually_paused_server() {
        let (url, mock) = start_mock(true, 25, 30).await;
        let http = reqwest::Client::builder().no_proxy().build().unwrap();

        assert!(is_paused(&http, &url, "k").await.unwrap());
        let pause_values = mock.state.lock().unwrap().pause_values.clone();
        assert_eq!(pause_values, Vec::<String>::new());
    }

    #[tokio::test]
    async fn dual_sab_respects_manual_pause_refreshes_and_resumes_only_ours() {
        let db = temp_db().await;
        let (url1, mock1) = start_mock(false, 25, 8).await;
        let (url2, mock2) = start_mock(true, 25, 30).await; // already manually paused
        let id1 = Uuid::now_v7();
        let id2 = Uuid::now_v7();
        let cfg = ExternalSab {
            enabled: true,
            pause_duration_minutes: 30,
            pause_refresh_minutes: 25,
            start_debounce_seconds: 0,
            stop_debounce_seconds: 0,
            verify_plex_sessions: false,
            skip_when_cached: false,
            rebalance_on_prefetch: false,
            prefetch_debounce_seconds: 120,
            servers: vec![
                ExternalSabServer {
                    id: id1,
                    name: "NAS01".to_owned(),
                    url: url1,
                    api_key: crate::config::Secret("k1".to_owned()),
                    enabled: true,
                    pause_on_playback: true,
                    prefetch_connection_percent: 60,
                    prefetch_min_connections: 2,
                },
                ExternalSabServer {
                    id: id2,
                    name: "NAS02".to_owned(),
                    url: url2,
                    api_key: crate::config::Secret("k2".to_owned()),
                    enabled: true,
                    pause_on_playback: true,
                    prefetch_connection_percent: 60,
                    prefetch_min_connections: 2,
                },
            ],
        };
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = Client::new(Vec::new());
        let hosts = HashSet::new();
        let mut rt = Runtime::default();
        let cancel = CancellationToken::new();

        // Idle -> Playing
        step_state(&db, &http, &client, &cfg, &hosts, &mut rt, true, false, &cancel).await;
        assert_eq!(rt.state, CoordinationState::Playing);
        assert!(rt.paused_by_us.contains(&id1));
        assert!(!rt.paused_by_us.contains(&id2));
        {
            let st1 = mock1.state.lock().unwrap();
            assert!(st1.paused);
            assert_eq!(st1.pause_values, vec!["30"]);
        }
        assert_eq!(
            mock2.state.lock().unwrap().pause_values,
            Vec::<String>::new()
        );

        // Refresh only touches paused_by_us (NAS01)
        refresh_pauses(&http, &cfg, &mut rt).await;
        assert_eq!(mock1.state.lock().unwrap().pause_values, vec!["30", "30"]);
        assert_eq!(
            mock2.state.lock().unwrap().pause_values,
            Vec::<String>::new()
        );

        // Playing -> Idle resumes NAS01 and leaves manually paused NAS02 paused
        step_state(&db, &http, &client, &cfg, &hosts, &mut rt, false, false, &cancel).await;
        assert_eq!(rt.state, CoordinationState::Idle);
        assert!(!mock1.state.lock().unwrap().paused);
        assert!(mock2.state.lock().unwrap().paused);
    }

    #[tokio::test]
    async fn three_state_rebalance_snapshot_and_restore_before_resume() {
        let db = temp_db().await;
        let (url1, mock1) = start_mock(false, 25, 8).await;
        let (url2, mock2) = start_mock(false, 25, 30).await;
        let id1 = Uuid::now_v7();
        let id2 = Uuid::now_v7();
        let cfg = ExternalSab {
            enabled: true,
            pause_duration_minutes: 30,
            pause_refresh_minutes: 25,
            start_debounce_seconds: 0,
            stop_debounce_seconds: 0,
            verify_plex_sessions: false,
            skip_when_cached: false,
            rebalance_on_prefetch: true,
            prefetch_debounce_seconds: 120,
            servers: vec![
                ExternalSabServer {
                    id: id1,
                    name: "NAS01".to_owned(),
                    url: url1,
                    api_key: crate::config::Secret("k1".to_owned()),
                    enabled: true,
                    pause_on_playback: true,
                    prefetch_connection_percent: 60,
                    prefetch_min_connections: 2,
                },
                ExternalSabServer {
                    id: id2,
                    name: "NAS02".to_owned(),
                    url: url2,
                    api_key: crate::config::Secret("k2".to_owned()),
                    enabled: true,
                    pause_on_playback: true,
                    prefetch_connection_percent: 60,
                    prefetch_min_connections: 2,
                },
            ],
        };
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = Client::new(Vec::new());
        // Only news.eweka.nl is configured in InfiniDysk; ssl-us.astraweb.com must stay untouched.
        let hosts: HashSet<String> = ["news.eweka.nl".to_owned()].into_iter().collect();
        let mut rt = Runtime::default();
        let cancel = CancellationToken::new();

        // Idle -> Prefetching
        step_state(&db, &http, &client, &cfg, &hosts, &mut rt, false, true, &cancel).await;
        assert_eq!(rt.state, CoordinationState::Prefetching);
        assert_eq!(
            *mock1.state.lock().unwrap().conns.get("news.eweka.nl").unwrap(),
            15
        );
        assert_eq!(
            *mock2.state.lock().unwrap().conns.get("news.eweka.nl").unwrap(),
            15
        );
        // Non-matching host untouched.
        assert_eq!(
            *mock1
                .state
                .lock()
                .unwrap()
                .conns
                .get("ssl-us.astraweb.com")
                .unwrap(),
            8
        );
        assert_eq!(
            *mock2
                .state
                .lock()
                .unwrap()
                .conns
                .get("ssl-us.astraweb.com")
                .unwrap(),
            30
        );
        // Write-ahead snapshot persisted in SQLite.
        let persisted = load_snapshot(&db).await;
        assert_eq!(persisted[&id1]["news.eweka.nl"], 25);
        assert_eq!(persisted[&id2]["news.eweka.nl"], 25);

        // Prefetching -> Playing (pauses both, keeps snapshot until Idle).
        step_state(&db, &http, &client, &cfg, &hosts, &mut rt, true, true, &cancel).await;
        assert_eq!(rt.state, CoordinationState::Playing);
        assert!(mock1.state.lock().unwrap().paused);
        assert!(mock2.state.lock().unwrap().paused);

        // Playing -> Idle restores counts BEFORE resuming both SABs.
        step_state(&db, &http, &client, &cfg, &hosts, &mut rt, false, false, &cancel).await;
        assert_eq!(rt.state, CoordinationState::Idle);
        {
            let st1 = mock1.state.lock().unwrap();
            let paused = st1.paused;
            let eweka = *st1.conns.get("news.eweka.nl").unwrap();
            let last_set = st1.calls.iter().rposition(|c| c == "set_config").unwrap();
            let last_resume = st1.calls.iter().rposition(|c| c == "resume").unwrap();
            drop(st1);
            assert!(!paused);
            assert_eq!(eweka, 25);
            assert!(last_set < last_resume, "must restore connections before resume");
        }
        assert!(load_snapshot(&db).await.is_empty());
    }

    #[tokio::test]
    async fn startup_reconcile_restores_persisted_snapshot() {
        let db = temp_db().await;
        let (url1, mock1) = start_mock(false, 15, 8).await;
        let id1 = Uuid::now_v7();
        let servers = vec![ExternalSabServer {
            id: id1,
            name: "NAS01".to_owned(),
            url: url1,
            api_key: crate::config::Secret("k1".to_owned()),
            enabled: true,
            pause_on_playback: true,
            prefetch_connection_percent: 60,
            prefetch_min_connections: 2,
        }];
        let mut snap = RebalanceSnapshot::new();
        let mut inner = HashMap::new();
        inner.insert("news.eweka.nl".to_owned(), 25);
        snap.insert(id1, inner);
        save_snapshot(&db, &snap).await.unwrap();

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let mut rt = Runtime::default();
        reconcile_snapshot(&db, &http, &mut rt, &servers).await;

        assert_eq!(
            *mock1.state.lock().unwrap().conns.get("news.eweka.nl").unwrap(),
            25
        );
        assert!(load_snapshot(&db).await.is_empty());
        assert!(rt.snapshot.is_empty());
    }
}
