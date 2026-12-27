//! Coordinates external SABnzbd instances with active playback so streaming does not
//! contend with background downloads on shared Usenet accounts or VPN tunnels.
//!
//! Uses SABnzbd's timed pause (`mode=config&name=set_pause&value=<minutes>`) refreshed
//! periodically so SABnzbd auto-resumes if this process exits unexpectedly.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::{Duration, Instant};

use infinidysk_db::now_ms;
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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = ExternalSabState)]
pub enum CoordinationState {
    #[default]
    Idle,
    Playing,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, ToSchema)]
#[schema(as = ExternalSabServerStatus)]
pub struct ServerStatus {
    pub id: Uuid,
    pub name: String,
    pub enabled: bool,
    pub paused_by_us: bool,
    pub last_error: Option<String>,
    pub last_checked_ms: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, ToSchema)]
#[schema(as = ExternalSabStatus)]
pub struct Status {
    pub enabled: bool,
    pub state: CoordinationState,
    pub active_playback: bool,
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
    /// Last known server addresses for resuming if removed from settings while paused.
    paused_targets: HashMap<Uuid, ExternalSabServer>,
    last_errors: HashMap<Uuid, (Option<String>, i64)>,
    last_transition_ms: Option<i64>,
    last_pause_refresh: Option<Instant>,
    last_pause_refresh_ms: Option<i64>,
    demand_since: Option<Instant>,
    idle_since: Option<Instant>,
    plex_cache: Option<(Instant, Option<bool>)>,
}

impl Default for Runtime {
    fn default() -> Self {
        Self {
            state: CoordinationState::Idle,
            paused_by_us: HashSet::new(),
            paused_targets: HashMap::new(),
            last_errors: HashMap::new(),
            last_transition_ms: None,
            last_pause_refresh: None,
            last_pause_refresh_ms: None,
            demand_since: None,
            idle_since: None,
            plex_cache: None,
        }
    }
}

pub struct Service {
    config: Arc<RwLock<ConfigStore>>,
    client: Arc<Client>,
    vfs: Arc<Vfs>,
    metrics: Arc<Metrics>,
    plex: Arc<crate::plex::Service>,
    http: reqwest::Client,
    status: StdRwLock<Status>,
}

impl Service {
    pub fn new(
        config: Arc<RwLock<ConfigStore>>,
        client: Arc<Client>,
        vfs: Arc<Vfs>,
        metrics: Arc<Metrics>,
        plex: Arc<crate::plex::Service>,
    ) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(HTTP_TIMEOUT)
            .build()?;
        Ok(Self {
            config,
            client,
            vfs,
            metrics,
            plex,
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
        let mut tick = tokio::time::interval(POLL_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                () = cancel.cancelled() => {
                    self.resume_all(&mut rt, &[]).await;
                    let cfg = self.config.read().await.settings().external_sab.clone();
                    self.publish_status(&cfg, &rt, false);
                    return;
                }
                _ = tick.tick() => {}
            }

            let (cfg, plex_servers) = {
                let store = self.config.read().await;
                let out = (
                    store.settings().external_sab.clone(),
                    store.settings().plex.servers.clone(),
                );
                drop(store);
                out
            };

            if !cfg.enabled {
                if !rt.paused_by_us.is_empty() || rt.state != CoordinationState::Idle {
                    self.resume_all(&mut rt, &cfg.servers).await;
                    rt.state = CoordinationState::Idle;
                    rt.last_transition_ms = Some(now_ms());
                    rt.last_pause_refresh = None;
                    rt.last_pause_refresh_ms = None;
                    rt.demand_since = None;
                    rt.idle_since = None;
                }
                self.publish_status(&cfg, &rt, false);
                continue;
            }

            let active = self.playback_demand(&cfg, &plex_servers, &mut rt).await;
            self.step(&cfg, &mut rt, active, &cancel).await;
            self.publish_status(&cfg, &rt, active);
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

    async fn step(
        &self,
        cfg: &ExternalSab,
        rt: &mut Runtime,
        active: bool,
        cancel: &CancellationToken,
    ) {
        step_state(&self.http, &self.client, cfg, rt, active, cancel).await;
    }

    async fn resume_all(&self, rt: &mut Runtime, current: &[ExternalSabServer]) {
        resume_all_servers(&self.http, rt, current).await;
    }

    fn publish_status(&self, cfg: &ExternalSab, rt: &Runtime, active_playback: bool) {
        let next_refresh_ms = if rt.state == CoordinationState::Playing && !rt.paused_by_us.is_empty()
        {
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
                    last_error,
                    last_checked_ms,
                }
            })
            .collect();
        self.set_status(Status {
            enabled: cfg.enabled,
            state: rt.state,
            active_playback,
            last_transition_ms: rt.last_transition_ms,
            next_refresh_ms,
            servers,
        });
    }
}

async fn step_state(
    http: &reqwest::Client,
    client: &Client,
    cfg: &ExternalSab,
    rt: &mut Runtime,
    active: bool,
    cancel: &CancellationToken,
) {
    let now = Instant::now();
    match rt.state {
        CoordinationState::Idle => {
            rt.idle_since = None;
            if active {
                let since = *rt.demand_since.get_or_insert(now);
                if now.duration_since(since)
                    >= Duration::from_secs(u64::from(cfg.start_debounce_seconds))
                {
                    enter_playing(http, client, cfg, rt, cancel).await;
                }
            } else {
                rt.demand_since = None;
            }
        }
        CoordinationState::Playing => {
            rt.demand_since = None;
            if active {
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
                rt.paused_targets.insert(server.id, server.clone());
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
            .or_else(|| rt.paused_targets.get(&id).cloned())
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
            .or_else(|| rt.paused_targets.remove(&id));
        rt.paused_targets.remove(&id);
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
        .map_err(|e| format!("request failed: {e}"))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("HTTP {status}"));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| format!("invalid JSON response: {e}"))?;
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

    use axum::Router;
    use axum::extract::{Query, State};
    use axum::routing::get;
    use axum::Json;
    use tokio::net::TcpListener;

    use super::*;

    #[derive(Clone, Default)]
    struct MockSab {
        state: Arc<Mutex<MockState>>,
    }

    #[derive(Default)]
    struct MockState {
        paused: bool,
        calls: Vec<String>,
        pause_values: Vec<String>,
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
                "get_config" if q.get("section").map(String::as_str) == Some("servers") => {
                    serde_json::json!({
                        "config": {
                            "servers": [
                                { "name": "news.eweka.nl", "host": "news.eweka.nl", "connections": 25, "enable": 1, "priority": 0 },
                                { "name": "ssl-us.astraweb.com", "host": "ssl-us.astraweb.com", "connections": 30, "enable": 1, "priority": 0 },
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

    async fn start_mock(paused: bool) -> (String, MockSab) {
        let mock = MockSab {
            state: Arc::new(Mutex::new(MockState {
                paused,
                ..MockState::default()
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

    #[tokio::test]
    async fn sab_client_version_servers_pause_and_resume() {
        let (url, mock) = start_mock(false).await;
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
        let (url, mock) = start_mock(true).await;
        let http = reqwest::Client::builder().no_proxy().build().unwrap();

        assert!(is_paused(&http, &url, "k").await.unwrap());
        let pause_values = mock.state.lock().unwrap().pause_values.clone();
        assert_eq!(pause_values, Vec::<String>::new());
    }

    #[tokio::test]
    async fn dual_sab_respects_manual_pause_refreshes_and_resumes_only_ours() {
        let (url1, mock1) = start_mock(false).await;
        let (url2, mock2) = start_mock(true).await; // already manually paused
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
            servers: vec![
                ExternalSabServer {
                    id: id1,
                    name: "NAS01".to_owned(),
                    url: url1,
                    api_key: crate::config::Secret("k1".to_owned()),
                    enabled: true,
                    pause_on_playback: true,
                },
                ExternalSabServer {
                    id: id2,
                    name: "NAS02".to_owned(),
                    url: url2,
                    api_key: crate::config::Secret("k2".to_owned()),
                    enabled: true,
                    pause_on_playback: true,
                },
            ],
        };
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = Client::new(Vec::new());
        let mut rt = Runtime::default();
        let cancel = CancellationToken::new();

        // Idle -> Playing
        step_state(&http, &client, &cfg, &mut rt, true, &cancel).await;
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
        step_state(&http, &client, &cfg, &mut rt, false, &cancel).await;
        assert_eq!(rt.state, CoordinationState::Idle);
        assert!(!mock1.state.lock().unwrap().paused);
        assert!(mock2.state.lock().unwrap().paused);
    }
}
