//! Health monitoring and repair as specified in `infinidysk-lab:docs/health-policy.md`: check
//! stored files on an age-based schedule, confirm misses twice, and get broken files replaced
//! through the Arr that imported them.

mod availability;
mod check;
mod legacy;
pub mod par2;
mod regrab;
pub use regrab::Control as RegrabControl;
mod checks;
mod repair;
mod schedule;
mod structure;
pub mod sweep;

pub use availability::{Availability, AvailabilityOptions, AvailabilityProgress, Evidence};
pub use checks::{Unverified, first_check};
pub use repair::replacement_imported;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use infinidysk_core::{ItemId, media};
use infinidysk_db::{Db, HealthStatus, Item};
use infinidysk_nntp::Client;
use tokio::sync::{Notify, OwnedRwLockReadGuard, watch};

pub use infinidysk_arr::{Arr, Profile};

/// The tracing target of every health event, whichever module logs it.
const TARGET: &str = "infinidysk_health";
/// Durable history message for a verified local repair.
pub const VERIFIED_REPAIR: &str = "Repaired source passed its health check";
const MINUTE_MS: i64 = 60 * 1000;
const HOUR_MS: i64 = 60 * MINUTE_MS;
const DAY_MS: i64 = 24 * HOUR_MS;
const SUSPECT_RECHECK_MS: i64 = 15 * MINUTE_MS;
const ARR_WAIT: Duration = Duration::from_secs(120);
/// Config key set once every enabled Arr was reconciled, so its owner backfill and link
/// adoption ran.
pub const BACKFILLED_KEY: &str = "reconcile.linked_at";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Regrab(&'static str),
    #[error("regrab journal is unreadable")]
    Journal(#[from] serde_json::Error),
    #[error("health storage failed")]
    Db(#[from] infinidysk_db::Error),
    #[error("stored metadata is unreadable")]
    Meta(#[from] infinidysk_core::blob::Error),
    #[error("HTTP client setup failed")]
    Http(#[from] reqwest::Error),
    #[error("verification worker failed")]
    VerificationTask(#[from] tokio::task::JoinError),
}

/// The user-settable choices of §10.
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent user toggles, mirrored from settings"
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    /// Run routine checks; rechecks and repairs run regardless.
    pub enabled: bool,
    /// Share of segments a check probes, 1 to 100.
    pub sample_percent: u8,
    pub sample_depth: media::SampleDepth,
    pub auto_repair: bool,
    pub degraded_tolerance: bool,
    pub unowned_action: UnownedAction,
    /// Analyze good files' media automatically once.
    pub media_probe: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            enabled: true,
            sample_percent: media::SAMPLE_PERCENT,
            sample_depth: media::SampleDepth::Percent,
            auto_repair: true,
            degraded_tolerance: true,
            unowned_action: UnownedAction::Delete,
            media_probe: false,
        }
    }
}

/// What happens to a broken file no Arr imported.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UnownedAction {
    #[default]
    Delete,
    ActionNeeded,
}

type Gate = Box<dyn Fn() -> bool + Send + Sync>;
/// The write permit of one health step; `None` while it waits on an Arr or a provider.
type Writing = Option<OwnedRwLockReadGuard<()>>;

/// What one media analysis of a file found.
#[derive(Debug)]
pub enum Analysis {
    /// Metadata JSON, carrying its own schema version.
    Discovered(String),
    NoStreams,
    /// The analyzer does not read this container; why.
    Unsupported(String),
    /// The attempt proved nothing; why.
    Inconclusive(String),
    /// Foreground work started; the request stays pending.
    Preempted,
}

/// Analyzes one file's media (§5.7).
pub type Analyzer = Arc<dyn Fn(Item) -> BoxFuture<'static, Analysis> + Send + Sync>;

#[derive(Clone, Debug)]
pub enum RepairTarget {
    Inspect,
    ArrPath(String),
    UnownedDelete,
}
pub type RepairAuthority =
    Arc<dyn Fn(ItemId, RepairTarget) -> BoxFuture<'static, Result<bool, Error>> + Send + Sync>;

pub type CachedCopy = Arc<dyn Fn(Item) -> BoxFuture<'static, Option<bool>> + Send + Sync>;

/// A durable local-repair queue hook. It must only admit/read back work, never
/// fetch provider data or publish while running inside the health worker.
pub type LocalRepair =
    Arc<dyn Fn(Item, HealthStatus) -> BoxFuture<'static, Result<bool, Error>> + Send + Sync>;

/// The application-owned staged Arr workflow, whose pointer checks need the library.
pub enum StagedReplacement {
    Waiting,
    Replaced,
    Stopped(String),
}
pub type StagedRepair =
    Arc<dyn Fn(Item) -> BoxFuture<'static, Result<StagedReplacement, Error>> + Send + Sync>;

pub type ReadHold = Box<dyn std::any::Any + Send + Sync>;
/// Whether a verified client protects a category during health checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CategoryMatch {
    Owned,
    Other,
    /// Discovery or a settings update is in progress, or discovery can retry.
    Pending,
    /// A permanent discovery failure spends the normal repair budget.
    Failed(String),
}

type CategoryOwner = Box<dyn Fn(&Arr, &str) -> CategoryMatch + Send + Sync>;
/// Told when a file starts or stops needing action; see [`Health::with_action_observer`].
type ActionObserver = Box<dyn Fn(&Item, bool) + Send + Sync>;

pub struct Health {
    category_owner: CategoryOwner,
    in_use: Box<dyn Fn(ItemId) -> bool + Send + Sync>,
    read_gate: Option<Box<dyn Fn(ItemId) -> Option<ReadHold> + Send + Sync>>,
    db: Db,
    client: Arc<Client>,
    arr: watch::Receiver<Vec<Arr>>,
    settings: watch::Receiver<Settings>,
    importing: Gate,
    streaming: Arc<dyn Fn() -> bool + Send + Sync>,
    repair_delay: Box<dyn Fn(ItemId, bool) -> Option<Duration> + Send + Sync>,
    analyzer: Option<Analyzer>,
    cached_copy: Option<CachedCopy>,
    local_repair: Option<LocalRepair>,
    staged_repair: Option<StagedRepair>,
    repair_authority: Option<RepairAuthority>,
    action_observer: Option<ActionObserver>,
    http: reqwest::Client,
    arr_wait: Duration,
    counters: [AtomicU64; 4],
    inconclusive: Mutex<HashMap<ItemId, u32>>,
    wake: Notify,
    legacy_wake: Notify,
    sweep_gate: tokio::sync::Mutex<()>,
    publication_gate: tokio::sync::Mutex<()>,
    mutation_gate: Arc<tokio::sync::RwLock<()>>,
    sweep_cancel: watch::Sender<u64>,
    priority_cancel: watch::Sender<u64>,
    priority_streak: AtomicU64,
    maintenance_turn: AtomicU64,
    par2: bool,
}

/// Checks since start, by result.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Healthy or degraded.
    pub healthy: u64,
    pub unhealthy: u64,
    /// A provider failed, so the check proved nothing.
    pub inconclusive: u64,
    /// Replacements requested from an Arr.
    pub repaired: u64,
}

const HEALTHY: usize = 0;
const UNHEALTHY: usize = 1;
const INCONCLUSIVE: usize = 2;
const REPAIRED: usize = 3;

impl Health {
    /// `arr` carries the enabled Arr instances and `settings` the §10 choices; both follow
    /// settings edits.
    pub fn new(
        db: Db,
        client: Arc<Client>,
        arr: watch::Receiver<Vec<Arr>>,
        settings: watch::Receiver<Settings>,
    ) -> Result<Self, Error> {
        let http = reqwest::Client::builder()
            // The S3 client turns on reqwest's HTTP/2; this one stays on HTTP/1.1.
            .http1_only()
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            read_gate: None,
            in_use: Box::new(|_| false),
            db,
            client,
            arr,
            settings,
            category_owner: Box::new(|_, _| CategoryMatch::Other),
            importing: Box::new(|| false),
            streaming: Arc::new(|| false),
            repair_delay: Box::new(|_, _| None),
            analyzer: None,
            cached_copy: None,
            local_repair: None,
            staged_repair: None,
            repair_authority: None,
            action_observer: None,
            http,
            arr_wait: ARR_WAIT,
            counters: Default::default(),
            inconclusive: Mutex::default(),
            wake: Notify::new(),
            legacy_wake: Notify::new(),
            sweep_gate: tokio::sync::Mutex::new(()),
            publication_gate: tokio::sync::Mutex::new(()),
            mutation_gate: Arc::new(tokio::sync::RwLock::new(())),
            sweep_cancel: watch::channel(0).0,
            priority_cancel: watch::channel(0).0,
            priority_streak: AtomicU64::new(0),
            maintenance_turn: AtomicU64::new(0),
            par2: false,
        })
    }

    /// Checks whether a verified client uses the given category folder.
    #[must_use]
    pub fn with_category_owner(
        mut self,
        lookup: impl Fn(&Arr, &str) -> CategoryMatch + Send + Sync + 'static,
    ) -> Self {
        self.category_owner = Box::new(lookup);
        self
    }

    /// Pauses health work while `importing` and lowers probe concurrency while
    /// `streaming`.
    #[must_use]
    pub fn with_gates(
        mut self,
        importing: impl Fn() -> bool + Send + Sync + 'static,
        streaming: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        self.importing = Box::new(importing);
        self.streaming = Arc::new(streaming);
        self
    }

    pub fn playback_active(&self) -> bool {
        (self.streaming)()
    }

    /// Recheck open handles and recent reads before each destructive action.
    /// The second argument lets an explicit request skip startup grace.
    #[must_use]
    pub fn with_repair_delay(
        mut self,
        delay: impl Fn(ItemId, bool) -> Option<Duration> + Send + Sync + 'static,
    ) -> Self {
        self.repair_delay = Box::new(delay);
        self
    }

    /// Try PAR2 for degraded files and when Arr cannot replace a broken file or has exhausted its attempts.
    /// Holds back the repair of a file while `in_use` says it is open.
    #[must_use]
    pub fn with_in_use(mut self, in_use: impl Fn(ItemId) -> bool + Send + Sync + 'static) -> Self {
        self.in_use = Box::new(in_use);
        self
    }

    #[must_use]
    pub const fn with_par2(mut self) -> Self {
        self.par2 = true;
        self
    }

    /// The production VFS grants this only after all readers close, and blocks opens
    /// until the returned guard drops. Standalone callers may keep the predicate only.
    #[must_use]
    pub fn with_read_gate(
        mut self,
        gate: impl Fn(ItemId) -> Option<ReadHold> + Send + Sync + 'static,
    ) -> Self {
        self.read_gate = Some(Box::new(gate));
        self
    }
    /// Some(true) means a complete verified final-media copy; None means storage
    /// uncertainty. Neither authorizes deleting the source. Some(false) permits repair.
    #[must_use]
    pub fn with_cached_copy(mut self, check: CachedCopy) -> Self {
        self.cached_copy = Some(check);
        self
    }

    /// Admit and observe durable local repair before starting source replacement.
    #[must_use]
    pub fn with_local_repair(mut self, repair: LocalRepair) -> Self {
        self.local_repair = Some(repair);
        self
    }

    #[must_use]
    pub fn with_staged_repair(mut self, staged: StagedRepair) -> Self {
        self.staged_repair = Some(staged);
        self
    }

    /// Source publication takes this barrier exclusively; replacement/unowned
    /// deletion holds a reader, then checks newly published repairs again.
    #[must_use]
    pub fn mutation_gate(&self) -> Arc<tokio::sync::RwLock<()>> {
        Arc::clone(&self.mutation_gate)
    }

    #[must_use]
    pub fn with_repair_authority(mut self, authority: RepairAuthority) -> Self {
        self.repair_authority = Some(authority);
        self
    }
    /// Local read-only discovery cannot grant replacement or deletion authority.
    pub async fn repair_allowed(&self, item: ItemId, path: Option<String>) -> Result<bool, Error> {
        if self.db.legacy_repair_held(item).await? {
            return Ok(false);
        }
        match &self.repair_authority {
            Some(authority) => {
                authority(
                    item,
                    path.map_or(RepairTarget::Inspect, RepairTarget::ArrPath),
                )
                .await
            }
            None => Ok(true),
        }
    }

    /// How long an Arr gets to queue a replacement on its own after a blocklist.
    #[must_use]
    pub const fn with_arr_wait(mut self, wait: Duration) -> Self {
        self.arr_wait = wait;
        self
    }

    /// Runs pending media analyses with `analyzer` while nothing is importing or
    /// streaming.
    #[must_use]
    pub fn with_analyzer(mut self, analyzer: Analyzer) -> Self {
        self.analyzer = Some(analyzer);
        self
    }

    /// Calls `observer` with the file and whether action is needed
    /// after a committed health step moves a file into `action_needed`
    /// (`true`), or after a check finds a file that needed action healthy or degraded
    /// (`false`). A step that leaves the state as it was, a superseded or deleted file, a
    /// user's recheck or repair request and a scheduled replacement call nothing. It runs
    /// on the health task, so it must return at once and never block.
    #[must_use]
    pub fn with_action_observer(
        mut self,
        observer: impl Fn(&Item, bool) + Send + Sync + 'static,
    ) -> Self {
        self.action_observer = Some(Box::new(observer));
        self
    }

    /// Whether media analysis is available.
    pub const fn analyzes(&self) -> bool {
        self.analyzer.is_some()
    }

    pub fn stats(&self) -> Stats {
        let get = |i: usize| self.counters[i].load(Ordering::Relaxed);
        Stats {
            healthy: get(HEALTHY),
            unhealthy: get(UNHEALTHY),
            inconclusive: get(INCONCLUSIVE),
            repaired: get(REPAIRED),
        }
    }

    fn count(&self, counter: usize) {
        self.counters[counter].fetch_add(1, Ordering::Relaxed);
    }

    /// Awaits Arr or provider `work` with the step's write permit released, so a database
    /// compaction need not wait for it, then takes the permit back for the writes after.
    async fn released<T>(&self, writing: &mut Writing, work: impl Future<Output = T>) -> T {
        *writing = None;
        let output = work.await;
        *writing = Some(self.db.write_permit().await);
        output
    }
}
