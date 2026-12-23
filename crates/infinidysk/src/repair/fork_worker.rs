//! One durable PAR2 lane. Health only admits work. Publishing journals are observed
//! before any retry, and completion commits with urgent source verification.
use super::source;
use anyhow::{Context as _, ensure};
use infinidysk_core::ItemId;
use infinidysk_db::{
    Db, HealthState,
    attempts::{Attempt, Completion},
    now_ms,
};
use infinidysk_health::{
    Health,
    par2::{self, ArticleOutcome, Budget, DiscoveryBudget, Pause},
};
use infinidysk_native_cache::repair::{
    Error as StoreError, Geometry, Patch, Proof, Revision, Store,
};
use infinidysk_nntp::{ArticleRepairs as _, Client};
use infinidysk_vfs::Vfs;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::{
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use utoipa::ToSchema;
use uuid::Uuid;
const SECOND: i64 = 1000;
const MAX_PAYLOAD: usize = 1 << 20;
const MAX_TIMEOUT_ATTEMPTS: u32 = 3;
fn timeouts_exhausted(timeouts: u32) -> bool {
    timeouts >= MAX_TIMEOUT_ATTEMPTS
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(default)]
#[schema(as=Par2Settings)]
pub struct Settings {
    pub enabled: bool,
    pub max_missing_slices: u8,
    pub memory_mb: u32,
    pub failure_cooldown_hours: u16,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            enabled: false,
            max_missing_slices: 8,
            memory_mb: 256,
            failure_cooldown_hours: 6,
        }
    }
}
impl Settings {
    pub fn validate(self) -> anyhow::Result<()> {
        ensure!(
            (1..=64).contains(&self.max_missing_slices),
            "PAR2 missing-slice limit must be 1 to 64"
        );
        ensure!(
            (128..=2048).contains(&self.memory_mb),
            "PAR2 working-memory allowance must be 128 to 2048 MB"
        );
        ensure!(
            (1..=168).contains(&self.failure_cooldown_hours),
            "PAR2 failure cooldown must be 1 to 168 hours"
        );
        Ok(())
    }
    fn budget(self) -> DiscoveryBudget {
        let mut execution = Budget::default();
        execution.reconstruction.missing = usize::from(self.max_missing_slices);
        execution.reconstruction.memory = self.memory_mb as usize * 1_000_000;
        DiscoveryBudget {
            execution,
            ..DiscoveryBudget::default()
        }
    }
    fn cooldown(self) -> i64 {
        i64::from(self.failure_cooldown_hours) * 3_600 * SECOND
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Receipt {
    id: String,
    revision: [u8; 32],
    hash: [u8; 32],
    geometry: Geometry,
    length: u64,
}
#[derive(Clone, Serialize, Deserialize)]
struct Payload {
    version: u8,
    faults: [u8; 32],
    policy: Settings,
    attempts: u32,
    run: Uuid,
    phase: String,
    reason: Option<String>,
    manifest: Vec<Receipt>,
    #[serde(default)]
    timeouts: u32,
}
impl Payload {
    fn load(row: &Attempt) -> anyhow::Result<Self> {
        let result: Self =
            serde_json::from_str(&row.payload).context("repair attempt payload is invalid")?;
        ensure!(
            result.version == 1 && result.manifest.len() <= 1024,
            "unsupported repair attempt payload"
        );
        ensure!(
            matches!(
                result.phase.as_str(),
                "queued" | "running" | "healthy" | "patches" | "done"
            ),
            "unknown repair attempt phase"
        );
        ensure!(
            result
                .manifest
                .iter()
                .all(|r| !r.id.is_empty() && r.id.len() <= 4096),
            "invalid repair publication receipt"
        );
        Ok(result)
    }
    fn encode(&self) -> anyhow::Result<String> {
        let raw = serde_json::to_string(self)?;
        ensure!(
            raw.len() <= MAX_PAYLOAD,
            "repair attempt journal allowance exceeded"
        );
        Ok(raw)
    }
}
#[derive(Serialize, ToSchema)]
#[schema(as=Par2Attempt)]
pub struct Summary {
    pub id: Uuid,
    pub item: Uuid,
    pub state: String,
    pub urgent: bool,
    pub next_attempt: i64,
    pub updated_at: i64,
    pub attempts: u32,
    pub reason: Option<String>,
    pub timeouts: u32,
    /// Earliest new attempt for unchanged damage and settings after a terminal failure.
    pub retry_after: Option<i64>,
    pub patch_articles: usize,
    pub patch_bytes: u64,
}
fn unsupported_reason(error: &par2::Error) -> Option<&'static str> {
    match error {
        par2::Error::Binding => Some("PAR2 metadata did not match the source"),
        par2::Error::Budget
        | par2::Error::Recovery(infinidysk_par2::fork_repair::Error::Budget) => {
            Some("PAR2 repair exceeded its resource budget")
        }
        par2::Error::Recovery(_) => Some("PAR2 recovery data could not repair the source"),
        _ => None,
    }
}

impl Summary {
    fn from_attempt(row: Attempt) -> anyhow::Result<Self> {
        let data = Payload::load(&row)?;
        let retry_after = (matches!(row.state.as_str(), "unsupported" | "limit")
            && data.reason.as_deref() != Some("source has no imported PAR2 proof"))
        .then_some(row.next_attempt);
        Ok(Self {
            id: row.id,
            item: row.item_id,
            state: row.state,
            urgent: row.priority == 0,
            next_attempt: row.next_attempt,
            updated_at: row.updated_at,
            attempts: data.attempts,
            reason: data.reason,
            timeouts: data.timeouts,
            retry_after,
            patch_articles: data.manifest.len(),
            patch_bytes: data.manifest.iter().map(|r| r.length).sum(),
        })
    }
}

/// Report the current source's attempt. An earlier source can only be reported
/// as superseded, even before the worker retires its journal row.
pub(crate) async fn file_attempt(db: &Db, item: ItemId) -> anyhow::Result<Option<Summary>> {
    let Some(latest) = db.latest_repair_attempt(item).await? else {
        return Ok(None);
    };
    if let Some(scope) = source::scope(db, item).await? {
        if latest.source == scope.digest {
            return Summary::from_attempt(latest).map(Some);
        }
        if let Some(current) = db.repair_attempt(item, &scope.digest).await? {
            return Summary::from_attempt(current).map(Some);
        }
    }
    let mut summary = Summary::from_attempt(latest)?;
    summary.state = "superseded".into();
    summary.retry_after = None;
    summary.reason = Some("PAR2 attempt belongs to an earlier repair source".into());
    Ok(Some(summary))
}

pub(crate) fn attempt_api_error(_error: anyhow::Error) -> crate::admin::Fail {
    tracing::warn!(
        reason = "local PAR2 attempt could not be read",
        "could not read PAR2 status"
    );
    crate::admin::Fail::Internal
}

type Busy = Arc<dyn Fn() -> bool + Send + Sync>;
pub struct Worker {
    db: Db,
    client: Arc<Client>,
    vfs: Arc<Vfs>,
    store: Arc<Store>,
    step: Mutex<u8>,
    health: OnceLock<Weak<Health>>,
    busy: OnceLock<Busy>,
}
impl Worker {
    pub async fn load(
        db: Db,
        client: Arc<Client>,
        vfs: Arc<Vfs>,
        store: Arc<Store>,
    ) -> anyhow::Result<Arc<Self>> {
        let writing = db.write_permit().await;
        db.recover_running_repair_attempts(now_ms()).await?;
        drop(writing);
        Ok(Arc::new(Self {
            db,
            client,
            vfs,
            store,
            step: Mutex::new(0),
            health: OnceLock::new(),
            busy: OnceLock::new(),
        }))
    }
    pub fn bind_health(&self, health: &Arc<Health>) -> bool {
        self.health.set(Arc::downgrade(health)).is_ok()
    }
    pub fn set_busy(&self, busy: Busy) -> bool {
        self.busy.set(busy).is_ok()
    }
    fn busy(&self) -> bool {
        self.client.foreground_pending() || self.busy.get().is_some_and(|busy| busy())
    }
    pub async fn status(&self) -> anyhow::Result<Vec<Summary>> {
        self.db
            .repair_attempts(128)
            .await?
            .into_iter()
            .map(Summary::from_attempt)
            .collect()
    }
    /// Health callers already own write admission. This only queues/observes data.
    pub async fn offer(&self, item: ItemId, settings: Settings) -> anyhow::Result<bool> {
        if !settings.enabled {
            return Ok(false);
        }
        settings.validate()?;
        let Some(scope) = source::scope(&self.db, item).await? else {
            return Ok(false);
        };
        if !scope.damaged || scope.item.health_state == HealthState::Hidden {
            return Ok(false);
        }
        if !matches!(
            scope.item.health_state,
            HealthState::Suspect | HealthState::Repairing | HealthState::ActionNeeded
        ) {
            return Ok(true);
        }
        let priority = i16::from(!self.db.health_is_urgent(item).await?);
        let now = now_ms();
        if let Some(row) = self.db.repair_attempt(item, &scope.digest).await? {
            let data = Payload::load(&row)?;
            if matches!(
                row.state.as_str(),
                "queued" | "running" | "publishing" | "deferred"
            ) {
                let reader_ready = row.state == "deferred"
                    && data.reason.as_deref() == Some("waiting for active readers")
                    && !self.vfs.sessions().open().iter().any(|s| s.item == item);
                if priority < row.priority || reader_ready {
                    self.db
                        .update_repair_attempt(
                            &row,
                            &row.state,
                            priority.min(row.priority),
                            if reader_ready { now } else { row.next_attempt },
                            now,
                            &row.payload,
                        )
                        .await?;
                }
                return Ok(true);
            }
            if matches!(row.state.as_str(), "unsupported" | "limit" | "healthy")
                && row.next_attempt > now
                && data.faults == scope.faults
                && data.policy == settings
                && data.reason.as_deref() != Some("source has no imported PAR2 proof")
            {
                return Ok(false);
            }
            let payload = Payload {
                version: 1,
                faults: scope.faults,
                policy: settings,
                attempts: data.attempts,
                run: Uuid::nil(),
                phase: "queued".into(),
                reason: None,
                manifest: vec![],
                timeouts: 0,
            }
            .encode()?;
            self.db
                .update_repair_attempt(&row, "queued", priority, now, now, &payload)
                .await?;
            return Ok(true);
        }
        let payload = Payload {
            version: 1,
            faults: scope.faults,
            policy: settings,
            attempts: 0,
            run: Uuid::nil(),
            phase: "queued".into(),
            reason: None,
            manifest: vec![],
            timeouts: 0,
        }
        .encode()?;
        self.db
            .enqueue_repair_attempt(item, &scope.digest, priority, now, &payload)
            .await?;
        // Backpressure defers replacement too; no unjournaled attempt may start.
        Ok(true)
    }
    async fn update(
        &self,
        row: &Attempt,
        state: &str,
        data: &Payload,
        next: i64,
    ) -> anyhow::Result<Option<Attempt>> {
        let raw = data.encode()?;
        if !self
            .db
            .update_repair_attempt(row, state, row.priority, next, now_ms(), &raw)
            .await?
        {
            return Ok(None);
        }
        self.db
            .repair_attempt(
                ItemId(row.item_id),
                &row.source
                    .as_slice()
                    .try_into()
                    .context("repair source digest")?,
            )
            .await
            .map_err(Into::into)
    }
    async fn disposition(
        &self,
        row: &Attempt,
        state: &str,
        reason: &str,
        next: i64,
    ) -> anyhow::Result<bool> {
        self.disposition_with_timeouts(row, state, reason, next, None)
            .await
    }
    async fn disposition_with_timeouts(
        &self,
        row: &Attempt,
        state: &str,
        reason: &str,
        next: i64,
        timeouts: Option<u32>,
    ) -> anyhow::Result<bool> {
        let _writing = self.db.write_permit().await;
        let Some(current) = self
            .db
            .repair_attempt(
                ItemId(row.item_id),
                &row.source
                    .as_slice()
                    .try_into()
                    .context("repair source digest")?,
            )
            .await?
        else {
            return Ok(false);
        };
        let mut data = Payload::load(&current)?;
        if data.run != Payload::load(row)?.run {
            return Ok(false);
        }
        data.reason = Some(reason.into());
        if let Some(timeouts) = timeouts {
            data.timeouts = timeouts;
        }
        self.update(&current, state, &data, next).await?;
        Ok(true)
    }
    pub async fn tick(
        &self,
        settings: Settings,
        cancel: CancellationToken,
    ) -> anyhow::Result<bool> {
        let Ok(mut step) = self.step.try_lock() else {
            return Ok(false);
        };
        let row = {
            let _writing = self.db.write_permit().await;
            self.db.recover_running_repair_attempts(now_ms()).await?;
            self.db
                .next_repair_attempt_fair(now_ms(), *step >= 4)
                .await?
        };
        let Some(row) = row else {
            return Ok(false);
        };
        if row.state == "publishing" {
            return self.readback(&row).await;
        }
        if self.store.is_pending() {
            let _writing = self.db.write_permit().await;
            if self.store.reconcile().await.is_err() {
                return Ok(false);
            }
        }
        if !settings.enabled || self.busy() {
            return Ok(false);
        }
        settings.validate()?;
        ensure!(
            self.health.get().and_then(Weak::upgrade).is_some(),
            "repair health integration is unavailable"
        );
        let item = ItemId(row.item_id);
        let Some(scope) = source::scope(&self.db, item).await? else {
            return self
                .disposition(
                    &row,
                    "superseded",
                    "source metadata is no longer available",
                    now_ms(),
                )
                .await;
        };
        if scope.digest.as_slice() != row.source || scope.item.health_state == HealthState::Hidden {
            return self
                .disposition(
                    &row,
                    "superseded",
                    "source identity or replacement state changed",
                    now_ms(),
                )
                .await;
        }
        if !scope.damaged {
            return self
                .disposition(
                    &row,
                    "healthy",
                    "damage was cleared by another health check",
                    now_ms(),
                )
                .await;
        }
        if self.vfs.sessions().open().iter().any(|s| s.item == item) {
            return self
                .disposition(
                    &row,
                    "deferred",
                    "waiting for active readers",
                    now_ms() + 5 * SECOND,
                )
                .await;
        }
        if let Some(cache) = self.vfs.native_cache() {
            let verified = tokio::time::timeout(Duration::from_secs(5), async {
                let key = self.vfs.cache_key(&scope.item).await.ok()?;
                cache.verify_and_protect(&key).await.ok()?
            })
            .await
            .ok()
            .flatten();
            match verified {
                Some(true) => {
                    return self
                        .disposition(
                            &row,
                            "unsupported",
                            "complete verified native copy retained",
                            now_ms() + settings.cooldown(),
                        )
                        .await;
                }
                Some(false) => {}
                None => {
                    return self
                        .disposition(
                            &row,
                            "deferred",
                            "native copy verification unavailable; source retained",
                            now_ms() + 60 * SECOND,
                        )
                        .await;
                }
            }
        }
        let mut data = Payload::load(&row)?;
        data.faults = scope.faults;
        data.run = Uuid::new_v4();
        data.phase = "running".into();
        data.reason = None;
        data.manifest.clear();
        data.attempts = data.attempts.saturating_add(1);
        data.policy = settings;
        let row = {
            let _writing = self.db.write_permit().await;
            self.update(&row, "running", &data, now_ms()).await?
        };
        let Some(row) = row else {
            return Ok(true);
        };
        *step = if row.priority == 0 {
            step.saturating_add(1)
        } else {
            0
        };
        let input = match source::input(&self.db, &scope).await {
            Ok(input) => input,
            Err(error)
                if matches!(
                    error.downcast_ref::<infinidysk_queue::repair::Error>(),
                    Some(infinidysk_queue::repair::Error::Limit(_))
                ) =>
            {
                return self
                    .disposition(
                        &row,
                        "limit",
                        "original NZB exceeds the PAR2 release size allowance",
                        now_ms() + settings.cooldown(),
                    )
                    .await;
            }
            Err(error)
                if error
                    .downcast_ref::<infinidysk_core::blob::Error>()
                    .is_some()
                    || error
                        .downcast_ref::<infinidysk_queue::nzb::Error>()
                        .is_some() =>
            {
                return self
                    .disposition(
                        &row,
                        "unsupported",
                        "original repair metadata is invalid or exceeds its allowance",
                        now_ms() + settings.cooldown(),
                    )
                    .await;
            }
            Err(_) => {
                return self
                    .disposition(
                        &row,
                        "deferred",
                        "source metadata unavailable; retrying without replacement",
                        now_ms() + 300 * SECOND,
                    )
                    .await;
            }
        };
        let Some(input) = input else {
            return self
                .disposition(
                    &row,
                    "unsupported",
                    "original NZB is unavailable for a verified repair",
                    now_ms() + settings.cooldown(),
                )
                .await;
        };
        if input.anchors.is_empty() && input.source_spans.is_empty() {
            return self
                .disposition(
                    &row,
                    "unsupported",
                    "source has no verifiable article span for PAR2 repair",
                    now_ms() + settings.cooldown(),
                )
                .await;
        }
        let child = cancel.child_token();
        let _stop = child.clone().drop_guard();
        let pause = Pause::default();
        let run = async {
            let store = Arc::clone(&self.store);
            let (scratch, available) = tokio::task::spawn_blocking(move || store.attempt_file())
                .await
                .map_err(|_| par2::Error::Worker)?
                .map_err(|error| par2::Error::Scratch(std::io::Error::other(error)))?;
            let plan = par2::discover_buffered_with_pause(
                self.client.clone(),
                par2::DiscoveryInput {
                    posts: input.posts,
                    anchors: input.anchors,
                    source_spans: input.source_spans,
                    trusted: input.trusted,
                },
                settings.budget(),
                child.clone(),
                scratch,
                available,
                pause.clone(),
            )
            .await?;
            plan.execute_articles(self.client.clone(), child.clone())
                .await
        };
        let mut run = Box::pin(pause.timeout(Duration::from_mins(30), run));
        let mut foreground = tokio::time::interval(Duration::from_millis(100));
        foreground.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let result = loop {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(false),
                _ = foreground.tick() => pause.set_paused(self.busy()),
                result = &mut run => break result.unwrap_or(Err(par2::Error::AttemptTimeout)),
            }
        };
        match result {
            Ok(ArticleOutcome::Healthy) => {
                data.phase = "healthy".into();
                data.reason = Some("whole-file parity verified; requesting health readback".into());
                let next = {
                    let _writing = self.db.write_permit().await;
                    let Some(current) = self.current_run(&row).await? else {
                        return Ok(true);
                    };
                    self.update(&current, "publishing", &data, now_ms()).await?
                };
                if let Some(row) = next {
                    self.readback(&row).await?;
                }
                Ok(true)
            }
            Ok(ArticleOutcome::Repaired(articles)) => {
                let (patches, receipts) = tokio::task::spawn_blocking(move || {
                    let mut patches = Vec::with_capacity(articles.len());
                    let mut receipts = Vec::with_capacity(articles.len());
                    for article in articles {
                        let (id, body, proof) = article.into_parts();
                        let patch = Patch {
                            message_id: id,
                            geometry: Geometry {
                                offset: body.offset,
                                file_size: body.file_size,
                                part: body.part,
                                total: body.total,
                            },
                            proof: Proof {
                                set: proof.set(),
                                file: proof.file(),
                                file_md5: proof.md5(),
                                file_length: body.file_size,
                            },
                            data: body.data,
                        };
                        receipts.push(Receipt {
                            id: patch.message_id.clone(),
                            revision: patch.expected_revision()?,
                            hash: Sha256::digest(&patch.data).into(),
                            geometry: patch.geometry,
                            length: patch.data.len() as u64,
                        });
                        patches.push(patch);
                    }
                    Ok::<_, StoreError>((patches, receipts))
                })
                .await
                .context("repair publication preparation worker failed")??;
                data.phase = "patches".into();
                data.manifest = receipts;
                data.reason = Some("verified publication intent".into());
                if data.encode().is_err() {
                    return self
                        .disposition(
                            &row,
                            "unsupported",
                            "repair publication journal allowance exceeded",
                            now_ms() + settings.cooldown(),
                        )
                        .await;
                }
                let next = {
                    let writing = self.db.write_permit().await;
                    let ids: Vec<_> = data.manifest.iter().map(|r| r.id.clone()).collect();
                    let Some(_readers) = self.vfs.sessions().try_repair_articles(item, &ids) else {
                        drop(writing);
                        return self
                            .disposition(
                                &row,
                                "deferred",
                                "waiting for active readers",
                                now_ms() + 5 * SECOND,
                            )
                            .await;
                    };
                    let Some(current) = self.current_run(&row).await? else {
                        return Ok(true);
                    };
                    let Some(intent) = self.update(&current, "publishing", &data, now_ms()).await?
                    else {
                        return Ok(true);
                    };
                    let db = self.db.clone();
                    let digest = scope.digest;
                    let nzb = input.nzb;
                    let nzb_hash = input.nzb_hash;
                    let result = self
                        .store
                        .publish_checked(patches, async move {
                            match source::current(&db, item, digest, nzb, nzb_hash).await {
                                Ok(true) => Ok(()),
                                Ok(false) => Err(StoreError::Changed),
                                Err(_) => Err(StoreError::SourceUnavailable),
                            }
                        })
                        .await;
                    match result {
                        Err(StoreError::Budget) if !self.store.is_pending() => {
                            let mut failed = data.clone();
                            failed.reason = Some("repair storage policy allowance exceeded".into());
                            self.update(
                                &intent,
                                "unsupported",
                                &failed,
                                now_ms() + settings.cooldown(),
                            )
                            .await?;
                            None
                        }
                        _ => Some(intent),
                    }
                };
                if let Some(row) = next {
                    self.readback(&row).await?;
                }
                Ok(true)
            }
            Err(par2::Error::MissingLimit { .. }) => {
                self.disposition(
                    &row,
                    "limit",
                    "confirmed damage exceeds the missing-slice policy",
                    now_ms() + settings.cooldown(),
                )
                .await
            }
            Err(par2::Error::Cancelled) => Ok(false),
            Err(error) => {
                if let Some(reason) = unsupported_reason(&error) {
                    return self
                        .disposition(&row, "unsupported", reason, now_ms() + settings.cooldown())
                        .await;
                }
                let timeout = matches!(
                    &error,
                    par2::Error::DiscoveryTimeout
                        | par2::Error::GeometryTimeout
                        | par2::Error::AttemptTimeout
                );
                let reason = match error {
                    par2::Error::DiscoveryTimeout => "PAR2 metadata and prefix binding timed out",
                    par2::Error::GeometryTimeout => "PAR2 article geometry verification timed out",
                    par2::Error::AttemptTimeout => "Whole PAR2 attempt timed out",
                    par2::Error::Scratch(_) | par2::Error::ScratchCapacity => {
                        "Temporary PAR2 storage unavailable; retry retained"
                    }

                    _ => "provider or execution unavailable; urgency retained",
                };
                let next = now_ms()
                    + if row.priority == 0 {
                        300 * SECOND
                    } else {
                        900 * SECOND
                    };
                if timeout {
                    let timeouts = data.timeouts.saturating_add(1);
                    if timeouts_exhausted(timeouts) {
                        return self
                            .disposition_with_timeouts(
                                &row,
                                "unsupported",
                                &format!("{reason}; timeout limit reached"),
                                now_ms() + settings.cooldown(),
                                Some(timeouts),
                            )
                            .await;
                    }
                    return self
                        .disposition_with_timeouts(
                            &row,
                            "deferred",
                            &format!("{reason}; retry retained"),
                            next,
                            Some(timeouts),
                        )
                        .await;
                }
                // A transient failure does not erase the timeouts already spent.
                self.disposition(&row, "deferred", reason, next).await
            }
        }
    }
    async fn current_run(&self, row: &Attempt) -> anyhow::Result<Option<Attempt>> {
        let current = self
            .db
            .repair_attempt(
                ItemId(row.item_id),
                &row.source
                    .as_slice()
                    .try_into()
                    .context("repair source digest")?,
            )
            .await?;
        let expected = Payload::load(row)?.run;
        match current {
            Some(current) if current.state == row.state => {
                Ok((Payload::load(&current)?.run == expected).then_some(current))
            }
            _ => Ok(None),
        }
    }

    async fn readback(&self, row: &Attempt) -> anyhow::Result<bool> {
        let data = Payload::load(row)?;
        if self.store.is_pending() {
            let writing = self.db.write_permit().await;
            if self.store.reconcile().await.is_err() {
                drop(writing);
                return self
                    .disposition(
                        row,
                        "publishing",
                        "repair publication awaiting durable readback",
                        now_ms() + 5 * SECOND,
                    )
                    .await;
            }
        }
        if data.phase == "patches" {
            ensure!(
                !data.manifest.is_empty(),
                "repair publication manifest is empty"
            );
            let mut matching = true;
            let mut any = false;
            for receipt in &data.manifest {
                match self.store.revision(&receipt.id) {
                    Revision::Base => matching = false,
                    Revision::Pending => {
                        matching = false;
                        any = true;
                    }
                    Revision::Repaired(revision) => {
                        any = true;
                        let same = revision == receipt.revision
                            || (self.store.expected_hash(&receipt.id, revision).ok()
                                == Some(receipt.hash)
                                && self
                                    .store
                                    .expectation(&receipt.id, revision)
                                    .is_ok_and(|e| {
                                        e.offset == Some(receipt.geometry.offset)
                                            && e.file_size == Some(receipt.geometry.file_size)
                                            && e.decoded_len == Some(receipt.length)
                                    }));
                        matching &= same;
                    }
                }
            }
            if !matching {
                return self
                    .disposition(
                        row,
                        if any { "publishing" } else { "deferred" },
                        if any {
                            "publication revisions require further readback"
                        } else {
                            "publication was not accepted; a fresh bounded attempt will retry"
                        },
                        now_ms() + if any { 30 * SECOND } else { 300 * SECOND },
                    )
                    .await;
            }
        } else {
            ensure!(
                data.phase == "healthy",
                "invalid publication readback phase"
            );
        }
        let item = ItemId(row.item_id);
        let Some(scope) = source::scope(&self.db, item).await? else {
            return self
                .disposition(
                    row,
                    "superseded",
                    "source was removed after publication",
                    now_ms(),
                )
                .await;
        };
        if scope.digest.as_slice() != row.source || scope.item.health_state == HealthState::Hidden {
            return self
                .disposition(
                    row,
                    "superseded",
                    "source was replaced after publication",
                    now_ms(),
                )
                .await;
        }
        let Some(health) = self.health.get().and_then(Weak::upgrade) else {
            return self
                .disposition(
                    row,
                    "publishing",
                    "health verification integration unavailable",
                    now_ms() + 5 * SECOND,
                )
                .await;
        };
        let mut done = data.clone();
        done.phase = "done".into();
        done.reason = Some("verified outcome committed with urgent health verification".into());
        let state = if data.phase == "healthy" {
            "healthy"
        } else {
            "repaired"
        };
        let raw = done.encode()?;
        let _writing = self.db.write_permit().await;
        if let Some(current) = self.current_run(row).await? {
            health
                .complete_local_repair(
                    &current,
                    Completion {
                        state,
                        next_attempt: now_ms() + data.policy.cooldown(),
                        now: now_ms(),
                        payload: &raw,
                        blob: scope.item.meta_blob.context("repair metadata identity")?,
                        raw: &scope.raw,
                    },
                )
                .await?;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Attempt, Summary, file_attempt, par2, source, timeouts_exhausted, unsupported_reason,
    };
    use infinidysk_core::{BlobId, FileMeta, ItemId, ItemKind, NzbFile, Segments, blob};
    use infinidysk_db::{Db, Item};
    use uuid::Uuid;

    #[test]
    fn unsupported_attempts_report_the_failure_class() {
        let recovery = infinidysk_par2::fork_repair::Error::Recovery;
        assert_eq!(
            unsupported_reason(&par2::Error::Binding),
            Some("PAR2 metadata did not match the source")
        );
        assert_eq!(
            unsupported_reason(&par2::Error::Budget),
            Some("PAR2 repair exceeded its resource budget")
        );
        assert_eq!(
            unsupported_reason(&par2::Error::Recovery(recovery)),
            Some("PAR2 recovery data could not repair the source")
        );
        assert_eq!(unsupported_reason(&par2::Error::DiscoveryTimeout), None);
    }

    #[test]
    fn old_attempt_without_timeout_count_keeps_its_generic_reason() {
        let payload = serde_json::json!({
            "version": 1,
            "faults": vec![0_u8; 32],
            "policy": {},
            "attempts": 4,
            "run": Uuid::nil(),
            "phase": "running",
            "reason": "PAR2 source binding or resource policy cannot safely repair this source",
            "manifest": [],
        });
        let summary = Summary::from_attempt(Attempt {
            id: Uuid::new_v4(),
            item_id: Uuid::new_v4(),
            source: vec![0; 32],
            state: "unsupported".into(),
            priority: 1,
            next_attempt: 50,
            updated_at: 20,
            revision: 1,
            payload: payload.to_string(),
        })
        .expect("version one attempt is still readable");
        assert_eq!(summary.timeouts, 0);
        assert_eq!(summary.retry_after, Some(50));
        assert_eq!(summary.reason.as_deref(), payload["reason"].as_str());
    }
    #[tokio::test]
    async fn an_attempt_for_old_metadata_is_superseded() {
        let db = Db::connect("sqlite::memory:").await.expect("db");
        let root = db.item(ItemId::CONTENT).await.expect("root").expect("item");
        let mut item = Item::child(&root, "fixture.mkv", ItemKind::NzbFile).expect("file");
        let meta = BlobId::new();
        item.meta_blob = Some(meta);
        let raw = blob::encode_meta(&FileMeta::Nzb(NzbFile {
            segments: Segments::default(),
            proof: None,
        }))
        .expect("metadata");
        db.insert(std::slice::from_ref(&item), &[(meta, &raw)])
            .await
            .expect("insert");
        let current = source::scope(&db, item.id)
            .await
            .expect("source")
            .expect("metadata available")
            .digest;
        let mut previous = current;
        previous[0] ^= 1;
        let payload = serde_json::json!({
            "version": 1,
            "faults": vec![0_u8; 32],
            "policy": {},
            "attempts": 1,
            "run": Uuid::nil(),
            "phase": "running",
            "reason": "previous attempt",
            "manifest": [],
        })
        .to_string();
        db.enqueue_repair_attempt(item.id, &previous, 1, 10, &payload)
            .await
            .expect("enqueue")
            .expect("previous attempt");
        let old = file_attempt(&db, item.id)
            .await
            .expect("lookup")
            .expect("attempt");
        assert_eq!(old.state, "superseded");
        assert_eq!(old.retry_after, None);
        let new = db
            .enqueue_repair_attempt(item.id, &current, 1, 5, &payload)
            .await
            .expect("enqueue")
            .expect("current attempt");
        let view = file_attempt(&db, item.id)
            .await
            .expect("lookup")
            .expect("attempt");
        assert_eq!(view.state, "queued");
        assert_eq!(view.id, new.id);
    }

    #[tokio::test(start_paused = true)]
    async fn foreground_pauses_preserve_the_active_time_budget() {
        use super::Pause;
        use futures_util::poll;
        use std::{future::pending, task::Poll, time::Duration};

        let pause = Pause::default();
        let timed = pause.timeout(Duration::from_secs(2), pending::<()>());
        tokio::pin!(timed);
        assert_eq!(poll!(&mut timed), Poll::Pending);
        tokio::time::advance(Duration::from_secs(1)).await;

        pause.set_paused(true);
        tokio::time::advance(Duration::from_mins(1)).await;
        assert_eq!(poll!(&mut timed), Poll::Pending);
        pause.set_paused(false);
        assert_eq!(poll!(&mut timed), Poll::Pending);

        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(timed.await, None);
    }

    #[test]
    fn repeated_par2_timeouts_are_bounded() {
        assert!(!timeouts_exhausted(0));
        assert!(!timeouts_exhausted(2));
        assert!(timeouts_exhausted(3));
    }
}
