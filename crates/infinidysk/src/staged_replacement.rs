//! Stage a qualifying NZB independently of Arr's completed-download handling.
//! The old library pointer is never removed to make a search or an import eligible.
use std::{
    fmt::Write as _,
    path::{Component, Path, PathBuf},
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};

use anyhow::{Context as _, ensure};
use infinidysk_arr::{Arr, staged};
use infinidysk_core::{BlobId, ItemId, ItemKind, JobId, media};
use infinidysk_db::{Db, Item, JobStatus, RegrabIntent, now_ms};
use infinidysk_health::{Error as HealthError, StagedReplacement};
use infinidysk_queue::service::{Submission, migration_intent};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use tokio::io::AsyncReadExt as _;
use uuid::Uuid;

use crate::{admin::Admin, config::LibraryDir};

const IMPORT_WAIT_MS: i64 = 60 * 60 * 1000;
const MAX_FILE_BYTES: u64 = 250_000_000_000;
const MAX_LINKS: u16 = 16;

pub(crate) fn is_staged_category(category: &str) -> bool {
    category
        .as_bytes()
        .get(..17)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"infinidysk-stage-"))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Progress {
    arr: Uuid,
    arr_identity: String,
    target: staged::Target,
    source: BlobId,
    request: i64,
    category: String,
    phase: Phase,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum Phase {
    Prepared,
    Queued(JobId),
    Verified {
        job: JobId,
        item: ItemId,
        revision: String,
    },
    ImportPending {
        item: ItemId,
        since: i64,
        backup: Option<crate::library::ReplacementBackup>,
        command: Option<i64>,
    },
    Replaced {
        path: String,
    },
    Stopped(String),
    ImportUnconfirmed(String),
}

#[derive(Default)]
pub(crate) struct Coordinator {
    admin: OnceLock<Weak<Admin>>,
}

impl Coordinator {
    pub(crate) fn bind(&self, admin: &Arc<Admin>) {
        let _ = self.admin.set(Arc::downgrade(admin));
    }

    pub(crate) async fn step(&self, item: Item) -> Result<StagedReplacement, HealthError> {
        let Some(admin) = self.admin.get().and_then(Weak::upgrade) else {
            return Ok(StagedReplacement::Waiting);
        };
        let db = admin.queue.db();
        let row = db.regrab_intent(item.id).await?;
        if let Some(row) = &row {
            if !row.is_staged() {
                return Ok(StagedReplacement::Stopped(
                    "An existing Arr regrab owns this file.".into(),
                ));
            }
            let progress: Progress = serde_json::from_str(&row.payload)?;
            match progress.phase {
                Phase::Replaced { .. } => return Ok(StagedReplacement::Replaced),
                Phase::ImportUnconfirmed(reason) => return Ok(StagedReplacement::Stopped(reason)),
                Phase::Stopped(reason) => {
                    let renewed = db.health(item.id).await?.is_some_and(|(_, status)| {
                        status.manual_repair && status.repair_request > progress.request
                    });
                    if !renewed {
                        return Ok(StagedReplacement::Stopped(reason));
                    }
                }
                _ => return Ok(StagedReplacement::Waiting),
            }
        }
        // Only reads are performed here. The durable worker stages and imports the file.
        let result = tokio::time::timeout(
            Duration::from_secs(25),
            prepare(&admin, &item, row.as_ref()),
        )
        .await;
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Ok(StagedReplacement::Stopped(error.to_string())),
            Err(_) => {
                return Ok(StagedReplacement::Stopped(
                    "Arr ownership lookup timed out.".into(),
                ));
            }
        }
        Ok(StagedReplacement::Waiting)
    }
}

pub(crate) fn status(item: Uuid, row: &RegrabIntent) -> Option<crate::regrabs::Status> {
    let progress: Progress = serde_json::from_str(&row.payload).ok()?;
    let command_id = match &progress.phase {
        Phase::ImportPending { command, .. } => *command,
        _ => None,
    };
    let (stage, observation) = match progress.phase {
        Phase::Prepared => (
            "staged_preparing",
            "Checking for a qualifying replacement.".into(),
        ),
        Phase::Queued(_) => (
            "staged_queued",
            "Waiting for the staged download and full video read.".into(),
        ),
        Phase::Verified { .. } => (
            "staged_verified",
            "Verified the candidate; checking the current pointer before import.".into(),
        ),
        Phase::ImportPending { .. } => (
            "staged_import_pending",
            "Waiting for the exact replacement pointer to appear.".into(),
        ),
        Phase::Replaced { .. } => ("replaced", "Verified staged replacement imported.".into()),
        Phase::Stopped(reason) => ("staged_stopped", reason),
        Phase::ImportUnconfirmed(reason) => ("staged_import_unconfirmed", reason),
    };
    Some(crate::regrabs::Status {
        item,
        arr_id: progress.arr.to_string(),
        stage: stage.into(),
        revision: row.revision,
        command_id,
        created_at: row.created_at,
        updated_at: row.updated_at,
        terminal: row.terminal,
        abandoned: false,
        observed_at: Some(row.updated_at),
        observation: Some(observation),
    })
}

pub(crate) fn replacement_path(row: &RegrabIntent) -> Option<String> {
    let progress: Progress = serde_json::from_str(&row.payload).ok()?;
    match progress.phase {
        Phase::Replaced { path } if row.terminal => Some(path),
        _ => None,
    }
}

/// Run one pass at a time, independently of Health and even if the original
/// item vanishes during Arr's import. Every mutation is journaled first.
pub(crate) async fn run(admin: Arc<Admin>) {
    let mut tick = tokio::time::interval(Duration::from_secs(15));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = admin.cancel.cancelled() => return,
            _ = tick.tick() => {}
        }
        let pass = async {
            let rows = admin
                .queue
                .db()
                .staged_regrab_intents(now_ms() - 15_000)
                .await?;
            if let Some((item, row)) = rows.into_iter().next() {
                advance(&admin, item, row).await?;
            }
            anyhow::Ok(())
        };
        tokio::select! {
            () = admin.cancel.cancelled() => return,
            result = pass => if result.is_err() {
                tracing::warn!(reason = "journal pass failed", "staged Arr replacement paused");
            },
        }
    }
}

fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            write!(hex, "{byte:02x}").expect("formatting into String cannot fail");
            hex
        })
}

fn arr_identity(arr: &Arr) -> String {
    digest(format!("{:?} {}", arr.profile, arr.url.trim_end_matches('/')).as_bytes())
}

fn valid_relative(path: &Path) -> bool {
    !path.as_os_str().is_empty()
        && path
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
}

fn arr_path(root: &LibraryDir, local: &Path) -> Option<String> {
    let relative = local.strip_prefix(&root.path).ok()?;
    valid_relative(relative).then(|| {
        Path::new(root.arr_path())
            .join(relative)
            .to_string_lossy()
            .into_owned()
    })
}

async fn prepare(admin: &Admin, item: &Item, retry: Option<&RegrabIntent>) -> anyhow::Result<()> {
    let db = admin.queue.db();
    let settings = admin.config.read().await.settings().clone();
    ensure!(
        Path::new(&settings.imports.strm_dir).is_absolute(),
        "Staged replacement needs an absolute STRM handoff directory shared with Arr."
    );
    let staging = Path::new(&settings.imports.strm_dir);
    ensure!(
        settings
            .imports
            .library_dirs
            .iter()
            .all(|root| !staging.starts_with(&root.path)),
        "The STRM handoff directory must be outside the managed Arr libraries."
    );
    let links = db
        .catalogue_links(
            None,
            None,
            Some(item.id.0),
            false,
            "",
            u32::from(MAX_LINKS) + 1,
        )
        .await?;
    ensure!(
        links.len() <= usize::from(MAX_LINKS),
        "Too many library pointers to identify one Arr owner."
    );
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let mut matches = Vec::new();
    for link in &links {
        let Some(root) = settings
            .imports
            .library_dirs
            .iter()
            .find(|r| r.path == link.root)
        else {
            continue;
        };
        let Some(path) = arr_path(root, Path::new(&link.path)) else {
            continue;
        };
        let resolved = admin
            .library
            .replacement_pointer(link.path.clone(), root.path.clone())
            .await
            .map_err(|()| anyhow::anyhow!("The current library pointer could not be verified."))?;
        if resolved != Some(item.id) {
            continue;
        }
        for arr in crate::app::arr_instances(&settings.arr_instances)
            .into_iter()
            .filter(|a| staged::supports(a.profile))
        {
            if let Some(target) = staged::target_at(&http, &arr, &path).await.map_err(|_| {
                anyhow::anyhow!("A configured Arr could not be checked for ownership.")
            })? && !matches
                .iter()
                .any(|(seen, matched): &(Arr, staged::Target)| {
                    seen.id == arr.id && *matched == target
                })
            {
                matches.push((arr, target));
            }
        }
    }
    let (arr, target) = unique_target(matches)?;
    let source = item
        .meta_blob
        .context("The damaged file has no readable metadata.")?;
    let category = format!("infinidysk-stage-{}", Uuid::new_v4().simple());
    let (_, status) = db
        .health(item.id)
        .await?
        .context("The damaged item disappeared.")?;
    ensure!(
        status.manual_repair && status.state == infinidysk_db::HealthState::Repairing,
        "The manual repair request is no longer active."
    );
    let progress = Progress {
        arr: arr.id,
        arr_identity: arr_identity(&arr),
        target,
        source,
        request: status.repair_request,
        category,
        phase: Phase::Prepared,
    };
    if let Some(row) = retry {
        save(db, item.id, row, &progress).await?;
        return Ok(());
    }
    let scope = format!("{}{}", RegrabIntent::STAGED_SCOPE, item.id.0);
    let _writing = db.write_permit().await;
    db.prepare_regrab(item.id, &scope, &serde_json::to_string(&progress)?)
        .await?;
    Ok(())
}

fn unique_target(mut matches: Vec<(Arr, staged::Target)>) -> anyhow::Result<(Arr, staged::Target)> {
    ensure!(
        matches.len() <= 1,
        "More than one Arr file matches the managed pointers."
    );
    matches
        .pop()
        .context("No current Arr file matches a verified managed pointer.")
}

async fn save(
    db: &Db,
    item: ItemId,
    row: &RegrabIntent,
    progress: &Progress,
) -> anyhow::Result<bool> {
    let _writing = db.write_permit().await;
    let terminal = matches!(
        progress.phase,
        Phase::Replaced { .. } | Phase::Stopped(_) | Phase::ImportUnconfirmed(_)
    );
    Ok(db
        .checkpoint_regrab(
            item,
            &row.scope,
            row.revision,
            &serde_json::to_string(progress)?,
            terminal,
        )
        .await?)
}

async fn advance(admin: &Admin, source_id: ItemId, row: RegrabIntent) -> anyhow::Result<()> {
    let db = admin.queue.db();
    let mut progress: Progress = serde_json::from_str(&row.payload)?;
    if row.terminal {
        return Ok(());
    }
    let result = advance_phase(admin, source_id, &row, &progress).await;
    let phase = match result {
        Ok(Some(phase)) => phase,
        Ok(None) => progress.phase.clone(),
        Err(error) if matches!(progress.phase, Phase::ImportPending { .. }) => {
            Phase::ImportUnconfirmed(error.to_string())
        }
        Err(error) => Phase::Stopped(error.to_string()),
    };
    progress.phase = phase;
    // The import intent was independently committed, so a stale write here cannot
    // replace it or turn an ambiguous external write into a retry.
    save(db, source_id, &row, &progress).await?;
    Ok(())
}

async fn advance_phase(
    admin: &Admin,
    source_id: ItemId,
    row: &RegrabIntent,
    progress: &Progress,
) -> anyhow::Result<Option<Phase>> {
    let db = admin.queue.db();
    let settings = admin.config.read().await.settings().clone();
    let arr = crate::app::arr_instances(&settings.arr_instances)
        .into_iter()
        .find(|a| {
            a.id == progress.arr
                && staged::supports(a.profile)
                && arr_identity(a) == progress.arr_identity
        })
        .context("The staged Arr instance changed or is unavailable.")?;
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    if let Phase::ImportPending {
        item,
        since,
        ref backup,
        command,
    } = progress.phase
    {
        let current = staged::current_target(&http, &arr, progress.target.media).await;
        if let Ok(Some(current)) = &current
            && current.file != progress.target.file
            && pointer_is(admin, &settings.imports.library_dirs, &current.path, item)
                .await
                .is_ok_and(|same| same)
        {
            if let Some(backup) = backup
                && admin
                    .library
                    .settle_replacement_backup(backup.clone(), false)
                    .await
                    .is_err()
            {
                tracing::warn!(item=%source_id.0, reason="original pointer sidecar retained", "staged import was confirmed");
            }
            return Ok(Some(Phase::Replaced {
                path: current.path.clone(),
            }));
        }
        if let Some(command) = command
            && staged::import_finished(&http, &arr, command)
                .await
                .is_ok_and(|finished| finished)
        {
            // Re-read after the command settles. A distinct Arr file might have
            // appeared between the first observation and the terminal reply.
            let current = staged::current_target(&http, &arr, progress.target.media).await;
            if current
                .as_ref()
                .is_ok_and(|f| f.as_ref().is_none_or(|f| f.file == progress.target.file))
                && let Some(backup) = backup
            {
                let restored = admin.library.settle_replacement_backup(backup.clone(), true).await
                    .map_err(|()| anyhow::anyhow!("Arr finished without a verified import. The original pointer backup is retained."))?;
                let reason = if restored {
                    "Arr finished without a verified import. The original library pointer was restored."
                } else {
                    "Arr finished without a verified import. The original library path is still occupied."
                };
                return Ok(Some(Phase::Stopped(reason.into())));
            }
        }
        ensure!(
            now_ms().saturating_sub(since) <= IMPORT_WAIT_MS,
            "Arr did not confirm the staged import. The original pointer backup is retained for inspection."
        );
        return Ok(None);
    }
    ensure!(
        infinidysk_core::experiment("staged-arr-replacement"),
        "Staged replacement is disabled."
    );
    ensure!(
        settings.health.auto_repair,
        "Automatic repair was disabled before staged import."
    );
    let original = db
        .item(source_id)
        .await?
        .context("The damaged file was removed.")?;
    ensure!(
        original.meta_blob == Some(progress.source),
        "The damaged source changed while replacement was staged."
    );
    ensure!(
        original.health_state == infinidysk_db::HealthState::Repairing,
        "The damaged file is no longer awaiting repair."
    );
    match progress.phase {
        Phase::Prepared => enqueue_candidate(admin, &http, &arr, progress, &original)
            .await
            .map(Some),
        Phase::Queued(job) | Phase::Verified { job, .. } => {
            import_candidate(admin, &http, &arr, progress, &original, (row, job)).await
        }
        _ => Ok(None),
    }
}

async fn enqueue_candidate(
    admin: &Admin,
    http: &reqwest::Client,
    arr: &Arr,
    progress: &Progress,
    original: &Item,
) -> anyhow::Result<Phase> {
    let db = admin.queue.db();
    let package = digest(progress.category.as_bytes());
    let intent = migration_intent(&package, "staged-replacement")?;
    if let Some(receipt) = db.migration_submission(&intent).await? {
        return Ok(Phase::Queued(JobId(receipt.job_id)));
    }
    check_target(admin, http, arr, progress, original.id).await?;
    let folder = original
        .path
        .split('/')
        .nth(3)
        .context("The damaged source has no download folder.")?;
    let release = tokio::time::timeout(
        Duration::from_secs(90),
        staged::candidate(http, arr, &progress.target, folder),
    )
    .await
    .context("The staged candidate lookup timed out.")?
    .map_err(|_| anyhow::anyhow!("Arr could not list verified replacement candidates."))?
    .context("No distinct release meets the Arr's profile restrictions.")?;
    ensure!(
        !release.title.contains(['/', '\\']) && !release.title.chars().any(char::is_control),
        "Arr returned an invalid candidate name."
    );
    let fetched = crate::fetch::Fetcher::new()?
        .fetch(&release.url)
        .await
        .map_err(|_| anyhow::anyhow!("The staged replacement NZB could not be fetched."))?;
    if let Some(blob) = original.nzb_blob {
        let old = db
            .blob(blob)
            .await?
            .context("The original NZB could not be verified.")?;
        let old = infinidysk_core::blob::decode_nzb(&old)?;
        let new = infinidysk_queue::nzb::decompress(&fetched.body)?;
        ensure!(
            infinidysk_queue::nzb::parse(&old)?.content_hash()
                != infinidysk_queue::nzb::parse(&new)?.content_hash(),
            "The staged NZB contains the original source."
        );
    }
    let file_name = format!("{}.nzb", release.title);
    let submitted = admin
        .queue
        .enqueue_migration(
            &Submission {
                file_name: &file_name,
                category: &progress.category,
                priority: 0,
                post_processing: 0,
            },
            &package,
            "staged-replacement",
            &fetched.body,
        )
        .await
        .map_err(|_| {
            anyhow::anyhow!("The staged target could not be queued as distinct content.")
        })?;
    Ok(Phase::Queued(JobId(submitted.job_id)))
}

async fn import_candidate(
    admin: &Admin,
    http: &reqwest::Client,
    arr: &Arr,
    progress: &Progress,
    original: &Item,
    staged_job: (&RegrabIntent, JobId),
) -> anyhow::Result<Option<Phase>> {
    let (row, job) = staged_job;
    let source_id = original.id;
    let db = admin.queue.db();
    let Some(history) = db.history_entry(job).await? else {
        ensure!(
            db.queue_contains(job).await?,
            "The staged download disappeared from the queue."
        );
        return Ok(None);
    };
    ensure!(
        history.status == JobStatus::Completed && history.category == progress.category,
        "The distinct staged download did not complete."
    );
    let dir = db
        .item(
            history
                .download_dir
                .context("The staged job has no files.")?,
        )
        .await?
        .context("The staged job folder was removed.")?;
    let candidate = only_video(db, &dir).await?;
    ensure!(
        candidate.id != source_id
            && candidate.nzb_blob.is_some()
            && candidate.nzb_blob != original.nzb_blob,
        "The staged download has the damaged source identity."
    );
    let size = candidate
        .size
        .filter(|n| *n > 0 && *n <= MAX_FILE_BYTES)
        .context("The staged file is outside the verification size limit.")?;
    let folder = history
        .storage
        .context("The staged job has no Arr-visible handoff.")?;
    let handoffs = db.job_handoffs(job, candidate.id).await?;
    let [handoff] = handoffs.as_slice() else {
        anyhow::bail!("The staged file has no unique STRM handoff.");
    };
    let path = handoff.path.as_str();
    ensure!(
        handoff.size.is_none()
            && Path::new(path)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("strm"))
            && Path::new(path)
                .strip_prefix(&folder)
                .is_ok_and(valid_relative),
        "The staged handoff is outside the verified download folder."
    );
    check_handoff(admin, candidate.id, &folder, path).await?;
    let revision = admin.vfs.cache_key(&candidate).await?.revision().to_owned();
    if let Phase::Verified {
        item,
        revision: expected,
        ..
    } = &progress.phase
    {
        ensure!(
            *item == candidate.id && *expected == revision,
            "The staged video changed after verification."
        );
    } else {
        if admin.vfs.foreground_pending() {
            return Ok(None);
        }
        verify(admin, &candidate, size).await?;
        let current = db
            .item(candidate.id)
            .await?
            .context("The staged file was removed.")?;
        ensure!(
            admin.vfs.cache_key(&current).await?.revision() == revision,
            "The staged video changed during verification."
        );
        return Ok(Some(Phase::Verified {
            job,
            item: candidate.id,
            revision,
        }));
    }
    let _publication = admin.health.mutation_gate().read_owned().await;
    let Some(_hold) = admin.vfs.sessions().try_repair(source_id) else {
        return Ok(None);
    };
    check_target(admin, http, arr, progress, source_id).await?;
    let plan = staged::import_preview(http, arr, &progress.target, &folder, path)
        .await
        .map_err(|_| anyhow::anyhow!("Arr could not inspect the staged handoff."))?
        .context("Arr did not approve the exact staged file for this media.")?;
    check_target(admin, http, arr, progress, source_id).await?;
    let current = db
        .item(candidate.id)
        .await?
        .context("The staged file was removed.")?;
    ensure!(
        admin.vfs.cache_key(&current).await?.revision() == revision,
        "The staged file changed after verification."
    );

    check_handoff(admin, candidate.id, &folder, path).await?;
    let backup = backup_original(admin, progress, original.id, job).await?;
    check_target(admin, http, arr, progress, source_id).await?;
    let mut intent = Progress {
        phase: Phase::ImportPending {
            item: candidate.id,
            since: now_ms(),
            backup: Some(backup),
            command: None,
        },
        ..progress.clone()
    };
    if save(db, source_id, row, &intent).await? {
        // An HTTP failure can be a lost response. Only observation may settle this
        // checkpoint. Never replay a manual import against the original file.
        if let Ok(command) = staged::import(http, arr, plan).await {
            if let Phase::ImportPending {
                command: accepted, ..
            } = &mut intent.phase
            {
                *accepted = Some(command);
            }
            if let Some(saved) = db.regrab_intent(source_id).await?
                && saved.scope == row.scope
                && saved.revision == row.revision + 1
            {
                save(db, source_id, &saved, &intent).await?;
            }
        } else {
            tracing::warn!(item=%source_id.0, reason="manual import acknowledgement uncertain", "waiting to observe staged replacement");
        }
    }
    Ok(None)
}

async fn backup_original(
    admin: &Admin,
    progress: &Progress,
    item: ItemId,
    job: JobId,
) -> anyhow::Result<crate::library::ReplacementBackup> {
    let settings = admin.config.read().await.settings().clone();
    let mut roots = settings.imports.library_dirs.iter().filter_map(|root| {
        crate::library::local(std::slice::from_ref(root), &progress.target.path)
            .map(|path| (root, path))
    });
    let (root, path) = roots
        .next()
        .context("The original pointer is outside managed libraries.")?;
    ensure!(
        roots.next().is_none(),
        "The original library path maps to more than one folder."
    );
    admin
        .library
        .backup_replacement_pointer(
            root.path.clone(),
            path,
            item,
            format!("infinidysk-stage-{}", job.0),
        )
        .await
        .map_err(|()| {
            anyhow::anyhow!("The original library pointer could not be backed up safely.")
        })
}

async fn check_handoff(
    admin: &Admin,
    item: ItemId,
    folder: &str,
    path: &str,
) -> anyhow::Result<()> {
    let resolved = admin
        .library
        .replacement_pointer(path.to_owned(), folder.to_owned())
        .await
        .map_err(|()| anyhow::anyhow!("The staged handoff could not be verified."))?;
    ensure!(
        resolved == Some(item),
        "The staged handoff no longer resolves to the verified item."
    );
    Ok(())
}

async fn only_video(db: &Db, dir: &Item) -> anyhow::Result<Item> {
    let mut folders = vec![dir.id];
    let mut candidate = None;
    let mut visited = 0;
    while let Some(parent) = folders.pop() {
        let children = db.children(parent).await?;
        visited += children.len();
        ensure!(visited <= 4096, "Too many entries in the staged download.");
        for file in children {
            if file.kind == ItemKind::Directory {
                folders.push(file.id);
            } else if media::is_video(&file.name) {
                ensure!(
                    candidate.is_none(),
                    "The staged download has more than one video."
                );
                candidate = Some(file);
            }
        }
    }
    candidate.context("The staged download has no video.")
}

async fn verify(admin: &Admin, item: &Item, size: u64) -> anyhow::Result<()> {
    let mut reader = admin
        .vfs
        .open_warming(item, 1, Some(1))
        .await
        .map_err(|_| anyhow::anyhow!("The staged video could not be opened."))?
        .take(size + 1);
    let read = tokio::time::timeout(
        Duration::from_mins(60),
        tokio::io::copy(&mut reader, &mut tokio::io::sink()),
    )
    .await
    .context("Staged verification timed out.")?
    .map_err(|_| anyhow::anyhow!("The staged video could not be read in full."))?;
    drop(reader);
    ensure!(
        read == size,
        "The staged video size changed during verification."
    );
    Ok(())
}

async fn check_target(
    admin: &Admin,
    http: &reqwest::Client,
    arr: &Arr,
    progress: &Progress,
    original: ItemId,
) -> anyhow::Result<()> {
    let settings = admin.config.read().await.settings().clone();
    ensure!(
        crate::app::arr_instances(&settings.arr_instances)
            .iter()
            .any(|current| current == arr),
        "The configured Arr changed during staged replacement."
    );
    ensure!(
        admin
            .queue
            .db()
            .health(original)
            .await?
            .is_some_and(|(item, status)| item.meta_blob == Some(progress.source)
                && status.state == infinidysk_db::HealthState::Repairing
                && status.repair_request == progress.request),
        "The damaged source or repair request changed during staged replacement."
    );
    ensure!(
        admin
            .health
            .repair_allowed(original, Some(progress.target.path.clone()))
            .await?,
        "The Arr path no longer permits replacement."
    );
    let current = staged::current_target(http, arr, progress.target.media)
        .await
        .map_err(|_| anyhow::anyhow!("The current Arr target could not be verified."))?;
    ensure!(
        current.as_ref() == Some(&progress.target),
        "The current Arr file changed during staged replacement."
    );
    ensure!(
        pointer_is(
            admin,
            &settings.imports.library_dirs,
            &progress.target.path,
            original
        )
        .await?,
        "The original pointer no longer resolves to the damaged source."
    );
    Ok(())
}

async fn pointer_is(
    admin: &Admin,
    roots: &[LibraryDir],
    path: &str,
    item: ItemId,
) -> anyhow::Result<bool> {
    let mut candidates = roots.iter().filter_map(|root| {
        crate::library::local(std::slice::from_ref(root), path).map(|local: PathBuf| (root, local))
    });
    let Some((root, local)) = candidates.next() else {
        return Ok(false);
    };
    if candidates.next().is_some() {
        return Ok(false);
    }
    let resolved = admin
        .library
        .replacement_pointer(local.to_string_lossy().into_owned(), root.path.clone())
        .await
        .map_err(|()| anyhow::anyhow!("The managed library pointer could not be read."))?;
    Ok(resolved == Some(item))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn uncertain_dispatch_is_claimed_once_and_hidden_from_legacy_observation() {
        let db = Db::connect("sqlite::memory:").await.expect("database");
        let source = ItemId::new();
        let scope = format!("{}{}", RegrabIntent::STAGED_SCOPE, source.0);
        let mut progress = Progress {
            arr: Uuid::new_v4(),
            arr_identity: "fixture".into(),
            target: staged::Target {
                file: 7,
                media: 1,
                path: "/library/fixture.mkv".into(),
            },
            source: BlobId::new(),
            request: 2,
            category: "infinidysk-stage-fixture".into(),
            phase: Phase::Queued(JobId::new()),
        };
        let row = db
            .prepare_regrab(
                source,
                &scope,
                &serde_json::to_string(&progress).expect("payload"),
            )
            .await
            .expect("stage");
        progress.phase = Phase::ImportPending {
            item: ItemId::new(),
            since: now_ms(),
            backup: None,
            command: None,
        };
        assert!(
            save(&db, source, &row, &progress)
                .await
                .expect("first dispatch")
        );
        assert!(
            !save(&db, source, &row, &progress)
                .await
                .expect("stale dispatch")
        );
        assert_eq!(
            db.regrab_intents(i64::MAX, false, 10)
                .await
                .expect("legacy list")
                .len(),
            0
        );
        let resumed = db
            .staged_regrab_intents(i64::MAX)
            .await
            .expect("staged list");
        assert_eq!(resumed.len(), 1);
        let resumed: Progress = serde_json::from_str(&resumed[0].1.payload).expect("stored intent");
        assert!(matches!(resumed.phase, Phase::ImportPending { .. }));
    }

    #[test]
    fn two_current_arr_matches_do_not_choose_an_owner() {
        let target = staged::Target {
            file: 7,
            media: 1,
            path: "/library/fixture.strm".into(),
        };
        let make_arr = || Arr {
            id: Uuid::new_v4(),
            name: "fixture".into(),
            profile: infinidysk_arr::Profile::Sonarr,
            url: "http://fixture.test".into(),
            api_key: "placeholder-arr-key".into(),
        };
        let candidates = vec![(make_arr(), target.clone()), (make_arr(), target)];
        assert_eq!(
            unique_target(candidates)
                .expect_err("ambiguous Arrs")
                .to_string(),
            "More than one Arr file matches the managed pointers."
        );
    }

    #[test]
    fn only_managed_relative_paths_can_name_arr_targets() {
        let root = LibraryDir {
            path: "/local".into(),
            arr_path: "/arr".into(),
        };
        assert_eq!(
            arr_path(&root, Path::new("/local/fixture.mkv")).as_deref(),
            Some("/arr/fixture.mkv")
        );
        assert_eq!(
            arr_path(&root, Path::new("/local/../elsewhere/fixture.mkv")),
            None
        );
        assert_eq!(arr_path(&root, Path::new("/other/fixture.mkv")), None);
        assert!(is_staged_category("Infinidysk-STAGE-fixture"));
        assert!(!is_staged_category("infinidysk-stage"));
    }
}

#[cfg(test)]
mod sab_tests {
    use super::*;
    use infinidysk_db::{HistoryEntry, HistoryQuery};

    #[tokio::test]
    async fn staged_jobs_do_not_count_in_sab_history_or_bulk_removal() {
        let db = Db::connect("sqlite::memory:").await.expect("database");
        let staged = JobId::new();
        let regular = JobId::new();
        for (id, category) in [(regular, "tv"), (staged, "infinidysk-stage-fixture")] {
            db.add_history(
                &HistoryEntry {
                    id,
                    category: category.into(),
                    created_at: 10,
                    file_name: "fixture.nzb".into(),
                    job_name: "fixture".into(),
                    status: JobStatus::Failed,
                    total_bytes: 0,
                    download_seconds: 0,
                    fail_message: None,
                    download_dir: None,
                    nzb_blob: None,
                    storage: None,
                },
                &[],
                &[],
            )
            .await
            .expect("history");
        }
        let (entries, total) = db
            .sab_history_page(&HistoryQuery::default())
            .await
            .expect("page");
        assert_eq!(total, 1);
        assert_eq!(entries[0].0.id, regular);
        assert!(db.is_staged_download(staged).await.expect("staged job"));
        assert_eq!(
            db.sab_history_ids(true).await.expect("failed ids"),
            [regular]
        );
        assert_eq!(db.history_ids(false).await.expect("all ids").len(), 2);
    }
}
