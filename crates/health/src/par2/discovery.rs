//! Original-NZB source discovery. Names are only probe hints; imported proofs and
//! exact article IDs bind damaged sources. A damaged span without an imported
//! proof also needs a unique decoded length and prefix hash match.
use super::{
    Budget, Error, MAX_ARTICLE, MAX_ARTICLES, MAX_PATCH, MAX_RECOVERY, MAX_RELEASE, Pause, Plan,
    Scratch, Source,
};
use futures_util::{StreamExt as _, stream};
use infinidysk_core::{Par2Proof, Segment, Segments};
use infinidysk_nntp::{Body, BodyExpectation, Client, Lane, Workload};
use infinidysk_par2::{
    File,
    fork_repair::{MetadataReader, RecoverySet},
};
use md5::{Digest as _, Md5};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;

const MAX_POSTS: usize = 512;

/// One original posted file. A hint can prioritize scanning but never bind a source.
pub struct Posted {
    pub ids: Vec<String>,
    pub recovery_hint: bool,
}
/// Proof retained by the imported item, including an exact contiguous article-ID
/// span from a whole source or archive volume. No file name supplies this authority.
pub struct Anchor {
    pub proof: Par2Proof,
    pub ids: Vec<String>,
}
#[derive(Clone, Copy)]
pub struct DiscoveryBudget {
    pub execution: Budget,
    pub requests: usize,
    /// Time allowed for recovery metadata and source-prefix binding.
    pub binding_timeout: Duration,
    /// Returned decoded bytes, not provider wire bytes. An unknown BODY reserves
    /// `MAX_ARTICLE` until its complete response proves the actual decoded length.
    pub read_bytes: u64,
}
impl Default for DiscoveryBudget {
    fn default() -> Self {
        Self {
            execution: Budget::default(),
            requests: MAX_ARTICLES,
            binding_timeout: Duration::from_secs(120),
            read_bytes: 4 * MAX_RELEASE + 2 * MAX_RECOVERY as u64 + MAX_PATCH as u64,
        }
    }
}
#[derive(Clone, Copy)]
struct Span {
    offset: u64,
    length: u32,
}
struct Captured {
    post: Posted,
    spans: Vec<Option<Span>>,
    length: Option<u64>,
    whole: Option<[u8; 16]>,
    first: Option<[u8; 16]>,
    recovery: bool,
}
struct Probe {
    spans: Vec<Option<Span>>,
    missing: Vec<bool>,
    length: Option<u64>,
    whole: Md5,
    complete: bool,
    prefix: Vec<u8>,
    reader: Option<MetadataReader>,
    hint: bool,
    scanned: usize,
}
impl Probe {
    fn new(post: &Posted) -> Self {
        Self {
            spans: vec![None; post.ids.len()],
            missing: vec![false; post.ids.len()],
            length: None,
            whole: Md5::new(),
            complete: true,
            prefix: Vec::new(),
            reader: None,
            hint: post.recovery_hint,
            scanned: 0,
        }
    }

    fn needs_prefix(&self) -> bool {
        self.complete && self.prefix_hash().is_none()
    }

    fn prefix_hash(&self) -> Option<[u8; 16]> {
        self.length
            .filter(|n| self.prefix.len() as u64 == (*n).min(16 << 10))
            .map(|_| Md5::digest(&self.prefix).into())
    }

    fn use_geometry(&mut self, geometry: &Segments) {
        self.complete = false;
        let mut offset = 0;
        for (span, segment) in self.spans.iter_mut().zip(&geometry.items) {
            *span = Some(Span {
                offset,
                length: segment.size,
            });
            offset += u64::from(segment.size);
        }
    }

    fn capture(self, post: Posted, recovery: bool) -> Captured {
        let first = self.prefix_hash();
        Captured {
            post,
            spans: self.spans,
            length: self.length,
            whole: self.complete.then(|| self.whole.finalize().into()),
            first,
            recovery,
        }
    }

    fn push(&mut self, index: usize, body: &Body, cancel: &CancellationToken) -> Result<(), Error> {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if body.data.is_empty()
            || body.data.len() > MAX_ARTICLE
            || body.file_size > MAX_RELEASE
            || body
                .offset
                .checked_add(body.data.len() as u64)
                .is_none_or(|end| end > body.file_size)
            || self.length.is_some_and(|length| length != body.file_size)
        {
            return Err(Error::Binding);
        }
        self.length = Some(body.file_size);
        self.spans[index] = Some(Span {
            offset: body.offset,
            length: u32::try_from(body.data.len()).map_err(|_| Error::Budget)?,
        });
        if self.complete {
            self.whole.update(&body.data);
        }
        if body.offset == self.prefix.len() as u64 && self.prefix.len() < 16 << 10 {
            let take = ((16 << 10) - self.prefix.len()).min(body.data.len());
            self.prefix.extend_from_slice(&body.data[..take]);
        }
        if self.reader.is_none() && (self.hint || body.data.starts_with(b"PAR2\0PKT")) {
            self.reader = Some(MetadataReader::new(None, MAX_RECOVERY)?);
        }
        if let Some(reader) = &mut self.reader {
            self.scanned = self
                .scanned
                .checked_add(body.data.len())
                .filter(|n| *n <= MAX_RECOVERY)
                .ok_or(Error::Budget)?;
            reader.push(&body.data, || cancel.is_cancelled())?;
        }
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        Ok(())
    }
}
impl Captured {
    fn matches(&self, ids: &[String]) -> bool {
        contains(&self.post.ids, ids)
    }
    fn geometry(&self, known_length: Option<u64>) -> Result<Option<Segments>, Error> {
        let Some(length) = self.length.or(known_length) else {
            return Ok(None);
        };
        let mut spans = self.spans.clone();
        for i in 0..spans.len() {
            if spans[i].is_some() {
                continue;
            }
            let start = if i == 0 {
                0
            } else if let Some(previous) = spans[i - 1] {
                previous.offset + u64::from(previous.length)
            } else {
                return Ok(None);
            };
            let end = if i + 1 == spans.len() {
                length
            } else if let Some(next) = spans[i + 1] {
                next.offset
            } else {
                return Ok(None);
            };
            let Some(size) = end
                .checked_sub(start)
                .filter(|n| *n > 0 && *n <= MAX_ARTICLE as u64)
            else {
                return Ok(None);
            };
            spans[i] = Some(Span {
                offset: start,
                length: u32::try_from(size).map_err(|_| Error::Budget)?,
            });
        }
        let mut offset = 0;
        let mut items = Vec::with_capacity(spans.len());
        let mut missing = Vec::new();
        for (i, (span, id)) in spans.into_iter().zip(&self.post.ids).enumerate() {
            let Some(span) = span else {
                return Ok(None);
            };
            if span.offset != offset {
                return Ok(None);
            }
            offset += u64::from(span.length);
            if self.spans[i].is_none() {
                missing.push(u32::try_from(i).map_err(|_| Error::Budget)?);
            }
            items.push(Segment {
                id: id.clone(),
                size: span.length,
                fallbacks: vec![],
            });
        }
        if offset != length {
            return Ok(None);
        }
        Ok(Some(Segments {
            items,
            sizes_trusted: true,
            missing,
            corrupt: vec![],
        }))
    }
}
fn contains(post: &[String], anchor: &[String]) -> bool {
    let Some(first) = anchor.first() else {
        return false;
    };
    post.iter()
        .position(|id| id == first)
        .is_some_and(|at| post.get(at..at + anchor.len()) == Some(anchor))
}
fn proof(set: &RecoverySet, file: &File) -> Result<Par2Proof, Error> {
    Ok(Par2Proof {
        file_length: file.length,
        file_md5: file.hash,
        md5_16k: file.hash_16k,
        file_id: file.id,
        set_id: Some(set.id()),
        slice_size: u32::try_from(set.slice_size()).map_err(|_| Error::Budget)?,
        slice_md5: file.slices.iter().map(|s| s.md5).collect(),
        slice_crc32: file.slices.iter().map(|s| s.crc32).collect(),
    })
}
fn accepts(set: &RecoverySet, anchors: &[Anchor]) -> bool {
    anchors.iter().all(|anchor| {
        let p = &anchor.proof;
        set.files()
            .iter()
            .find(|file| file.id == p.file_id)
            .is_some_and(|file| {
                p.file_length == file.length
                    && p.file_md5 == file.hash
                    && p.md5_16k == file.hash_16k
                    && u64::from(p.slice_size) == set.slice_size() as u64
                    && p.slice_md5.len() == file.slices.len()
                    && p.slice_crc32.len() == file.slices.len()
                    && p.slice_md5
                        .iter()
                        .zip(&file.slices)
                        .all(|(hash, slice)| *hash == slice.md5)
                    && p.slice_crc32
                        .iter()
                        .zip(&file.slices)
                        .all(|(crc, slice)| *crc == slice.crc32)
            })
    })
}
fn compatible(first: &RecoverySet, next: &RecoverySet) -> bool {
    first.slice_size() == next.slice_size()
        && first.files().len() == next.files().len()
        && first.files().iter().zip(next.files()).all(|(a, b)| {
            a.id == b.id
                && a.length == b.length
                && a.hash == b.hash
                && a.hash_16k == b.hash_16k
                && a.slices == b.slices
        })
}
fn preflight(
    posts: &[Posted],
    anchors: &[Anchor],
    source_spans: &[Vec<String>],
    trusted: &[Segments],
    budget: DiscoveryBudget,
    buffered: bool,
) -> Result<usize, Error> {
    if posts.is_empty()
        || posts.len() > MAX_POSTS
        || !(1..=64).contains(&(anchors.len() + source_spans.len()))
        || trusted.len() > 64
        || budget.requests == 0
        || budget.requests > MAX_ARTICLES
        || budget.binding_timeout.is_zero()
        || budget.read_bytes < MAX_ARTICLE as u64
    {
        return Err(Error::Budget);
    }
    let mut ids = BTreeSet::new();
    let mut heap = 3 * MAX_ARTICLE + (16 << 20);
    // Allow up to one length bucket and one bound-source entry per post.
    if buffered {
        heap += posts.len() * 128;
    }
    let mut scratch_memory = 0usize;
    for post in posts {
        if post.ids.is_empty() {
            return Err(Error::Binding);
        }
        for id in &post.ids {
            if id.is_empty() || id.len() > 4096 || !ids.insert(id.as_str()) {
                return Err(Error::Binding);
            }
            // Input, captured spans, missing flags, final copies and lookup nodes.
            heap = heap
                .checked_add(
                    3 * (id.capacity() + std::mem::size_of::<String>())
                        + 128
                        + std::mem::size_of::<bool>(),
                )
                .ok_or(Error::Budget)?;
            if buffered {
                scratch_memory = scratch_memory
                    .checked_add(Scratch::index_cost(id))
                    .ok_or(Error::Budget)?;
            }
            if ids.len() > MAX_ARTICLES
                || heap.saturating_add(scratch_memory) > budget.execution.reconstruction.memory
            {
                return Err(Error::Budget);
            }
        }
    }
    for span in anchors.iter().map(|anchor| &anchor.ids).chain(source_spans) {
        if span.is_empty() || !posts.iter().any(|post| contains(&post.ids, span)) {
            return Err(Error::Binding);
        }
        heap = heap
            .checked_add(
                span.iter()
                    .map(|id| id.capacity() + std::mem::size_of::<String>())
                    .sum::<usize>(),
            )
            .ok_or(Error::Budget)?;
    }
    for anchor in anchors {
        heap = heap
            .checked_add(
                anchor.proof.slice_md5.capacity() * 16 + anchor.proof.slice_crc32.capacity() * 4,
            )
            .ok_or(Error::Budget)?;
    }
    for geometry in trusted {
        if !geometry.sizes_trusted
            || geometry.items.is_empty()
            || geometry.items.len() > MAX_ARTICLES
            || geometry.items.iter().any(|segment| {
                segment.id.is_empty() || segment.size == 0 || segment.size as usize > MAX_ARTICLE
            })
        {
            return Err(Error::Binding);
        }
        heap = heap
            .checked_add(
                geometry.items.capacity() * std::mem::size_of::<Segment>()
                    + geometry
                        .items
                        .iter()
                        .map(|segment| segment.id.capacity())
                        .sum::<usize>(),
            )
            .ok_or(Error::Budget)?;
    }
    if heap.saturating_add(scratch_memory) > budget.execution.reconstruction.memory {
        return Err(Error::Budget);
    }
    Ok(scratch_memory)
}
/// Discover original-NZB ranges and bind a repair plan without mutating health,
/// storage or Arr. Prefix binding and full geometry validation have independent
/// deadlines. Unavailable providers or limits do not prove irreparable damage.
pub async fn discover(
    client: Arc<Client>,
    posts: Vec<Posted>,
    anchors: Vec<Anchor>,
    budget: DiscoveryBudget,
    cancel: CancellationToken,
) -> Result<Plan, Error> {
    discover_with_spans(client, posts, anchors, Vec::new(), budget, cancel).await
}

/// Bind damaged spans to the original posted files and verify their geometry.
pub async fn discover_with_spans(
    client: Arc<Client>,
    posts: Vec<Posted>,
    anchors: Vec<Anchor>,
    source_spans: Vec<Vec<String>>,
    budget: DiscoveryBudget,
    cancel: CancellationToken,
) -> Result<Plan, Error> {
    discover_with_geometry(
        client,
        posts,
        anchors,
        source_spans,
        Vec::new(),
        budget,
        cancel,
    )
    .await
}

/// Stored geometry is reusable only when the entire original post and verified
/// prefix agree. Execution still checks all provider responses against it.
pub async fn discover_with_geometry(
    client: Arc<Client>,
    posts: Vec<Posted>,
    anchors: Vec<Anchor>,
    source_spans: Vec<Vec<String>>,
    trusted: Vec<Segments>,
    budget: DiscoveryBudget,
    cancel: CancellationToken,
) -> Result<Plan, Error> {
    discover_plan(
        client,
        DiscoveryInput {
            posts,
            anchors,
            source_spans,
            trusted,
        },
        budget,
        cancel,
        None,
        Pause::default(),
    )
    .await
}

pub struct DiscoveryInput {
    pub posts: Vec<Posted>,
    pub anchors: Vec<Anchor>,
    pub source_spans: Vec<Vec<String>>,
    pub trusted: Vec<Segments>,
}

/// Keep checked BODYs across discovery and execution in one anonymous local
/// file. Only the returned verified article proof can authorize publication.
pub async fn discover_buffered(
    client: Arc<Client>,
    input: DiscoveryInput,
    budget: DiscoveryBudget,
    cancel: CancellationToken,
    file: std::fs::File,
    available_bytes: u64,
) -> Result<Plan, Error> {
    discover_buffered_with_pause(
        client,
        input,
        budget,
        cancel,
        file,
        available_bytes,
        Pause::default(),
    )
    .await
}

/// Run buffered discovery with the same foreground gate used by execution.
pub async fn discover_buffered_with_pause(
    client: Arc<Client>,
    input: DiscoveryInput,
    budget: DiscoveryBudget,
    cancel: CancellationToken,
    file: std::fs::File,
    available_bytes: u64,
    pause: Pause,
) -> Result<Plan, Error> {
    discover_plan(
        client,
        input,
        budget,
        cancel,
        Some(Scratch::new(file, available_bytes)),
        pause,
    )
    .await
}

async fn discover_plan(
    client: Arc<Client>,
    input: DiscoveryInput,
    budget: DiscoveryBudget,
    cancel: CancellationToken,
    scratch: Option<Scratch>,
    pause: Pause,
) -> Result<Plan, Error> {
    let DiscoveryInput {
        mut posts,
        anchors,
        source_spans,
        trusted,
    } = input;
    let token = cancel.child_token();
    let _cancel = token.clone().drop_guard();
    let mut reads = DiscoveryReads {
        client,
        lane: Lane::default(),
        budget,
        cancel: token.clone(),
        scratch,
        pause: pause.clone(),
    };
    let (mut recovery, mut captures, pending, anchors, source_spans, trusted) =
        Pause::timeout(&pause, budget.binding_timeout, async {
            let token_check = token.clone();
            let buffered = reads.scratch.is_some();
            let (posts, anchors, source_spans, trusted, scratch_memory) =
                tokio::task::spawn_blocking(move || {
                    if token_check.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let scratch_memory =
                        preflight(&posts, &anchors, &source_spans, &trusted, budget, buffered)?;
                    posts.sort_by_key(|post| !post.recovery_hint);
                    Ok::<_, Error>((posts, anchors, source_spans, trusted, scratch_memory))
                })
                .await
                .map_err(|_| Error::Worker)??;
            reads.budget.execution.reconstruction.memory -= scratch_memory;
            let anchors: Arc<[Anchor]> = anchors.into();
            let mut recovery = RecoveryDiscovery::default();
            let mut captures = Vec::new();
            let mut pending = Vec::new();
            let (hinted, other): (Vec<_>, Vec<_>) =
                posts.into_iter().partition(|post| post.recovery_hint);
            let mut recovery_bytes = 0u64;
            let mut hinted_probes = Vec::with_capacity(hinted.len());
            for post in hinted {
                let mut probe = Probe::new(&post);
                probe = reads.scan(&post, 0..1, probe, None).await?;
                recovery_bytes = recovery_bytes
                    .checked_add(probe.length.unwrap_or(0))
                    .filter(|n| *n <= MAX_RECOVERY as u64)
                    .ok_or(Error::Budget)?;
                hinted_probes.push((post, probe));
            }
            for (post, mut probe) in hinted_probes {
                let next = post.ids.len();
                if next > 1 {
                    probe = reads.scan(&post, 1..next, probe, None).await?;
                }
                if probe.reader.is_some() {
                    captures.push(
                        recovery
                            .record(
                                post,
                                probe,
                                anchors.clone(),
                                !source_spans.is_empty(),
                                &token,
                            )
                            .await?,
                    );
                } else {
                    pending.push((post, probe, next));
                }
            }
            for post in other {
                let mut probe = Probe::new(&post);
                let mut next = 0;
                while next < post.ids.len() && probe.reader.is_none() && probe.needs_prefix() {
                    probe = reads.scan(&post, next..next + 1, probe, None).await?;
                    next += 1;
                }
                if probe.reader.is_some() {
                    probe = reads.scan(&post, next..post.ids.len(), probe, None).await?;
                    next = post.ids.len();
                }
                if probe.reader.is_some() {
                    captures.push(
                        recovery
                            .record(
                                post,
                                probe,
                                anchors.clone(),
                                !source_spans.is_empty(),
                                &token,
                            )
                            .await?,
                    );
                } else {
                    pending.push((post, probe, next));
                }
            }
            if let Some(set) = &recovery.set {
                for span in &source_spans {
                    let (_, probe, _) = pending
                        .iter()
                        .find(|(post, _, _)| contains(&post.ids, span))
                        .ok_or(Error::Binding)?;
                    match_prefix(set, probe.length, probe.prefix_hash())?;
                }
            }
            Ok::<_, Error>((recovery, captures, pending, anchors, source_spans, trusted))
        })
        .await
        .ok_or(Error::DiscoveryTimeout)??;

    Pause::timeout(&pause, Duration::from_mins(28), async {
        let mut source_bytes = 0u64;
        let maximum = reads.budget.execution.reconstruction.missing;
        let early = reads.scratch.is_some();
        if early && let Some(set) = &recovery.set {
            check_candidates(
                set,
                captures.len() + pending.len(),
                captures
                    .iter()
                    .map(|capture| capture.length)
                    .chain(pending.iter().map(|(_, probe, _)| probe.length)),
            )?;
        }
        let mut counted = BTreeSet::new();
        let mut missing = 0usize;
        for (post, mut probe, next) in pending {
            let exact = trusted.iter().find(|segments| {
                segments
                    .items
                    .iter()
                    .map(|segment| &segment.id)
                    .eq(&post.ids)
            });
            let geometry = exact.filter(|geometry| {
                next < post.ids.len()
                    && recovery.set.as_ref().is_some_and(|set| {
                        match_prefix(set, probe.length, probe.prefix_hash()).is_ok()
                    })
                    && contains_verified_geometry(&probe, geometry, &source_spans, &post.ids)
            });
            let mut damage = recovery.set.as_ref().filter(|_| early).and_then(|set| {
                let file = required_source(set, &post, &probe, &anchors, &source_spans)?;
                counted.insert(file.id).then(|| Damage {
                    length: file.length,
                    slice: set.slice_size() as u64,
                    maximum,
                    missing,
                    trusted: geometry.is_some(),
                    ..Damage::default()
                })
            });
            // When staging bodies, fetch unprobed articles in geometry's bounded
            // batch instead of leaving serial cache misses for slice inspection.
            if reads.scratch.is_some() || geometry.is_none() {
                probe = reads
                    .scan(&post, next..post.ids.len(), probe, damage.as_mut())
                    .await?;
                if let Some(damage) = damage {
                    missing = damage.missing;
                }
            }
            if probe.reader.is_none()
                && let Some(geometry) = geometry
                && contains_verified_geometry(&probe, geometry, &source_spans, &post.ids)
            {
                probe.use_geometry(geometry);
            }
            if probe.reader.is_some() {
                captures.push(
                    recovery
                        .record(
                            post,
                            probe,
                            anchors.clone(),
                            !source_spans.is_empty(),
                            &token,
                        )
                        .await?,
                );
                continue;
            }
            source_bytes = source_bytes
                .checked_add(probe.length.unwrap_or(0))
                .filter(|n| *n <= MAX_RELEASE)
                .ok_or(Error::Budget)?;
            captures.push(probe.capture(post, false));
        }
        let set = recovery.set.ok_or(Error::Binding)?;
        let budget = reads.budget;
        let mut plan = tokio::task::spawn_blocking(move || {
            bind(set, &captures, &anchors, &source_spans, budget, &token)
        })
        .await
        .map_err(|_| Error::Worker)??;
        plan.scratch = reads.scratch;
        plan.pause = reads.pause;
        Ok(plan)
    })
    .await
    .ok_or(Error::GeometryTimeout)?
}

#[derive(Default)]
struct RecoveryDiscovery {
    set: Option<RecoverySet>,
    bytes: u64,
}

impl RecoveryDiscovery {
    async fn record(
        &mut self,
        post: Posted,
        mut probe: Probe,
        anchors: Arc<[Anchor]>,
        require_unique: bool,
        cancel: &CancellationToken,
    ) -> Result<Captured, Error> {
        self.bytes = self
            .bytes
            .checked_add(probe.length.unwrap_or(0))
            .filter(|n| *n <= MAX_RECOVERY as u64)
            .ok_or(Error::Budget)?;
        let stop = cancel.clone();
        let mut chosen = self.set.take();
        let (capture, chosen) = tokio::task::spawn_blocking(move || {
            let reader = probe.reader.take().ok_or(Error::Binding)?;
            let set = match reader.finish(|| stop.is_cancelled()) {
                Ok(set) => Some(set),
                Err(infinidysk_par2::fork_repair::Error::Invalid(_)) => None,
                Err(error) => return Err(Error::from(error)),
            };
            if let Some(set) = set
                && accepts(&set, &anchors)
            {
                if let Some(old) = &chosen {
                    if (old.id() == set.id() && !compatible(old, &set))
                        || (require_unique && old.id() != set.id())
                    {
                        return Err(Error::Binding);
                    }
                } else {
                    chosen = Some(set);
                }
            }
            Ok::<_, Error>((probe.capture(post, true), chosen))
        })
        .await
        .map_err(|_| Error::Worker)??;
        self.set = chosen;
        Ok(capture)
    }
}

struct DiscoveryReads {
    client: Arc<Client>,
    lane: Lane,
    budget: DiscoveryBudget,
    cancel: CancellationToken,
    scratch: Option<Scratch>,
    pause: Pause,
}

impl DiscoveryReads {
    async fn scan(
        &mut self,
        post: &Posted,
        indices: std::ops::Range<usize>,
        mut probe: Probe,
        mut damage: Option<&mut Damage>,
    ) -> Result<Probe, Error> {
        let mut next = indices.start;
        if let Some(damage) = &mut damage {
            damage.advance(&probe, next, &self.cancel)?;
        }
        while next < indices.end {
            let width = usize::try_from((self.budget.read_bytes / MAX_ARTICLE as u64).min(2))
                .map_err(|_| Error::Budget)?
                .min(self.budget.requests)
                .min(indices.end - next);
            if width == 0 {
                return Err(Error::Budget);
            }
            self.budget.requests -= width;
            self.budget.read_bytes -= width as u64 * MAX_ARTICLE as u64;
            let (client, lane, cancel, pause) =
                (&self.client, self.lane, &self.cancel, &self.pause);
            let mut batch = stream::iter(next..next + width)
                .map(|index| async move {
                    pause.ready(cancel).await?;
                    let result = tokio::select! {
                        () = cancel.cancelled() => return Err(Error::Cancelled),
                        result = client.body_checked_in_lane(
                            &post.ids[index], lane, Workload::Health, BodyExpectation::default()
                        ) => result,
                    };
                    Ok((index, result))
                })
                .buffered(width);
            while let Some(result) = batch.next().await {
                let (index, result) = result?;
                match result {
                    Ok(body) => {
                        let stop = self.cancel.clone();
                        let body_len = body.data.len() as u64;
                        let (updated, body) = tokio::task::spawn_blocking(move || {
                            probe.push(index, &body, &stop)?;
                            Ok::<_, Error>((probe, body))
                        })
                        .await
                        .map_err(|_| Error::Worker)??;
                        probe = updated;
                        if let Some(scratch) = &mut self.scratch {
                            scratch.record(&post.ids[index], Some(&body)).await?;
                        }
                        self.budget.read_bytes += MAX_ARTICLE as u64 - body_len;
                    }
                    Err(
                        error @ (infinidysk_nntp::Error::NotFound
                        | infinidysk_nntp::Error::CrcMismatch { .. }
                        | infinidysk_nntp::Error::Yenc(_)),
                    ) => {
                        if matches!(error, infinidysk_nntp::Error::NotFound) {
                            probe.missing[index] = true;
                            self.budget.read_bytes += MAX_ARTICLE as u64;
                        }
                        if let Some(scratch) = &mut self.scratch {
                            scratch.record(&post.ids[index], None).await?;
                        }
                        probe.complete = false;
                    }
                    Err(error) => return Err(Error::Provider(error)),
                }
            }
            next += width;
            if let Some(damage) = &mut damage {
                damage.advance(&probe, next, &self.cancel)?;
            }
        }
        Ok(probe)
    }
}

/// A valid binding uses a separate posting for each nonempty source. An
/// unknown length can still cover any of the remaining length deficits.
fn check_candidates(
    set: &RecoverySet,
    posts: usize,
    lengths: impl Iterator<Item = Option<u64>>,
) -> Result<(), Error> {
    let mut required = BTreeMap::new();
    let mut deficit = 0usize;
    for file in set.files().iter().filter(|file| file.length != 0) {
        deficit += 1;
        if deficit > posts {
            return Err(Error::Binding);
        }
        *required.entry(file.length).or_insert(0usize) += 1;
    }
    let mut unknown = 0;
    for length in lengths {
        match length {
            None => unknown += 1,
            Some(length) => {
                if let Some(count) = required.get_mut(&length)
                    && *count > 0
                {
                    *count -= 1;
                    deficit -= 1;
                }
            }
        }
    }
    if unknown < deficit {
        return Err(Error::Binding);
    }
    Ok(())
}

/// Every successful binding for this file must use this posting. Even when a
/// prefix binding takes precedence, bind still requires all imported ID spans.
fn required_source<'a>(
    set: &'a RecoverySet,
    post: &Posted,
    probe: &Probe,
    anchors: &[Anchor],
    source_spans: &[Vec<String>],
) -> Option<&'a File> {
    if let Some(anchor) = anchors
        .iter()
        .find(|anchor| contains(&post.ids, &anchor.ids))
    {
        return set.files().iter().find(|file| {
            file.id == anchor.proof.file_id
                && file.length != 0
                && probe.length.is_none_or(|length| length == file.length)
        });
    }
    if source_spans.iter().any(|span| contains(&post.ids, span)) {
        return match_prefix(set, probe.length, probe.prefix_hash()).ok();
    }
    None
}

/// Walk checked spans once, closing gaps with the next observed offset or the
/// bound file length. Trusted geometry can split adjacent gaps, but until all
/// received BODYs agree with it, only count the bytes bounded by observations.
#[derive(Default)]
struct Damage {
    length: u64,
    slice: u64,
    maximum: usize,
    missing: usize,
    trusted: bool,
    next: usize,
    end: u64,
    gap: usize,
    confirmed: bool,
    last_slice: Option<u64>,
    stopped: bool,
}

impl Damage {
    fn advance(
        &mut self,
        probe: &Probe,
        upto: usize,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.stopped || probe.length.is_some_and(|length| length != self.length) {
            return Ok(());
        }
        for index in self.next..upto {
            if let Some(span) = probe.spans[index] {
                self.close_gap(span.offset);
                self.end = span.offset + u64::from(span.length);
                self.stopped |= self.end > self.length;
                if self.stopped {
                    break;
                }
            } else {
                self.confirmed = probe.missing[index] && (self.gap == 0 || self.confirmed);
                self.gap += 1;
                if !self.trusted && self.gap > 1 {
                    if self.confirmed {
                        return Err(Error::Binding);
                    }
                    self.stopped = true;
                    break;
                }
            }
        }
        self.next = upto;
        if !self.stopped && upto == probe.spans.len() {
            self.close_gap(self.length);
        }
        if self.missing > self.maximum {
            return Err(Error::MissingLimit {
                observed: self.missing,
                maximum: self.maximum,
            });
        }
        Ok(())
    }

    fn close_gap(&mut self, offset: u64) {
        let Some(bytes) = offset.checked_sub(self.end) else {
            self.stopped = true;
            return;
        };
        if offset > self.length
            || bytes < self.gap as u64
            || bytes > self.gap as u64 * MAX_ARTICLE as u64
        {
            self.stopped = true;
            return;
        }
        if self.gap != 0 && self.confirmed {
            let first = (self.end / self.slice).max(self.last_slice.map_or(0, |last| last + 1));
            let last = (offset - 1) / self.slice;
            if first <= last {
                self.missing += usize::try_from(last - first + 1)
                    .expect("a gap within the bound file fits its PAR2 slice count");
                self.last_slice = Some(last);
            }
        }
        self.gap = 0;
    }
}

fn match_prefix(
    set: &RecoverySet,
    length: Option<u64>,
    prefix: Option<[u8; 16]>,
) -> Result<&File, Error> {
    let mut files = set.files().iter().filter(|file| {
        file.length != 0 && length == Some(file.length) && prefix == Some(file.hash_16k)
    });
    let file = files.next().ok_or(Error::Binding)?;
    if files.next().is_some() {
        return Err(Error::Binding);
    }
    Ok(file)
}

fn contains_verified_geometry(
    probe: &Probe,
    geometry: &Segments,
    source_spans: &[Vec<String>],
    ids: &[String],
) -> bool {
    if !source_spans.iter().any(|span| contains(ids, span)) || probe.length != Some(geometry.size())
    {
        return false;
    }
    let mut offset = 0u64;
    geometry
        .items
        .iter()
        .zip(&probe.spans)
        .all(|(segment, span)| {
            let agrees = segment.size != 0
                && span.is_none_or(|span| span.offset == offset && span.length == segment.size);
            offset += u64::from(segment.size);
            agrees
        })
}

fn bind_spans(
    set: &RecoverySet,
    captures: &[Captured],
    source_spans: &[Vec<String>],
) -> Result<BTreeMap<[u8; 16], usize>, Error> {
    let mut bound = BTreeMap::new();
    for span in source_spans {
        // Preflight makes an article ID unique across all posts.
        let (index, capture) = captures
            .iter()
            .enumerate()
            .find(|(_, capture)| !capture.recovery && capture.matches(span))
            .ok_or(Error::Binding)?;
        let file = match_prefix(set, capture.length, capture.first)?;
        if capture.whole.is_some_and(|hash| hash != file.hash)
            || bound.insert(file.id, index).is_some_and(|old| old != index)
        {
            return Err(Error::Binding);
        }
    }
    Ok(bound)
}

fn bind(
    set: RecoverySet,
    captures: &[Captured],
    anchors: &[Anchor],
    source_spans: &[Vec<String>],
    mut budget: DiscoveryBudget,
    cancel: &CancellationToken,
) -> Result<Plan, Error> {
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let mut sources = Vec::with_capacity(set.files().len());
    let mut used = BTreeSet::new();
    let span_bindings = bind_spans(&set, captures, source_spans)?;
    for file in set.files() {
        let proof = proof(&set, file)?;
        if file.length == 0 {
            sources.push(Source {
                segments: Segments::default(),
                proof,
            });
            continue;
        }
        let anchored: Vec<_> = anchors
            .iter()
            .filter(|anchor| anchor.proof.file_id == file.id)
            .collect();
        let matching: Vec<_> = captures
            .iter()
            .enumerate()
            .filter(|(index, capture)| {
                !used.contains(index)
                    && match span_bindings.get(&file.id) {
                        Some(bound) => {
                            index == bound
                                && anchored.iter().all(|anchor| capture.matches(&anchor.ids))
                        }
                        None if anchored.is_empty() => {
                            capture.whole == Some(file.hash)
                                && capture.first == Some(file.hash_16k)
                                && capture.length == Some(file.length)
                        }
                        None => {
                            anchored.iter().all(|anchor| capture.matches(&anchor.ids))
                                && capture.length.is_none_or(|n| n == file.length)
                        }
                    }
            })
            .collect();
        if matching.len() != 1 {
            return Err(Error::Binding);
        }
        let (index, capture) = matching[0];
        used.insert(index);
        let segments = capture.geometry(Some(file.length))?.ok_or(Error::Binding)?;
        sources.push(Source { segments, proof });
    }
    let volumes = captures
        .iter()
        .filter(|capture| capture.recovery)
        .filter_map(|capture| capture.geometry(None).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    budget.execution.requests = budget.execution.requests.min(budget.requests);
    budget.execution.read_bytes = budget.execution.read_bytes.min(budget.read_bytes);
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    if budget.execution.requests == 0 || budget.execution.read_bytes == 0 {
        return Err(Error::Budget);
    }
    Plan::new(set, sources, volumes, budget.execution)
}
