//! Bounded, incremental PAR2 reconstruction. Filesystem/provider I/O and publication
//! belong to the caller. Packet IDs are opaque; packet hashes and slice checksums
//! establish integrity, as required by the PAR 2.0 specification.
mod inspect;
pub use inspect::Inspection;
mod reader;
mod verify;
pub use reader::{MetadataReader, RecoveryReader};
pub use verify::{Verification, VerifiedRepair};

use super::{
    FILE_DESC, File, HEADER, IFSC, Id, Index, MAGIC, MAIN, Packet, RECOVERY, RescanBudget,
    SMALL_PACKET, build,
};
use crate::repair::{self, Input, OwnedRecovery, Rank, Repair};
use md5::{Digest as _, Md5};
use std::collections::{BTreeMap, BTreeSet};
const MAX_INPUT: usize = 32768;
const MAX_SLICE: usize = 32 << 20;
const MAX_METADATA: usize = 16 << 20;
const MAX_SCAN: usize = 512 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("invalid PAR2 repair metadata: {0}")]
    Invalid(&'static str),
    #[error("PAR2 repair exceeds its memory, slice or scan budget")]
    Budget,
    #[error("not enough independent recovery slices")]
    Recovery,
    #[error("source slice does not match PAR2 checksums")]
    Source,
    #[error("reconstructed slice does not match PAR2 checksums")]
    Verification,
    #[error("PAR2 reconstruction has not received every present slice")]
    Incomplete,
    #[error("PAR2 reconstruction cancelled")]
    Cancelled,
}
#[derive(Clone, Copy, Debug)]
pub struct Location {
    pub file: usize,
    pub local: usize,
    pub length: usize,
}
#[derive(Clone)]
pub struct RecoverySet {
    id: Id,
    slice_size: usize,
    files: Vec<File>,
    locations: Vec<Location>,
    heap: usize,
}
impl RecoverySet {
    /// Reads checksum-valid core packets. Duplicate conflicting core packets and
    /// incomplete recoverable-file descriptions cannot become reconstruction input.
    pub fn read(buf: &[u8], wanted: Option<Id>) -> Result<Self, Error> {
        if buf.len() > MAX_METADATA {
            return Err(Error::Budget);
        }
        let packets: Vec<_> =
            packets(buf, MAX_METADATA.max(MAX_SLICE + 68)).collect::<Result<_, _>>()?;
        let main = packets
            .iter()
            .find(|p| p.kind == MAIN && p.body.len() >= 12 && wanted.is_none_or(|id| p.set == id))
            .ok_or(Error::Invalid("main packet unavailable"))?;
        let id = main.set;
        let mut unique: BTreeMap<([u8; 16], Id), &[u8]> = BTreeMap::new();
        for packet in packets.iter().filter(|p| p.set == id) {
            if ![MAIN.as_slice(), FILE_DESC, IFSC].contains(&packet.kind) {
                continue;
            }
            let key = if packet.kind == MAIN {
                id
            } else {
                packet
                    .body
                    .get(..16)
                    .and_then(|b| b.try_into().ok())
                    .ok_or(Error::Invalid("short core packet"))?
            };
            let kind = packet
                .kind
                .try_into()
                .map_err(|_| Error::Invalid("packet type"))?;
            if unique
                .insert((kind, key), packet.body)
                .is_some_and(|old| old != packet.body)
            {
                return Err(Error::Invalid("conflicting core packets"));
            }
            if packet.kind == IFSC && !(packet.body.len() - 16).is_multiple_of(20) {
                return Err(Error::Invalid("incomplete slice checksums"));
            }
        }
        let size = u64::from_le_bytes(main.body[..8].try_into().expect("fixed header"));
        let slice_size = usize::try_from(size).map_err(|_| Error::Budget)?;
        if slice_size == 0 || !slice_size.is_multiple_of(4) || slice_size > MAX_SLICE {
            return Err(Error::Budget);
        }
        let count = u32::from_le_bytes(main.body[8..12].try_into().expect("fixed header")) as usize;
        let (ids, tail) = main.body[12..].as_chunks::<16>();
        if !tail.is_empty()
            || count == 0
            || count > ids.len()
            || count > MAX_INPUT
            || ids.iter().collect::<BTreeSet<_>>().len() != ids.len()
        {
            return Err(Error::Invalid("recoverable file order"));
        }
        let selected: Vec<_> = packets.into_iter().filter(|p| p.set == id).collect();
        let mut index = Index::default();
        build(&mut index, &selected);
        let mut indexed: BTreeMap<_, _> = index
            .files
            .into_iter()
            .map(|file| (file.id, file))
            .collect();
        let mut files = Vec::new();
        let mut locations = Vec::new();
        let mut heap = 0usize;
        let mut padding = repair::MAX_PADDING_BYTES;
        for wanted in &ids[..count] {
            let file = indexed
                .remove(wanted)
                .ok_or(Error::Invalid("file description unavailable"))?;
            let slices = usize::try_from(file.length.div_ceil(size)).map_err(|_| Error::Budget)?;
            if slices != file.slices.len() {
                return Err(Error::Invalid("slice checksums unavailable"));
            }
            if slices > MAX_INPUT - locations.len() {
                return Err(Error::Budget);
            }
            // At most the final slice of each source is padded. Admit this
            // checksum work before the census or the final verification pass.
            let tail = file.length % size;
            if tail != 0 {
                padding = padding.checked_sub(size - tail).ok_or(Error::Budget)?;
            }
            for local in 0..slices {
                let remaining =
                    file.length - u64::try_from(local).map_err(|_| Error::Budget)? * size;
                locations.push(Location {
                    file: files.len(),
                    local,
                    length: usize::try_from(remaining.min(size)).map_err(|_| Error::Budget)?,
                });
            }
            heap = heap
                .checked_add(
                    file.name.len() + file.slices.len() * std::mem::size_of::<super::Slice>(),
                )
                .ok_or(Error::Budget)?;
            files.push(file);
        }
        if locations.is_empty() {
            return Err(Error::Invalid("empty recovery set"));
        }
        heap = heap
            .checked_add(files.capacity() * std::mem::size_of::<File>())
            .and_then(|heap| {
                heap.checked_add(locations.capacity() * std::mem::size_of::<Location>())
            })
            .ok_or(Error::Budget)?;
        Ok(Self {
            id,
            slice_size,
            files,
            locations,
            heap,
        })
    }
    /// Heap retained by the parsed recovery descriptors and source-slice locations.
    #[must_use]
    pub const fn retained_bytes(&self) -> usize {
        self.heap
    }
    #[must_use]
    pub const fn id(&self) -> Id {
        self.id
    }
    #[must_use]
    pub const fn slice_size(&self) -> usize {
        self.slice_size
    }
    #[must_use]
    pub fn files(&self) -> &[File] {
        &self.files
    }
    #[must_use]
    pub fn locations(&self) -> &[Location] {
        &self.locations
    }
}

/// Only checksum-valid, exact-set, exact-length packets construct this value.
#[derive(Clone)]
pub struct Recovery {
    set: Id,
    exponent: u32,
    data: Vec<u8>,
}
impl Recovery {
    #[must_use]
    pub const fn exponent(&self) -> u32 {
        self.exponent
    }
}
/// Bounded buffer adapter; a streaming transport may pass bounded packet windows.
/// `memory` accounts for the supplied buffer and retained recovery payloads together.
pub fn recovery_packets(
    buf: &[u8],
    set: Id,
    slice_size: usize,
    limit: usize,
    memory: usize,
) -> Result<Vec<Recovery>, Error> {
    if buf.len() > MAX_SCAN
        || buf.len() > memory
        || !(1..=64).contains(&limit)
        || slice_size == 0
        || slice_size > MAX_SLICE
    {
        return Err(Error::Budget);
    }
    let mut bytes = buf
        .len()
        .checked_add(limit * std::mem::size_of::<Recovery>())
        .filter(|bytes| *bytes <= memory)
        .ok_or(Error::Budget)?;
    let mut out = Vec::with_capacity(limit);
    for packet in packets(buf, MAX_METADATA.max(slice_size + 68)) {
        let packet = packet?;
        if packet.set != set || packet.kind != RECOVERY || packet.body.len() != slice_size + 4 {
            continue;
        }
        bytes = bytes
            .checked_add(slice_size)
            .filter(|b| *b <= memory)
            .ok_or(Error::Budget)?;
        out.push(Recovery {
            set,
            exponent: u32::from_le_bytes(packet.body[..4].try_into().expect("fixed exponent")),
            data: packet.body[4..].to_vec(),
        });
        if out.len() == limit {
            break;
        }
    }
    Ok(out)
}
fn packets(buf: &[u8], max_frame: usize) -> impl Iterator<Item = Result<Packet<'_>, Error>> {
    let mut at = 0;
    let mut rescan = RescanBudget::default();
    let mut accepted = 0;
    std::iter::from_fn(move || {
        loop {
            let start = buf.get(at..)?.windows(8).position(|p| p == MAGIC)? + at;
            at = start + 1;
            let header = buf.get(start..start + HEADER)?;
            let Ok(len) = usize::try_from(u64::from_le_bytes(
                header[8..16].try_into().expect("fixed length"),
            )) else {
                continue;
            };
            if len < HEADER || !len.is_multiple_of(4) || len > max_frame {
                continue;
            }
            let Some(frame) = start.checked_add(len).and_then(|end| buf.get(start..end)) else {
                continue;
            };
            let large = len > SMALL_PACKET;
            if large && !rescan.admit(start + len, len) {
                continue;
            }
            if <Id>::from(Md5::digest(&frame[32..])) != header[16..32] {
                if large {
                    rescan.record_failure(len);
                }
                continue;
            }
            if accepted >= 131_072 {
                at = buf.len();
                return Some(Err(Error::Budget));
            }
            accepted += 1;
            at = start + len;
            return Some(Ok(Packet {
                set: header[32..48].try_into().expect("fixed set"),
                kind: &header[48..64],
                body: &frame[HEADER..],
            }));
        }
    })
}

#[derive(Clone, Copy)]
pub struct Limits {
    pub missing: usize,
    pub memory: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            missing: 8,
            memory: 256 << 20,
        }
    }
}
pub use repair::Recovered;

/// The fork keeps its streamed row admission and ordered source readback while
/// delegating rank selection, slice verification and reconstruction to the PAR2 solver.
pub struct Reconstructor {
    set_id: Id,
    size: usize,
    input_count: usize,
    missing: Vec<usize>,
    inputs: Vec<Input>,
    workspace: usize,
    state: Option<Reconstruction>,
    next: usize,
}

enum Reconstruction {
    Collecting {
        rank: Rank<'static>,
        rows: Vec<OwnedRecovery>,
    },
    Solving(Repair<'static>),
}

impl Reconstructor {
    pub fn new(set: &RecoverySet, missing: &[usize], limits: Limits) -> Result<Self, Error> {
        if missing.is_empty()
            || missing.windows(2).any(|p| p[0] >= p[1])
            || missing.last().is_some_and(|&i| i >= set.locations.len())
        {
            return Err(Error::Invalid("missing slice order"));
        }
        let count = missing.len();
        let workspace = Self::workspace(set, count, limits)?;
        let mut inputs = repair::reserved(set.locations.len())?;
        inputs.extend(set.locations.iter().map(|at| Input {
            length: at.length,
            checksum: set.files[at.file].slices[at.local],
        }));
        let rank = Rank::from_indices(missing.to_vec().into())?;
        Ok(Self {
            set_id: set.id,
            size: set.slice_size,
            input_count: inputs.len(),
            missing: missing.to_vec(),
            inputs,
            workspace,
            state: Some(Reconstruction::Collecting {
                rank,
                rows: repair::reserved(count)?,
            }),
            next: 0,
        })
    }

    /// Admit the metadata and solver workspace before requesting recovery bodies.
    pub fn workspace(set: &RecoverySet, count: usize, limits: Limits) -> Result<usize, Error> {
        if count == 0 || count > limits.missing || count > 64 {
            return Err(Error::Budget);
        }
        // The source descriptor, input table and recovery framing stay live beside
        // the solver. Rank collection ends before the solver allocates its matrix.
        let workspace = limits
            .memory
            .checked_sub(set.heap + (2 << 20))
            .and_then(|bytes| bytes.checked_sub(2 * set.slice_size))
            .and_then(|bytes| bytes.checked_sub(set.locations.len() * size_of::<Input>()))
            .and_then(|bytes| bytes.checked_sub(count * 2 * size_of::<usize>()))
            .ok_or(Error::Budget)?;
        let required = Repair::workspace_for(set.slice_size, set.locations.len(), count)
            .ok_or(Error::Budget)?;
        if required > workspace {
            return Err(Error::Budget);
        }
        Ok(workspace)
    }

    #[must_use]
    pub fn ready(&self) -> bool {
        match &self.state {
            Some(Reconstruction::Collecting { rank, .. }) => rank.full(),
            Some(Reconstruction::Solving(_)) => true,
            None => false,
        }
    }

    pub fn offer(&mut self, recovery: Recovery) -> Result<bool, Error> {
        self.offer_cancellable(recovery, || false)
    }

    pub fn offer_cancellable(
        &mut self,
        recovery: Recovery,
        cancelled: impl Fn() -> bool,
    ) -> Result<bool, Error> {
        let Some(Reconstruction::Collecting { rank, rows }) = self.state.as_mut() else {
            return Err(Error::Invalid("recovery arrived after reduction"));
        };
        if recovery.set != self.set_id || recovery.data.len() != self.size {
            return Err(Error::Invalid("recovery geometry"));
        }
        if let Some(previous) = rows
            .iter()
            .find(|row| row.exponent() % 65_535 == recovery.exponent % 65_535)
        {
            for (left, right) in previous.data().chunks(8192).zip(recovery.data.chunks(8192)) {
                let failure = if cancelled() {
                    Some(Error::Cancelled)
                } else if left != right {
                    Some(Error::Invalid("conflicting recovery slices"))
                } else {
                    None
                };
                if let Some(error) = failure {
                    self.state = None;
                    return Err(error);
                }
            }
            return Ok(false);
        }
        if !rank.add_exponent(recovery.exponent, &cancelled)? {
            return Ok(false);
        }
        rows.push(OwnedRecovery {
            set: recovery.set,
            exponent: recovery.exponent,
            data: recovery.data,
        });
        Ok(true)
    }

    fn solver(&mut self, cancelled: &impl Fn() -> bool) -> Result<Repair<'static>, Error> {
        match self.state.take().ok_or(Error::Invalid("failed attempt"))? {
            Reconstruction::Solving(solver) => Ok(solver),
            Reconstruction::Collecting { rank, rows } if rank.full() => {
                drop(rank);
                Repair::from_rows(
                    self.size,
                    std::mem::take(&mut self.inputs).into(),
                    self.missing.clone().into(),
                    rows,
                    self.workspace,
                    cancelled,
                )
                .map_err(Error::from)
            }
            Reconstruction::Collecting { .. } => Err(Error::Recovery),
        }
    }

    pub fn present(
        &mut self,
        index: usize,
        data: &[u8],
        cancelled: impl Fn() -> bool,
    ) -> Result<(), Error> {
        let mut solver = self.solver(&cancelled)?;
        self.skip_missing();
        if index != self.next {
            return Err(Error::Invalid("source slice order"));
        }
        // State stays empty on failure or panic, including a failed checksum.
        solver
            .feed(index, data, cancelled)
            .map_err(|err| match err {
                repair::Error::Slice { .. } => Error::Source,
                other => other.into(),
            })?;
        self.next += 1;
        self.state = Some(Reconstruction::Solving(solver));
        Ok(())
    }

    fn skip_missing(&mut self) {
        while self.missing.binary_search(&self.next).is_ok() {
            self.next += 1;
        }
    }

    pub fn finish(mut self, cancelled: impl Fn() -> bool) -> Result<Vec<Recovered>, Error> {
        if self.state.is_none() {
            return Err(Error::Invalid("failed attempt"));
        }
        self.skip_missing();
        if self.next != self.input_count {
            return Err(Error::Incomplete);
        }
        self.solver(&cancelled)?
            .finish(cancelled)
            .map_err(|err| match err {
                repair::Error::Slice { .. } => Error::Verification,
                other => other.into(),
            })
    }
}

impl From<repair::Error> for Error {
    fn from(error: repair::Error) -> Self {
        match error {
            repair::Error::Memory { .. } | repair::Error::Allocation => Self::Budget,
            repair::Error::Cancelled => Self::Cancelled,
            repair::Error::InsufficientRecovery => Self::Recovery,
            repair::Error::Incomplete { .. } => Self::Incomplete,
            repair::Error::Invalid(reason) => Self::Invalid(reason),
            _ => Self::Invalid("unexpected reconstruction result"),
        }
    }
}
