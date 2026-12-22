//! Conservative cached lead for every foreground reader, including handle gaps.
//! Positions are evidence of where to retain bytes, never watched-progress evidence.
use infinidysk_core::ItemId;
use infinidysk_db::{Db, now_ms};
use infinidysk_native_cache::{BLOCK, BLOCK_BYTES, Coverage};
use infinidysk_vfs::Vfs;
use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};
const RATE: u64 = 12_500_000;
const MINIMUM_MS: u64 = 600_000;
const RETAIN_MS: i64 = 120_000;
const CHECK_MS: i64 = 5_000;
#[derive(Clone, Copy)]
pub(super) struct Frontier {
    pub offset: u64,
    pub size: u64,
}

#[derive(Default)]
pub(super) struct Snapshot {
    pub protected: HashSet<ItemId>,
    pub frontiers: HashMap<ItemId, Frontier>,
}

#[derive(Default)]
pub(super) struct Lead {
    checked: Option<i64>,
    snapshot: Snapshot,
}
fn ms(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}
fn short(position: Option<u64>, seen: i64, now: i64, size: u64, ranges: &[Coverage]) -> bool {
    let Some(position) = position.filter(|p| *p <= size) else {
        return true;
    };
    let end = ranges
        .iter()
        .find(|r| r.start <= position && r.end > position)
        .map_or(position, |r| r.end.min(size));
    if end == size {
        return false;
    }
    let age = now.saturating_sub(seen).cast_unsigned();
    let needed = RATE.saturating_mul(MINIMUM_MS.saturating_add(age)) / 1000;
    end.saturating_sub(position) < needed
}
/// Extend the cached range that serves the reader. On a cold seek, leave
/// only the block under the read position to foreground playback.
pub(super) fn ahead(position: u64, size: u64, coverage: &[Coverage]) -> Option<u64> {
    const LOOKAHEAD: u64 = 64 * BLOCK;
    let limit = position.saturating_add(LOOKAHEAD).min(size);
    let next_block = (position / BLOCK).saturating_add(1).saturating_mul(BLOCK);
    let end = coverage
        .iter()
        .find(|r| r.start <= position && position < r.end)
        .map_or(next_block, |r| r.end);
    if end >= limit {
        return None;
    }
    // A legacy range can end inside a block. Complete that block unless it
    // contains the current read position, where foreground owns the fill.
    let start = (end / BLOCK * BLOCK).max(next_block);
    (start..limit).step_by(BLOCK_BYTES).find(|&offset| {
        let block_end = offset.saturating_add(BLOCK).min(size);
        !coverage
            .iter()
            .any(|r| r.start <= offset && r.end >= block_end)
    })
}

impl Lead {
    pub(super) async fn refresh(
        &mut self,
        db: &Db,
        vfs: &Vfs,
        positions: &HashMap<(ItemId, u64), u64>,
    ) -> &Snapshot {
        let now = now_ms();
        if self
            .checked
            .is_some_and(|last| now >= last && now - last < CHECK_MS)
        {
            return &self.snapshot;
        }
        self.checked = Some(now);
        self.snapshot = Snapshot::default();
        let reads = vfs.sessions().playback();
        // An incomplete snapshot cannot justify yielding a watched file. On overflow
        // protect every observed item, without NAS reads.
        let mut candidates: HashMap<ItemId, Vec<(Option<u64>, i64)>> = HashMap::new();
        for r in reads {
            let seen = ms(r.closed_at.unwrap_or_else(SystemTime::now));
            if r.closed_at.is_some() && now.saturating_sub(seen) > RETAIN_MS {
                continue;
            }
            candidates
                .entry(r.item)
                .or_default()
                .push(((r.served > 0).then_some(r.position), seen));
        }
        if candidates.len() > 32 || candidates.values().map(Vec::len).sum::<usize>() > 2048 {
            self.snapshot.protected.extend(candidates.keys().copied());
            return &self.snapshot;
        }
        let Some(cache) = vfs.native_cache() else {
            return &self.snapshot;
        };
        for (id, readers) in candidates {
            let coverage = async {
                let item = db.item(id).await.ok().flatten()?;
                let key = vfs.cache_key(&item).await.ok()?;
                let ranges = cache.coverage(&key).await.ok()?;
                Some((key.size(), ranges))
            }
            .await;
            if coverage.as_ref().is_none_or(|(size, ranges)| {
                readers
                    .iter()
                    .any(|(position, seen)| short(*position, *seen, now, *size, ranges))
            }) {
                self.snapshot.protected.insert(id);
            }
            if let Some((size, ranges)) = coverage
                && let Some(&position) = positions.get(&(id, size))
                && let Some(offset) = ahead(position, size, &ranges)
            {
                self.snapshot
                    .frontiers
                    .insert(id, Frontier { offset, size });
            }
        }
        &self.snapshot
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lookahead_extends_contiguous_coverage_before_later_islands() {
        let size = 200 * BLOCK;
        let coverage = [
            Coverage {
                start: 0,
                end: 24 * BLOCK,
            },
            Coverage {
                start: 38 * BLOCK,
                end: 42 * BLOCK,
            },
        ];
        assert_eq!(ahead(20 * BLOCK + 1, size, &coverage), Some(24 * BLOCK));
        assert_eq!(ahead(30 * BLOCK + 1, size, &coverage), Some(31 * BLOCK));
        assert_eq!(ahead(37 * BLOCK + 1, size, &coverage), Some(42 * BLOCK));
        assert_eq!(ahead(38 * BLOCK, size, &coverage), Some(42 * BLOCK));
        assert_eq!(ahead(size - 1, size, &coverage), None);
        assert_eq!(
            ahead(
                0,
                size,
                &[Coverage {
                    start: 0,
                    end: 65 * BLOCK
                }]
            ),
            None
        );
    }

    #[test]
    fn lookahead_uses_whole_blocks_at_partial_legacy_edges() {
        let size = 100 * BLOCK + 10;
        assert_eq!(
            ahead(
                20 * BLOCK,
                size,
                &[Coverage {
                    start: 0,
                    end: 24 * BLOCK + 1,
                }]
            ),
            Some(24 * BLOCK)
        );
        assert_eq!(
            ahead(
                20 * BLOCK,
                size,
                &[Coverage {
                    start: 0,
                    end: 20 * BLOCK + 1,
                }]
            ),
            Some(21 * BLOCK)
        );
        assert_eq!(ahead(99 * BLOCK, size, &[]), Some(100 * BLOCK));
    }

    #[test]
    fn cached_lead_ages_across_bursts_and_unknown_positions_stay_protected() {
        let ranges = vec![Coverage {
            start: 0,
            end: RATE * 660,
        }];
        let size = RATE * 1800;
        assert!(!short(Some(0), 1000, 1000, size, &ranges));
        assert!(short(Some(0), 1000, 62001, size, &ranges));
        assert!(short(None, 1000, 1000, size, &ranges));
        assert!(short(Some(size + 1), 1000, 1000, size, &ranges));
        assert!(short(Some(RATE * 300), 1000, 1000, size, &ranges));
        assert!(!short(
            Some(size - 1),
            1000,
            1000,
            size,
            &[Coverage {
                start: size - 10,
                end: size
            }]
        ));
        assert!(short(
            Some(0),
            1000,
            1000,
            size,
            &[Coverage {
                start: 1,
                end: size
            }]
        ));
    }
}
