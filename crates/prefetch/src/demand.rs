//! Which open readers warming yields to.
//!
//! Warming yields to a reader that waits for data. A reader that pulls one file much
//! faster than any media plays (a copy, a full-file client cache fill, a scan) is a
//! bulk transfer: warming shares the providers with it instead of yielding. An item
//! Plex reports as playing is never bulk, whatever its read rate, because a Plex
//! server behind a full-file client cache also reads at full speed.
use infinidysk_core::ItemId;
use infinidysk_vfs::Playback;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant, SystemTime};

/// Highest media bitrate playback needs (100 Mbit/s), the pace `lead` also assumes.
/// A bulk transfer that slows to this pace counts as playback again.
const PLAYBACK_BYTES_PER_SECOND: u64 = 12_500_000;
/// A transfer must beat this pace to become bulk. The gap above playback pace keeps
/// a player's own buffering, range reopens and catch-up bursts below the limit.
const BULK_BYTES_PER_SECOND: u64 = 20_000_000;
/// Confirm a fast window against up to one preceding window. A catch-up
/// burst can otherwise outlive the stall that caused it in the moving sum.
const WINDOW: Duration = Duration::from_secs(30);
/// Snapshots closer together than this reuse the last classification.
const SAMPLE: Duration = Duration::from_millis(500);

/// One client reading one item. Clients such as rclone reopen a file every chunk, so
/// a reader spans many sessions.
type Key = (String, ItemId);

struct Reader {
    since: Instant,
    /// Bytes served between two snapshots, stamped with the later one.
    samples: VecDeque<(Instant, u64)>,
    bulk: bool,
}

impl Reader {
    const fn new(now: Instant) -> Self {
        Self {
            since: now,
            samples: VecDeque::new(),
            bulk: false,
        }
    }

    /// Returns the bytes served in the last window.
    fn classify(&mut self, now: Instant) -> u64 {
        let start = now.checked_sub(WINDOW).unwrap_or(self.since);
        let history = now.saturating_duration_since(self.since).min(2 * WINDOW);
        let history_start = now.checked_sub(history).unwrap_or(self.since);
        while self
            .samples
            .front()
            .is_some_and(|(at, _)| *at <= history_start)
        {
            self.samples.pop_front();
        }
        let bytes: u64 = self
            .samples
            .iter()
            .rev()
            .take_while(|(at, _)| *at > start)
            .map(|(_, n)| n)
            .sum();
        if self.bulk {
            self.bulk = bytes > PLAYBACK_BYTES_PER_SECOND * WINDOW.as_secs();
        } else if history >= WINDOW && bytes > BULK_BYTES_PER_SECOND * WINDOW.as_secs() {
            let total: u64 = self.samples.iter().map(|(_, n)| n).sum();
            self.bulk =
                u128::from(total) * 1000 > u128::from(BULK_BYTES_PER_SECOND) * history.as_millis();
        }
        bytes
    }
}

#[derive(Default)]
pub(super) struct Demand {
    /// The last snapshot, by monotonic and wall clock.
    sampled: Option<(Instant, SystemTime)>,
    /// Served bytes per session id at the last snapshot.
    served: HashMap<u64, u64>,
    readers: HashMap<Key, Reader>,
    playing: HashSet<ItemId>,
    playing_until: Option<Instant>,
}

impl Demand {
    /// Items Plex verified as playing, trusted until `until`.
    pub(super) fn set_playing(&mut self, items: HashSet<ItemId>, until: Instant) {
        self.playing = items;
        self.playing_until = Some(until);
    }

    fn playing(&self, item: ItemId, now: Instant) -> bool {
        self.playing_until.is_some_and(|until| now < until) && self.playing.contains(&item)
    }

    /// Whether `client` reading `item` is a bulk transfer warming need not yield to.
    pub(super) fn bulk(&self, client: &str, item: ItemId, now: Instant) -> bool {
        !self.playing(item, now)
            && self
                .readers
                .get(&(client.to_owned(), item))
                .is_some_and(|r| r.bulk)
    }

    pub(super) fn due(&self, now: Instant) -> bool {
        self.sampled
            .is_none_or(|(at, _)| now.saturating_duration_since(at) >= SAMPLE)
    }

    /// Takes a snapshot of open and recently closed reads.
    pub(super) fn sample(&mut self, reads: &[Playback], now: Instant, wall: SystemTime) {
        // Bytes from a gap longer than the window would land in a single sample and
        // read as a burst. Start over instead.
        let previous = self
            .sampled
            .filter(|(at, _)| now.saturating_duration_since(*at) <= WINDOW)
            .map(|(_, wall)| wall);
        if previous.is_none() {
            self.readers.clear();
        }
        let mut served = HashMap::with_capacity(reads.len());
        let mut present = HashSet::with_capacity(reads.len());
        for read in reads {
            let base = match self.served.get(&read.id) {
                Some(base) if previous.is_some() => *base,
                // A session that opened before the last snapshot served those bytes
                // at an unknown time: they are not evidence of a recent rate.
                _ if previous.is_none_or(|at| read.opened_at < at) => read.served,
                _ => 0,
            };
            served.insert(read.id, read.served);
            let key = (read.client.clone(), read.item);
            let reader = self
                .readers
                .entry(key.clone())
                .or_insert_with(|| Reader::new(now));
            let bytes = read.served.saturating_sub(base);
            if bytes > 0 {
                reader.samples.push_back((now, bytes));
            }
            present.insert(key);
        }
        self.served = served;
        self.readers.retain(|key, reader| {
            let was = reader.bulk;
            let bytes = reader.classify(now);
            if reader.bulk != was {
                tracing::info!(item=%key.1, bulk=reader.bulk, window_bytes=bytes,
                    window_seconds=WINDOW.as_secs(), "reader classification changed");
            }
            present.contains(key) || !reader.samples.is_empty()
        });
        self.sampled = Some((now, wall));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use infinidysk_vfs::Delivery;
    use uuid::Uuid;

    const MB: u64 = 1_000_000;

    struct Clock {
        start: Instant,
        wall: SystemTime,
    }

    impl Clock {
        fn new() -> Self {
            Self {
                start: Instant::now(),
                wall: SystemTime::UNIX_EPOCH + Duration::from_hours(500_000),
            }
        }
        fn at(&self, ms: u64) -> (Instant, SystemTime) {
            let d = Duration::from_millis(ms);
            (self.start + d, self.wall + d)
        }
    }

    fn read(id: u64, client: &str, item: ItemId, opened: SystemTime, served: u64) -> Playback {
        Playback {
            id,
            item,
            size: 1_000_000_000,
            delivery: Delivery::WebDav,
            client: client.to_owned(),
            player: None,
            opened_at: opened,
            closed_at: None,
            served,
            native_cache_bytes: 0,
            position: served,
        }
    }

    /// Feeds one reader that serves `rate` bytes per second and reopens its session
    /// every 10 s, sampled once a second from second `from` to `to`.
    fn run(demand: &mut Demand, clock: &Clock, item: ItemId, rate: u64, from: u64, to: u64) {
        let reopen_s = 10;
        for s in from..=to {
            let (now, wall) = clock.at(s * 1000);
            let session = s / reopen_s;
            let (_, opened) = clock.at(session * reopen_s * 1000);
            let served = (s - session * reopen_s) * rate;
            demand.sample(
                &[read(session + 1, "copier", item, opened, served)],
                now,
                wall,
            );
        }
    }

    #[test]
    fn a_reader_far_above_playback_pace_becomes_bulk_only_after_a_full_window() {
        let clock = Clock::new();
        let item = ItemId(Uuid::from_u128(1));
        let mut demand = Demand::default();
        run(&mut demand, &clock, item, 25 * MB, 0, 20);
        let (now, _) = clock.at(20_000);
        assert!(
            !demand.bulk("copier", item, now),
            "a short burst is buffering"
        );
        run(&mut demand, &clock, item, 25 * MB, 21, 40);
        let (now, _) = clock.at(40_000);
        assert!(demand.bulk("copier", item, now));
        assert!(!demand.bulk("other", item, now), "bulk is per client");
    }

    #[test]
    fn a_reader_at_playback_pace_is_never_bulk() {
        let clock = Clock::new();
        let item = ItemId(Uuid::from_u128(2));
        let mut demand = Demand::default();
        run(&mut demand, &clock, item, 12 * MB, 0, 120);
        let (now, _) = clock.at(120_000);
        assert!(!demand.bulk("copier", item, now));
    }

    #[test]
    fn catching_up_after_a_stall_does_not_turn_playback_into_a_copy() {
        let clock = Clock::new();
        let item = ItemId(Uuid::from_u128(6));
        let mut demand = Demand::default();
        let (_, opened) = clock.at(0);
        // A 12 MB/s player stalls early and drains its buffer in a burst.
        // Seconds 6 through 36 alone look like 408 MB of bulk traffic.
        for second in 0..=75 {
            let served = match second {
                3..=6 => 24 * MB,
                _ => second * 12 * MB,
            };
            let (now, wall) = clock.at(second * 1000);
            demand.sample(&[read(1, "player", item, opened, served)], now, wall);
            assert!(!demand.bulk("player", item, now), "second {second}");
        }
    }

    /// Bytes served (in 100 KB) by the three range requests of one 12 MB/s player.
    const CATCH_UP: &[&[(u64, u64)]] = &[
        &[
            (0, 0),
            (1_978, 383),
            (3_980, 503),
            (5_979, 634),
            (7_986, 637),
            (10_011, 815),
            (12_017, 1174),
            (14_022, 1603),
            (16_071, 2113),
            (18_143, 2368),
            (20_110, 2605),
            (22_124, 2852),
            (23_336, 3000),
        ],
        &[
            (25_984, 0),
            (26_170, 140),
            (28_238, 408),
            (30_179, 764),
            (32_260, 1068),
            (34_273, 1320),
            (36_342, 1559),
            (38_344, 1740),
            (40_355, 1771),
            (42_373, 2267),
            (44_454, 2405),
            (46_443, 2777),
            (48_273, 3000),
        ],
        &[
            (50_996, 0),
            (52_460, 8),
            (54_454, 259),
            (56_465, 795),
            (58_471, 1104),
            (60_479, 1457),
            (62_513, 1697),
            (64_506, 1927),
            (66_543, 2182),
            (68_550, 2436),
            (70_555, 2664),
            (72_550, 2903),
            (75_002, 3209),
        ],
    ];

    /// Two 12 MB/s runs of the same player and file, 11 s apart.
    const REPEATED: &[&[(u64, u64)]] = &[
        &[
            (0, 0),
            (632, 199),
            (2_620, 461),
            (4_625, 631),
            (6_646, 688),
            (8_647, 797),
            (10_646, 1029),
            (12_671, 1636),
            (14_681, 1934),
            (16_682, 2197),
            (18_686, 2438),
            (20_702, 2671),
            (22_704, 2920),
            (23_352, 3000),
        ],
        &[
            (25_997, 0),
            (26_707, 203),
            (28_707, 636),
            (30_708, 885),
            (32_707, 1116),
            (34_707, 1367),
            (36_718, 1598),
            (38_717, 1850),
            (40_719, 2067),
            (42_718, 2307),
            (44_717, 2337),
            (46_728, 2809),
            (48_392, 3000),
        ],
        &[
            (51_000, 0),
            (52_763, 501),
            (54_818, 753),
            (56_825, 994),
            (58_826, 1246),
            (60_906, 1487),
            (62_827, 1722),
            (64_827, 1732),
            (66_836, 1748),
            (68_902, 1750),
            (70_911, 2349),
            (72_913, 2494),
            (74_916, 2999),
            (75_275, 3011),
        ],
        &[
            (86_482, 0),
            (86_955, 210),
            (88_955, 440),
            (90_956, 691),
            (92_994, 937),
            (95_087, 1174),
            (97_135, 1426),
            (99_171, 1677),
            (101_099, 1899),
            (103_095, 2144),
            (105_097, 2395),
            (107_098, 2626),
            (109_159, 2879),
            (110_228, 3000),
        ],
        &[
            (112_527, 0),
            (113_158, 4),
            (115_269, 397),
            (117_250, 895),
            (119_267, 1110),
            (121_366, 1383),
            (123_268, 1614),
            (125_266, 1847),
            (127_266, 2097),
            (129_267, 2336),
            (131_266, 2561),
            (133_270, 2807),
            (134_795, 3000),
        ],
        &[
            (137_495, 0),
            (139_439, 166),
            (141_447, 795),
            (143_449, 1037),
            (145_465, 1278),
            (147_543, 1508),
            (149_547, 1769),
            (151_618, 2022),
            (153_680, 2273),
            (155_655, 2504),
            (157_655, 2729),
            (159_655, 2982),
            (161_551, 3208),
        ],
    ];

    /// Replays recorded sessions, first sampled `first_ms` after the player opened.
    fn replay(sessions: &[&[(u64, u64)]], first_ms: u64) -> Option<u64> {
        let clock = Clock::new();
        let item = ItemId(Uuid::from_u128(7));
        let mut demand = Demand::default();
        let end = sessions.last().unwrap().last().unwrap().0;
        for ms in (first_ms..=end).step_by(50) {
            let (now, wall) = clock.at(ms);
            let mut any_open = false;
            let mut reads = Vec::new();
            for (id, points) in (1..).zip(sessions) {
                let (opened, closed) = (points[0].0, points.last().unwrap().0);
                if opened > ms {
                    continue;
                }
                any_open |= ms <= closed;
                let next = points.partition_point(|(at, _)| *at <= ms);
                let (from, a) = points[next - 1];
                let served = points
                    .get(next)
                    .map_or(a, |(to, b)| a + (b - a) * (ms - from) / (to - from));
                reads.push(read(
                    id,
                    "player",
                    item,
                    clock.at(opened).1,
                    served * MB / 10,
                ));
            }
            if any_open && demand.due(now) {
                demand.sample(&reads, now, wall);
            }
            if demand.bulk("player", item, now) {
                return Some(ms);
            }
        }
        None
    }

    #[test]
    fn recorded_playback_with_range_reopens_and_catch_up_bursts_is_never_bulk() {
        for sessions in [CATCH_UP, REPEATED] {
            for first_ms in [20, 100, 200, 300, 500, 1000] {
                assert_eq!(
                    replay(sessions, first_ms),
                    None,
                    "first sample at {first_ms} ms"
                );
            }
        }
    }

    #[test]
    fn plex_verified_playback_is_never_bulk_until_the_verification_expires() {
        let clock = Clock::new();
        let item = ItemId(Uuid::from_u128(3));
        let mut demand = Demand::default();
        let (now, _) = clock.at(0);
        demand.set_playing(HashSet::from([item]), now + Duration::from_secs(60));
        run(&mut demand, &clock, item, 40 * MB, 0, 50);
        let (now, _) = clock.at(50_000);
        assert!(!demand.bulk("copier", item, now));
        let (later, _) = clock.at(61_000);
        assert!(demand.bulk("copier", item, later));
    }

    #[test]
    fn bytes_served_before_tracking_or_across_a_long_gap_are_not_a_burst() {
        let clock = Clock::new();
        let item = ItemId(Uuid::from_u128(4));
        let mut demand = Demand::default();
        let (_, opened) = clock.at(0);
        // An old session with 50 GB already served, then slow reads.
        for s in 0..=40 {
            let (now, wall) = clock.at(1_000_000 + s * 1000);
            let served = 50_000 * MB + s * MB;
            demand.sample(&[read(9, "copier", item, opened, served)], now, wall);
        }
        let (now, _) = clock.at(1_040_000);
        assert!(!demand.bulk("copier", item, now));
        // A two-minute gap with 10 GB more served must not read as a burst either.
        let (later, later_wall) = clock.at(1_160_000);
        demand.sample(
            &[read(9, "copier", item, opened, 60_040 * MB)],
            later,
            later_wall,
        );
        assert!(!demand.bulk("copier", item, later));
    }

    #[test]
    fn a_bulk_reader_stays_bulk_until_it_slows_to_playback_pace() {
        let clock = Clock::new();
        let item = ItemId(Uuid::from_u128(5));
        let mut demand = Demand::default();
        let (_, opened) = clock.at(0);
        let mut served = 0;
        let mut sample = |demand: &mut Demand, s: u64, rate: u64| {
            served += rate;
            let (now, wall) = clock.at(s * 1000);
            demand.sample(&[read(1, "copier", item, opened, served)], now, wall);
            now
        };
        for s in 1..=40 {
            sample(&mut demand, s, 25 * MB);
        }
        // Warming takes some capacity: the copy slows but still outruns playback.
        let mut now = Instant::now();
        for s in 41..=80 {
            now = sample(&mut demand, s, 14 * MB);
        }
        assert!(demand.bulk("copier", item, now));
        for s in 81..=120 {
            now = sample(&mut demand, s, 12 * MB);
        }
        assert!(!demand.bulk("copier", item, now));
    }
}
