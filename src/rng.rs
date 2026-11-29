//! Seeded, reproducible randomness (ADR-001, ADR-005).
//!
//! [`DetRng`] is xoshiro256\*\*, with its state expanded from a `u64` seed by
//! [`SplitMix64`]. Both are implemented here and pinned to published test
//! vectors, so a seed means the same stream on every platform, toolchain, and
//! dependency set, forever.
//!
//! Inside a simulation, use [`with_rng`] for the shared `"user"` stream, or
//! [`fork_rng`] to give a component its own independent stream.

use std::ops::{Range, RangeInclusive};
use std::time::Duration;

use crate::context;
use crate::trace::fnv1a64;

/// SplitMix64 (Steele, Lea & Flood). Used to expand seeds and derive streams.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    /// Creates a generator from `seed`.
    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Returns the next 64 random bits.
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// Deterministic random number generator (xoshiro256\*\*).
///
/// Every method consumes a documented, fixed number of draws for a given
/// input, so a call sequence replays exactly. Not cryptographically secure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DetRng {
    state: [u64; 4],
}

impl DetRng {
    /// Creates a generator whose state is expanded from `seed` with SplitMix64.
    pub fn new(seed: u64) -> Self {
        let mut mixer = SplitMix64::new(seed);
        // SplitMix64 is a bijection on its state, so four consecutive outputs
        // are distinct and can never all be zero.
        let state = [
            mixer.next_u64(),
            mixer.next_u64(),
            mixer.next_u64(),
            mixer.next_u64(),
        ];
        Self { state }
    }

    /// Derives the independent stream named `label` from a simulation seed.
    ///
    /// The same `(seed, label)` always gives the same stream, regardless of
    /// which other streams exist or how much they have been used.
    pub fn for_stream(seed: u64, label: &str) -> Self {
        let mut mixer = SplitMix64::new(seed ^ fnv1a64(label.as_bytes()));
        Self::new(mixer.next_u64())
    }

    /// Creates a generator from raw xoshiro256\*\* state (for test vectors).
    ///
    /// # Panics
    ///
    /// Panics if `state` is all zeros, which is the generator's one fixed point.
    pub fn from_state(state: [u64; 4]) -> Self {
        assert!(
            state != [0; 4],
            "clockwork: xoshiro256** state must not be all zeros"
        );
        Self { state }
    }

    /// Returns the next 64 random bits. Consumes one draw.
    pub fn next_u64(&mut self) -> u64 {
        let s = &mut self.state;
        let result = s[1].wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let t = s[1] << 17;
        s[2] ^= s[0];
        s[3] ^= s[1];
        s[1] ^= s[2];
        s[0] ^= s[3];
        s[2] ^= t;
        s[3] = s[3].rotate_left(45);
        result
    }

    /// Returns the next 32 random bits (the high half of one draw).
    pub fn next_u32(&mut self) -> u32 {
        (self.next_u64() >> 32) as u32
    }

    /// Returns a uniform value in `0..bound`, without bias (Lemire's method).
    ///
    /// Usually consumes one draw. Rarely it consumes more, by rejection.
    ///
    /// # Panics
    ///
    /// Panics if `bound == 0`.
    pub fn below(&mut self, bound: u64) -> u64 {
        assert!(bound > 0, "clockwork: DetRng::below(0) has no valid output");
        let mut product = u128::from(self.next_u64()) * u128::from(bound);
        let mut low = product as u64;
        if low < bound {
            let threshold = bound.wrapping_neg() % bound;
            while low < threshold {
                product = u128::from(self.next_u64()) * u128::from(bound);
                low = product as u64;
            }
        }
        (product >> 64) as u64
    }

    /// Returns a uniform value in the half-open `range`.
    ///
    /// # Panics
    ///
    /// Panics if `range` is empty.
    pub fn range(&mut self, range: Range<u64>) -> u64 {
        assert!(
            range.start < range.end,
            "clockwork: DetRng::range on empty range {range:?}"
        );
        range.start + self.below(range.end - range.start)
    }

    /// Returns a uniform value in the closed `range`.
    ///
    /// # Panics
    ///
    /// Panics if `range` is empty.
    pub fn range_inclusive(&mut self, range: RangeInclusive<u64>) -> u64 {
        let (low, high) = range.into_inner();
        assert!(
            low <= high,
            "clockwork: DetRng::range_inclusive on empty range {low}..={high}"
        );
        let span = high - low;
        if span == u64::MAX {
            self.next_u64()
        } else {
            low + self.below(span + 1)
        }
    }

    /// Returns a uniform index in `0..len`.
    ///
    /// # Panics
    ///
    /// Panics if `len == 0`.
    pub fn index(&mut self, len: usize) -> usize {
        self.below(len as u64) as usize
    }

    /// Returns a uniform `f64` in `[0, 1)` with 53 bits of precision. Consumes one draw.
    pub fn f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 * (1.0 / (1u64 << 53) as f64)
    }

    /// Returns `true` with probability `p`. Always consumes exactly one draw,
    /// even when `p <= 0` or `p >= 1`, so changing a probability never shifts
    /// later draws.
    pub fn chance(&mut self, p: f64) -> bool {
        self.f64() < p
    }

    /// Returns a uniform duration in the half-open `range`, at nanosecond
    /// resolution. Bounds above `u64::MAX` nanoseconds (about 584 years) saturate.
    ///
    /// # Panics
    ///
    /// Panics if `range` is empty.
    pub fn duration(&mut self, range: Range<Duration>) -> Duration {
        let to_nanos = |d: Duration| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        Duration::from_nanos(self.range(to_nanos(range.start)..to_nanos(range.end)))
    }

    /// Shuffles `items` in place (Fisher–Yates). Consumes `len - 1` draws,
    /// plus any rejections.
    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            let j = self.index(i + 1);
            items.swap(i, j);
        }
    }

    /// Returns a uniformly chosen element, or `None` if `items` is empty
    /// (in which case no draw is consumed).
    pub fn choose<'a, T>(&mut self, items: &'a [T]) -> Option<&'a T> {
        if items.is_empty() {
            None
        } else {
            Some(&items[self.index(items.len())])
        }
    }

    /// Fills `buf` with random bytes. Consumes `ceil(len / 8)` draws.
    pub fn fill_bytes(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(8) {
            let bytes = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }

    /// Splits off a child generator seeded from one draw of this one.
    pub fn fork(&mut self) -> DetRng {
        DetRng::new(self.next_u64())
    }
}

/// Runs `f` with the current simulation's shared `"user"` RNG stream.
///
/// # Panics
///
/// Panics outside a simulation, or if called re-entrantly from inside `f`.
pub fn with_rng<R>(f: impl FnOnce(&mut DetRng) -> R) -> R {
    context::current().with_rng(f)
}

/// Returns an independent RNG stream for `label`, derived from the current
/// simulation's seed. See [`DetRng::for_stream`].
///
/// # Panics
///
/// Panics outside a simulation.
pub fn fork_rng(label: &str) -> DetRng {
    context::current().fork_rng(label)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitmix64_matches_reference_vector() {
        let mut rng = SplitMix64::new(0);
        assert_eq!(rng.next_u64(), 0xe220_a839_7b1d_cdaf);
        assert_eq!(rng.next_u64(), 0x6e78_9e6a_a1b9_65f4);
        assert_eq!(rng.next_u64(), 0x06c4_5d18_8009_454f);
    }

    #[test]
    fn xoshiro256starstar_matches_reference_vector() {
        let mut rng = DetRng::from_state([1, 2, 3, 4]);
        let expected = [
            11520,
            0,
            1_509_978_240,
            1_215_971_899_390_074_240,
            1_216_172_134_540_287_360,
            607_988_272_756_665_600,
        ];
        for value in expected {
            assert_eq!(rng.next_u64(), value);
        }
    }

    #[test]
    fn seeded_construction_is_pinned() {
        // Cross-checked against an independent Python implementation.
        let mut rng = DetRng::new(0);
        assert_eq!(rng.next_u64(), 0x99ec_5f36_cb75_f2b4);
        assert_eq!(rng.next_u64(), 0xbf6e_1f78_4956_452a);
        assert_eq!(rng.next_u64(), 0x1a5f_849d_4933_e6e0);
    }

    #[test]
    #[should_panic(expected = "all zeros")]
    fn zero_state_is_rejected() {
        let _ = DetRng::from_state([0; 4]);
    }

    #[test]
    fn same_seed_same_stream() {
        let mut a = DetRng::new(7);
        let mut b = DetRng::new(7);
        for _ in 0..1000 {
            assert_eq!(a.next_u64(), b.next_u64());
        }
    }

    #[test]
    fn streams_are_independent_by_label() {
        let mut a = DetRng::for_stream(1, "scheduler");
        let mut b = DetRng::for_stream(1, "user");
        let mut a2 = DetRng::for_stream(1, "scheduler");
        let xs: Vec<u64> = (0..8).map(|_| a.next_u64()).collect();
        let ys: Vec<u64> = (0..8).map(|_| b.next_u64()).collect();
        let xs2: Vec<u64> = (0..8).map(|_| a2.next_u64()).collect();
        assert_ne!(xs, ys);
        assert_eq!(xs, xs2);
    }

    #[test]
    fn below_stays_in_bounds_and_covers_range() {
        let mut rng = DetRng::new(3);
        let mut seen = [0u32; 7];
        for _ in 0..7000 {
            let v = rng.below(7);
            assert!(v < 7);
            seen[v as usize] += 1;
        }
        // Loose uniformity check: each bucket is within 20% of the mean of 1000.
        for count in seen {
            assert!((800..1200).contains(&count), "bucket count {count}");
        }
    }

    #[test]
    fn below_handles_extreme_bounds() {
        let mut rng = DetRng::new(9);
        for _ in 0..100 {
            assert_eq!(rng.below(1), 0);
            let _ = rng.below(u64::MAX);
            let big = rng.below((1 << 63) + 1);
            assert!(big <= 1 << 63);
        }
    }

    #[test]
    fn ranges_respect_bounds() {
        let mut rng = DetRng::new(11);
        for _ in 0..1000 {
            let v = rng.range(10..20);
            assert!((10..20).contains(&v));
            let w = rng.range_inclusive(5..=6);
            assert!((5..=6).contains(&w));
        }
        let _ = rng.range_inclusive(0..=u64::MAX);
        assert_eq!(rng.range_inclusive(4..=4), 4);
    }

    #[test]
    #[should_panic(expected = "empty range")]
    fn empty_range_panics() {
        DetRng::new(0).range(5..5);
    }

    #[test]
    fn f64_and_chance() {
        let mut rng = DetRng::new(5);
        let mut hits = 0;
        for _ in 0..10_000 {
            let x = rng.f64();
            assert!((0.0..1.0).contains(&x));
            if rng.chance(0.25) {
                hits += 1;
            }
        }
        assert!((2200..2800).contains(&hits), "hits {hits}");
        assert!(!rng.chance(0.0));
        assert!(rng.chance(1.0));
    }

    #[test]
    fn chance_consumes_exactly_one_draw() {
        let mut a = DetRng::new(1);
        let mut b = DetRng::new(1);
        let _ = a.chance(0.0);
        let _ = b.chance(1.0);
        assert_eq!(a, b);
    }

    #[test]
    fn duration_in_range() {
        let mut rng = DetRng::new(2);
        let lo = Duration::from_millis(1);
        let hi = Duration::from_millis(5);
        for _ in 0..1000 {
            let d = rng.duration(lo..hi);
            assert!(d >= lo && d < hi);
        }
    }

    #[test]
    fn shuffle_is_a_permutation_and_deterministic() {
        let mut a: Vec<u32> = (0..50).collect();
        let mut b = a.clone();
        DetRng::new(4).shuffle(&mut a);
        DetRng::new(4).shuffle(&mut b);
        assert_eq!(a, b);
        assert_ne!(a, (0..50).collect::<Vec<_>>());
        let mut sorted = a.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, (0..50).collect::<Vec<_>>());
    }

    #[test]
    fn choose_and_fill_bytes() {
        let mut rng = DetRng::new(6);
        assert_eq!(rng.choose::<u8>(&[]), None);
        let items = [1, 2, 3];
        assert!(items.contains(rng.choose(&items).expect("non-empty")));
        let mut buf = [0u8; 13];
        rng.fill_bytes(&mut buf);
        assert_ne!(buf, [0u8; 13]);
    }

    #[test]
    fn fork_diverges_from_parent() {
        let mut parent = DetRng::new(8);
        let mut child = parent.fork();
        assert_ne!(parent.next_u64(), child.next_u64());
    }
}
