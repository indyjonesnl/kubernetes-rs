//! Topology-manager bitmask (`pkg/kubelet/cm/topologymanager/bitmask/bitmask.go`,
//! release-1.35).
//!
//! 64-bit mask over NUMA node ids. This port is intentionally value-semantic
//! (`Copy`), mirroring upstream's `bitMask uint64` while keeping the Rust
//! API idiomatic: mutating methods take `&mut self` and return `Result`,
//! and `and`/`or` are free functions that do not mutate their input.
//!
//! Scope note: `IterateBitMasks` is ported for parity with the upstream
//! package (the upstream topology tests use it), but no production policy
//! consumes it yet.

use std::fmt;

use thiserror::Error;

/// Error returned when a bit number is not in the range 0-63.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("bit number must be in range 0-63")]
pub struct BitMaskError;

/// 64-bit NUMA-node mask. Bit `i` corresponds to NUMA node `i`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BitMask(u64);

impl BitMask {
    /// `NewEmptyBitMask`.
    pub fn empty() -> Self {
        Self(0)
    }

    /// `NewBitMask`: create a mask with the given bits set.
    pub fn new(bits: &[i32]) -> Result<Self, BitMaskError> {
        let mut mask = Self::empty();
        mask.add(bits.iter().copied())?;
        Ok(mask)
    }

    /// `Add`: add bits to the mask.
    pub fn add(&mut self, bits: impl Iterator<Item = i32>) -> Result<(), BitMaskError> {
        let mut mask = self.0;
        for i in bits {
            if !(0..64).contains(&i) {
                return Err(BitMaskError);
            }
            mask |= 1u64 << i as u64;
        }
        self.0 = mask;
        Ok(())
    }

    /// `Remove`: remove bits from the mask.
    pub fn remove(&mut self, bits: impl Iterator<Item = i32>) -> Result<(), BitMaskError> {
        let mut mask = self.0;
        for i in bits {
            if !(0..64).contains(&i) {
                return Err(BitMaskError);
            }
            mask &= !(1u64 << i as u64);
        }
        self.0 = mask;
        Ok(())
    }

    /// `And`: perform a bitwise-AND of this mask against all supplied masks.
    pub fn and<'a>(&mut self, masks: impl Iterator<Item = &'a Self>) {
        for m in masks {
            self.0 &= m.0;
        }
    }

    /// `Or`: perform a bitwise-OR of this mask against all supplied masks.
    pub fn or<'a>(&mut self, masks: impl Iterator<Item = &'a Self>) {
        for m in masks {
            self.0 |= m.0;
        }
    }

    /// `Clear`: reset all bits to zero.
    pub fn clear(&mut self) {
        self.0 = 0;
    }

    /// `Fill`: set all bits to one.
    pub fn fill(&mut self) {
        self.0 = u64::MAX;
    }

    /// `IsEmpty`: true when no bits are set.
    pub fn is_empty(&self) -> bool {
        self.0 == 0
    }

    /// `IsSet`: true when the bit is set. Out-of-range bits return false.
    pub fn is_set(&self, bit: i32) -> bool {
        if !(0..64).contains(&bit) {
            return false;
        }
        (self.0 & (1u64 << bit as u64)) > 0
    }

    /// `AnySet`: true when any of the provided bits is set.
    pub fn any_set(&self, bits: &[i32]) -> bool {
        bits.iter().any(|&b| self.is_set(b))
    }

    /// `IsEqual`: true when both masks are equal.
    pub fn is_equal(&self, mask: &Self) -> bool {
        self.0 == mask.0
    }

    /// `IsNarrowerThan`: true when this mask is narrower than `mask`.
    ///
    /// A mask is "narrower" when it has fewer bits set; if both have the
    /// same number of bits set, the one with more lower-numbered bits set
    /// wins out.
    pub fn is_narrower_than(&self, mask: &Self) -> bool {
        if self.count() == mask.count() {
            self.is_less_than(mask)
        } else {
            self.count() < mask.count()
        }
    }

    /// `IsLessThan`: true when this mask has more lower-numbered bits set.
    pub fn is_less_than(&self, mask: &Self) -> bool {
        self.0 < mask.0
    }

    /// `IsGreaterThan`: true when this mask has more higher-numbered bits set.
    pub fn is_greater_than(&self, mask: &Self) -> bool {
        self.0 > mask.0
    }

    /// `String`: binary representation with minimal width (grouping 2).
    pub fn binary(&self) -> String {
        const GROUPING: u32 = 2;
        let mut shift = 64u32.saturating_sub(GROUPING);
        while shift > 0 {
            if self.0 > (1u64 << shift) {
                return format!("{:0width$b}", self.0, width = (shift + GROUPING) as usize);
            }
            shift -= GROUPING;
        }
        format!("{:0width$b}", self.0, width = GROUPING as usize)
    }

    /// `Count`: number of bits set to one.
    pub fn count(&self) -> i32 {
        self.0.count_ones() as i32
    }

    /// `GetBits`: bit numbers with bits set to one.
    pub fn get_bits(&self) -> Vec<i32> {
        (0..64).filter(|i| self.is_set(*i)).collect()
    }
}

/// `And`: package-level bitwise-AND of `first` with `masks`.
pub fn and<'a>(first: &BitMask, masks: impl Iterator<Item = &'a BitMask>) -> BitMask {
    let mut s = *first;
    s.and(masks);
    s
}

/// `Or`: package-level bitwise-OR of `first` with `masks`.
pub fn or<'a>(first: &BitMask, masks: impl Iterator<Item = &'a BitMask>) -> BitMask {
    let mut s = *first;
    s.or(masks);
    s
}

/// `IterateBitMasks`: for every non-empty subset of `bits` (grouped by size),
/// invoke `callback` with the matching mask. Empty subsets are excluded,
/// matching upstream (`for i := 1; i <= len(bits); i++`).
pub fn iterate_bitmasks(bits: &[i32], mut callback: impl FnMut(BitMask)) {
    fn iterate(
        bits: &[i32],
        start: usize,
        accum: &mut Vec<i32>,
        size: usize,
        callback: &mut impl FnMut(BitMask),
    ) {
        if accum.len() == size {
            let mask = BitMask::new(accum).expect("accumulated bits are always in range 0-63");
            callback(mask);
            return;
        }
        for (i, &bit) in bits[start..].iter().enumerate() {
            accum.push(bit);
            iterate(bits, start + i + 1, accum, size, &mut *callback);
            accum.pop();
        }
    }

    for size in 1..=bits.len() {
        let mut accum: Vec<i32> = Vec::new();
        iterate(bits, 0, &mut accum, size, &mut callback);
    }
}

impl fmt::Display for BitMask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.binary())
    }
}
