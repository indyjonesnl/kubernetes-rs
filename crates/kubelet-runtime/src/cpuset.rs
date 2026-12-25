//! CPU-set parsing: port of upstream `k8s.io/utils/cpuset` (`cpuset.go`).
//!
//! The upstream package represents a collection of CPU IDs. The only thing
//! this crate uses it for is validating `reservedSystemCPUs` — which is a
//! list of numeric CPUs in Linux `cpuset` format — e.g. `"0,4-6"`. Only
//! [`parse`] plus the small accessors used by the config validator are
//! ported; the full set-operation surface (union/intersection/arithmetic)
//! is intentionally not implemented yet.
//!
//! Mirrors `k8s.io/utils/cpuset`'s [`Parse`](parse):
//! - the empty string parses to an empty set (no error),
//! - elements are whole integers (no negatives beyond the upstream `Atoi`
//!   leniency, no floats, no whitespace),
//! - an element or range with `start > end` is an error,
//! - `"5-5"` is valid and equals `"5"`.

use std::fmt;

/// A CPU set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cpuset {
    /// Unique CPU IDs, sorted ascending. `isize` matches Go's platform `int`
    /// (`strconv.Atoi`).
    elems: Vec<isize>,
}

/// `strconv.Atoi` including its error text (`strconv.NumError`): upstream
/// `cpuset.Parse` returns that error unchanged (cpuset.go:219-233).
/// Go quotes with `strconv.Quote`; `{:?}` matches it for printable ASCII.
fn atoi(s: &str) -> Result<isize, ParseError> {
    s.parse::<isize>().map_err(|_| {
        let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
        let reason = if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
            "value out of range"
        } else {
            "invalid syntax"
        };
        ParseError {
            message: format!("strconv.Atoi: parsing {s:?}: {reason}"),
        }
    })
}

/// Error returned by [`parse`]. Carries the offending substring and the
/// reason (parse failure or inverted range).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    pub message: String,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ParseError {}

impl Cpuset {
    /// Create an empty set.
    pub fn new() -> Self {
        Cpuset { elems: Vec::new() }
    }

    /// The number of CPUs in the set.
    pub fn size(&self) -> usize {
        self.elems.len()
    }

    /// True when the set contains no CPUs.
    pub fn is_empty(&self) -> bool {
        self.elems.is_empty()
    }

    /// The set's CPUs in ascending order.
    pub fn elements(&self) -> &[isize] {
        &self.elems
    }

    /// True when the set contains `cpu`.
    pub fn contains(&self, cpu: isize) -> bool {
        self.elems.binary_search(&cpu).is_ok()
    }
}

/// `CPUSet.String` (`k8s.io/utils/cpuset`): the list format with ranges,
/// e.g. `0-2,5`.
impl fmt::Display for Cpuset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut ranges: Vec<(isize, isize)> = Vec::new();
        for &cpu in &self.elems {
            match ranges.last_mut() {
                Some((_, end)) if *end + 1 == cpu => *end = cpu,
                _ => ranges.push((cpu, cpu)),
            }
        }
        for (i, (start, end)) in ranges.iter().enumerate() {
            let comma = if i > 0 { "," } else { "" };
            if start == end {
                write!(f, "{comma}{start}")?;
            } else {
                write!(f, "{comma}{start}-{end}")?;
            }
        }
        Ok(())
    }
}

impl Default for Cpuset {
    fn default() -> Self {
        Cpuset::new()
    }
}

/// Parse `s` into a new [`Cpuset`]. Mirrors `k8s.io/utils/cpuset` `Parse`.
///
/// Accepted formats: `"0"`, `"0-4"`, `"0,2,4-6"`, `"1-1"`. Like upstream
/// `strconv.Atoi`, elements must parse as signed integers — whitespace and
/// embedded garbage are rejected; an inverted range is an error. `""`
/// parses to an empty set.
pub fn parse(s: &str) -> Result<Cpuset, ParseError> {
    if s.is_empty() {
        return Ok(Cpuset::new());
    }

    // Map-backed set like upstream `result.add`: O(log N) insert, sorted.
    let mut elems = std::collections::BTreeSet::new();

    // Split CPU list string: "0-5,34,46-48" => ["0-5", "34", "46-48"]
    for range_str in s.split(',') {
        let parts: Vec<&str> = range_str.splitn(2, '-').collect();
        if parts.len() == 1 {
            // Handle ranges that consist of only one element like "34".
            elems.insert(atoi(parts[0])?);
        } else if parts.len() == 2 {
            // Handle multi-element ranges like "0-5".
            let start = atoi(parts[0])?;
            let end = atoi(parts[1])?;
            if start > end {
                return Err(ParseError {
                    message: format!("invalid range {:?} ({} > {})", range_str, start, end),
                });
            }
            // start == end is acceptable (1-1 -> 1)
            for cpu in start..=end {
                elems.insert(cpu);
            }
        }
    }

    Ok(Cpuset {
        elems: elems.into_iter().collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_string_parses_to_empty_set() {
        let set = parse("").unwrap();
        assert!(set.is_empty());
        assert_eq!(set.size(), 0);
    }

    #[test]
    fn parses_single_element() {
        let set = parse("34").unwrap();
        assert_eq!(set.elements(), &[34]);
        assert!(set.contains(34));
        assert!(!set.contains(35));
    }

    #[test]
    fn parses_range() {
        let set = parse("0-5").unwrap();
        assert_eq!(set.elements(), &[0, 1, 2, 3, 4, 5]);
    }

    #[test]
    fn parses_mixed_list() {
        let set = parse("0-5,34,46-48").unwrap();
        assert_eq!(set.elements(), &[0, 1, 2, 3, 4, 5, 34, 46, 47, 48]);
    }

    #[test]
    fn inverted_range_is_an_error() {
        let err = parse("5-1").unwrap_err();
        assert_eq!(err.message, "invalid range \"5-1\" (5 > 1)");
    }

    #[test]
    fn single_element_range_equals_single_element() {
        assert_eq!(parse("1-1").unwrap(), parse("1").unwrap());
    }

    #[test]
    fn non_numeric_element_is_an_error() {
        assert!(parse("abc").is_err());
    }

    #[test]
    fn invalid_range_end_is_an_error() {
        assert!(parse("0-abc").is_err());
    }

    #[test]
    fn invalid_range_start_is_an_error() {
        assert!(parse("abc-4").is_err());
    }

    #[test]
    fn duplicate_elements_deduplicate() {
        let set = parse("1,1,1-2").unwrap();
        assert_eq!(set.elements(), &[1, 2]);
    }

    #[test]
    fn invalid_range_intermediate_element_is_an_error() {
        assert!(parse("1-2-3").is_err());
    }

    #[test]
    fn ids_beyond_i32_are_accepted_like_go_int() {
        let set = parse("4294967296,4294967297").unwrap();
        assert_eq!(set.elements(), &[4294967296, 4294967297]);
    }

    #[test]
    fn isize_overflow_is_an_error() {
        assert!(parse("9223372036854775808").is_err());
    }

    #[test]
    fn negative_and_whitespace_are_errors() {
        assert!(parse("-1").is_err());
        assert!(parse("0- 3").is_err());
        assert!(parse(" 1").is_err());
        assert!(parse("1,,2").is_err());
        assert!(parse("1,").is_err());
    }

    #[test]
    fn overlapping_ranges_merge() {
        assert_eq!(parse("0-3,2-5").unwrap().elements(), &[0, 1, 2, 3, 4, 5]);
    }

    #[test]
    fn large_range_parses_fast() {
        let set = parse("0-199999").unwrap();
        assert_eq!(set.size(), 200_000);
    }
}
