//! Helpers shared by the crate's modules.

pub mod test;

/// `n` as an index; a value beyond the address space saturates, and the access it is used for
/// then fails its bounds check.
pub(crate) fn to_usize(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}
