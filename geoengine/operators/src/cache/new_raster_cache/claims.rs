//! Tiles that a query is computing for the cache right now, so that a concurrent query waits for
//! them instead of computing them again.
//!
//! A query claims the tiles of a child query when it starts it and releases each claim once the
//! tile is in the cache, or when the query is dropped. A query that finds a tile claimed waits for
//! the release and then reads the tile from the cache; if it is not there (not cacheable, the
//! claimant was dropped) or the wait takes too long, it computes the tile itself.
//!
//! A query only waits if the claimant reaches the tile about as soon as it would itself. A map
//! view inside a running export would otherwise wait for tiles the export computes only in the
//! middle of its stream (measured: a view's median tile took 2 to 5 times as long).

use super::CacheKey;
use dashmap::DashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tokio::sync::watch;

#[derive(Default)]
pub(crate) struct Claims(Arc<DashMap<CacheKey, Claim>>, MergeCounters);

/// What the queries of a cache did to get the tiles they missed, since the cache was created.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MergeStats {
    /// child queries for a box of tiles
    pub box_queries: u64,
    /// tiles a query waited for because another query was computing them
    pub claim_waits: u64,
    /// the time of these waits in microseconds
    pub claim_wait_micros: u64,
    /// claimed tiles that were not in the cache after the wait, or were not waited for after a
    /// wait ran out: the query computed each with a child query of its own
    pub claim_fallbacks: u64,
}

#[derive(Default)]
pub(crate) struct MergeCounters {
    pub box_queries: AtomicU64,
    pub claim_waits: AtomicU64,
    pub claim_wait_micros: AtomicU64,
    pub claim_fallbacks: AtomicU64,
}

struct Claim {
    /// dropped on release, which wakes all waiters
    released: watch::Sender<()>,
    /// the band order of the claimant's query, see [`Claims::waiter`]
    bands: Arc<[u32]>,
    /// the claimant's position in its planning window, which it advances as it emits tiles
    progress: Arc<AtomicUsize>,
    /// the tile's position in the claimant's planning window
    position: usize,
}

/// Holds a claim until it is dropped.
pub(crate) struct ClaimGuard {
    claims: Arc<DashMap<CacheKey, Claim>>,
    key: CacheKey,
}

impl Drop for ClaimGuard {
    fn drop(&mut self) {
        self.claims.remove(&self.key);
    }
}

impl Claims {
    pub fn counters(&self) -> &MergeCounters {
        &self.1
    }

    pub fn stats(&self) -> MergeStats {
        MergeStats {
            box_queries: self.1.box_queries.load(Ordering::Relaxed),
            claim_waits: self.1.claim_waits.load(Ordering::Relaxed),
            claim_wait_micros: self.1.claim_wait_micros.load(Ordering::Relaxed),
            claim_fallbacks: self.1.claim_fallbacks.load(Ordering::Relaxed),
        }
    }

    /// Claims `key` for a query with the band order `bands`, at `position` in its planning window
    /// whose current position is `progress`; `None` if another query has it.
    pub fn claim(
        &self,
        key: CacheKey,
        bands: &Arc<[u32]>,
        progress: &Arc<AtomicUsize>,
        position: usize,
    ) -> Option<ClaimGuard> {
        match self.0.entry(key.clone()) {
            dashmap::mapref::entry::Entry::Occupied(_) => None,
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                entry.insert(Claim {
                    released: watch::channel(()).0,
                    bands: bands.clone(),
                    progress: progress.clone(),
                    position,
                });
                Some(ClaimGuard {
                    claims: self.0.clone(),
                    key,
                })
            }
        }
    }

    /// A receiver that closes when the claim on `key` is released, if another query with the band
    /// order `bands` holds it and has at most `max_lead` more tiles to emit before it than the
    /// waiting query, which needs it after `ahead` tiles. Queries with different band orders do
    /// not wait for each other: both walk the tiles in stream order, which only rules out waiting
    /// in a cycle if the orders are the same.
    pub fn waiter(
        &self,
        key: &CacheKey,
        bands: &[u32],
        ahead: usize,
        max_lead: usize,
    ) -> Option<watch::Receiver<()>> {
        self.0
            .get(key)
            .filter(|claim| *claim.bands == *bands)
            .filter(|claim| {
                let claimant_ahead = claim
                    .position
                    .saturating_sub(claim.progress.load(Ordering::Relaxed));
                claimant_ahead <= ahead.saturating_add(max_lead)
            })
            .map(|claim| claim.released.subscribe())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::CanonicOperatorName;
    use geoengine_datatypes::primitives::TimeInterval;
    use geoengine_datatypes::raster::GridIdx2D;

    fn key() -> CacheKey {
        CacheKey::Tile((
            CanonicOperatorName::new(&"claims-test").unwrap(),
            0,
            TimeInterval::default(),
            GridIdx2D::new([0, 0]),
        ))
    }

    #[tokio::test]
    async fn it_wakes_waiters_on_release() {
        let claims = Claims::default();
        let bands: Arc<[u32]> = Arc::from([0, 1]);

        let progress = Arc::new(AtomicUsize::new(0));

        let guard = claims.claim(key(), &bands, &progress, 0).unwrap();
        assert!(
            claims.claim(key(), &bands, &progress, 0).is_none(),
            "claimed once"
        );
        assert!(
            claims.waiter(&key(), &[1, 0], 0, 0).is_none(),
            "no waiting across band orders"
        );

        let mut waiter = claims.waiter(&key(), &[0, 1], 0, 0).unwrap();
        drop(guard);
        assert!(waiter.changed().await.is_err(), "released");
        assert!(claims.waiter(&key(), &[0, 1], 0, 0).is_none());
        assert!(
            claims.claim(key(), &bands, &progress, 0).is_some(),
            "free again"
        );
    }

    #[test]
    fn it_only_waits_for_a_claimant_that_is_about_as_close_to_the_tile() {
        let claims = Claims::default();
        let bands: Arc<[u32]> = Arc::from([0]);
        let progress = Arc::new(AtomicUsize::new(0));
        let _guard = claims.claim(key(), &bands, &progress, 100).unwrap();

        // the claimant emits the tile after 100 more tiles
        assert!(claims.waiter(&key(), &bands, 90, 10).is_some());
        assert!(claims.waiter(&key(), &bands, 89, 10).is_none());
        assert!(claims.waiter(&key(), &bands, 0, 10).is_none());

        // it advanced: 5 more tiles
        progress.store(95, Ordering::Relaxed);
        assert!(claims.waiter(&key(), &bands, 0, 10).is_some());
    }
}
