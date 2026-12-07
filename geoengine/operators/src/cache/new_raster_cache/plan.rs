//! Plans the child queries of the raster cache.
//!
//! The cache answers a query tile by tile in the stream order of Geo Engine: time, then tile row,
//! then tile column, then band. The tiles it misses are fetched from the child operator in *boxes*:
//! a range of time steps × tile rows × tile columns, with one set of bands. A child query for a box
//! returns its tiles in the same relative order as the parent stream, so the cache can merge the box
//! streams and its own hits into the parent stream without reordering anything: whenever the
//! parent needs a tile, it is either cached or the next tile of exactly one open box stream.
//!
//! The planner covers the missing tiles of a planning window (a few time steps of the query) with
//! disjoint boxes, so every missing tile is requested exactly once, and keeps the number of box
//! streams that are open at the same time at or below a limit. A box is open from the moment the
//! merge needs its first tile until it delivered its last one; while it waits for its turn, its
//! stream is paused.
//!
//! The bound holds because of how boxes are classified when they are planned:
//! - A *free* box has no tile in its span (first to last tile in stream order) that still needs
//!   another box. While it is open, the merge never has to open another box. It may take the last
//!   slot.
//! - An *interleaved* box has such tiles, so other boxes open while it is paused. It must leave one
//!   slot free.
//!
//! A single run of tiles in one row is always free, so whenever the merge reaches a tile without a
//! box, at most `max_open - 1` interleaved boxes are open and a free box fits.

use std::ops::Range;

/// One child query of a planning window. Indices are positions in the window, not global ones.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PlannedBox {
    pub id: usize,
    pub times: Range<usize>,
    pub rows: Range<usize>,
    pub cols: Range<usize>,
    /// positions in the query's band selection, ascending, so in query order
    pub bands: Vec<usize>,
}

impl PlannedBox {
    pub fn tile_count(&self) -> usize {
        self.times.len() * self.rows.len() * self.cols.len()
    }
}

/// The tiles of a planning window that the cache misses, and which boxes deliver them.
pub(super) struct PlanGrid {
    times: usize,
    rows: usize,
    cols: usize,
    /// per window step: whether a box may span it and the step before, i.e. both form one
    /// contiguous time interval that a single child query can ask for
    joins_previous: Vec<bool>,
    /// per tile in stream order: index into `band_sets` of the bands the cache misses; 0 = none
    missing: Vec<usize>,
    /// distinct sets of missing band positions; `band_sets[0]` is the empty set
    band_sets: Vec<Vec<usize>>,
    /// per tile: the box that delivers its missing bands
    owner: Vec<Option<usize>>,
    /// counts the tiles that are missing and have no box yet, for the free-box test
    needs_box: Fenwick,
    next_box_id: usize,
}

impl PlanGrid {
    /// `missing_bands` lists, per tile in stream order (time, row, column), the positions in the
    /// query's band selection that the cache misses, ascending.
    pub fn new(
        [times, rows, cols]: [usize; 3],
        joins_previous: Vec<bool>,
        missing_bands: impl IntoIterator<Item = Vec<usize>>,
    ) -> Self {
        debug_assert_eq!(joins_previous.len(), times);

        let mut band_sets: Vec<Vec<usize>> = vec![Vec::new()];
        let missing: Vec<usize> = missing_bands
            .into_iter()
            .map(|bands| {
                // few distinct sets per window, so a linear search beats hashing
                if let Some(id) = band_sets.iter().position(|set| *set == bands) {
                    id
                } else {
                    band_sets.push(bands);
                    band_sets.len() - 1
                }
            })
            .collect();
        debug_assert_eq!(missing.len(), times * rows * cols);

        let needs_box = Fenwick::from_flags(missing.iter().map(|&set| set != 0));

        Self {
            times,
            rows,
            cols,
            joins_previous,
            owner: vec![None; missing.len()],
            missing,
            band_sets,
            needs_box,
            next_box_id: 0,
        }
    }

    #[cfg(test)]
    pub fn tile_count(&self) -> usize {
        self.missing.len()
    }

    pub fn index(&self, time: usize, row: usize, col: usize) -> usize {
        (time * self.rows + row) * self.cols + col
    }

    fn coords(&self, tile: usize) -> [usize; 3] {
        let col = tile % self.cols;
        let row = (tile / self.cols) % self.rows;
        let time = tile / (self.cols * self.rows);
        [time, row, col]
    }

    /// The positions of the bands that the cache misses for `tile`.
    #[cfg(test)]
    pub fn missing_bands(&self, tile: usize) -> &[usize] {
        &self.band_sets[self.missing[tile]]
    }

    /// The box that delivers the missing bands of `tile`, if one is planned.
    pub fn owner(&self, tile: usize) -> Option<usize> {
        self.owner[tile]
    }

    fn needs_box(&self, tile: usize) -> bool {
        self.missing[tile] != 0 && self.owner[tile].is_none()
    }

    /// The first tile from `from` on in stream order that needs a box.
    pub fn next_needing_box(&self, from: usize) -> Option<usize> {
        (from..self.missing.len()).find(|&tile| self.needs_box(tile))
    }

    /// How many tiles from `start` on in its row a box could cover.
    pub fn row_run(&self, start: usize) -> usize {
        let [t0, r0, c0] = self.coords(start);
        let band_set = self.missing[start];
        (c0..self.cols)
            .map(|col| self.index(t0, r0, col))
            .take_while(|&tile| self.missing[tile] == band_set && self.owner[tile].is_none())
            .count()
    }

    /// Plans the box that starts at `start`, the first tile in stream order that needs one, given
    /// that `open` box streams are open. Returns `None` if no box fits in `max_open` streams; that
    /// never happens when the merge reaches `start` (see the module documentation).
    ///
    /// Among the boxes that fit, it takes the one with the most tiles: it grows from `start` to
    /// the right, at most `width_limit` columns, then for each width down as far as possible (or a
    /// single row), then forward in time as far as possible (or a single step).
    pub fn plan_box(
        &mut self,
        start: usize,
        open: usize,
        max_open: usize,
        width_limit: usize,
    ) -> Option<PlannedBox> {
        debug_assert!(
            self.needs_box(start),
            "a box starts at a tile that needs one"
        );
        debug_assert!(
            (0..start).all(|tile| !self.needs_box(tile)),
            "boxes are planned in stream order"
        );

        let [t0, r0, c0] = self.coords(start);
        let band_set = self.missing[start];
        let fits = |time: usize, row: usize, col: usize| {
            let tile = self.index(time, row, col);
            self.missing[tile] == band_set && self.owner[tile].is_none()
        };

        let max_width = (c0..self.cols)
            .take_while(|&col| fits(t0, r0, col))
            .count()
            .min(width_limit);

        // Per column of the widest run: the steps each row fits from `t0` on, as a running
        // minimum down the rows, so `depth[col][h - 1]` is how far a box of `h` rows can grow in
        // time in that column. Its length is how far the column fits downwards.
        let depth: Vec<Vec<usize>> = (c0..c0 + max_width)
            .map(|col| {
                let mut running_min = usize::MAX;
                (r0..self.rows)
                    .take_while(|&row| fits(t0, row, col))
                    .map(|row| {
                        let steps = 1
                            + (t0 + 1..self.times)
                                .take_while(|&time| {
                                    self.joins_previous[time] && fits(time, row, col)
                                })
                                .count();
                        running_min = running_min.min(steps);
                        running_min
                    })
                    .collect()
            })
            .collect();

        let mut best: Option<(usize, [usize; 3])> = None;
        let mut max_height = usize::MAX;
        for width in 1..=max_width {
            max_height = max_height.min(depth[width - 1].len());

            for height in dedup(1, max_height) {
                let max_steps = depth[..width]
                    .iter()
                    .map(|column| column[height - 1])
                    .min()
                    .unwrap_or(1);

                for steps in dedup(1, max_steps) {
                    let tiles = width * height * steps;
                    if best.is_some_and(|(best_tiles, _)| best_tiles >= tiles) {
                        continue;
                    }
                    let last = self.index(t0 + steps - 1, r0 + height - 1, c0 + width - 1);
                    // all tiles of the box need it; any further one in its span needs another box
                    let free = self.needs_box.sum(start..last + 1) == tiles;
                    let fits_in_slots = if free {
                        open < max_open
                    } else {
                        open + 1 < max_open
                    };
                    if fits_in_slots {
                        best = Some((tiles, [steps, height, width]));
                    }
                }
            }
        }

        let (_, [steps, height, width]) = best?;
        let planned = PlannedBox {
            id: self.next_box_id,
            times: t0..t0 + steps,
            rows: r0..r0 + height,
            cols: c0..c0 + width,
            bands: self.band_sets[band_set].clone(),
        };
        self.next_box_id += 1;

        for time in planned.times.clone() {
            for row in planned.rows.clone() {
                for col in planned.cols.clone() {
                    let tile = self.index(time, row, col);
                    self.owner[tile] = Some(planned.id);
                    self.needs_box.add(tile, -1);
                }
            }
        }

        Some(planned)
    }
}

/// `a` and `b`, or only `a` if they are equal.
fn dedup(a: usize, b: usize) -> impl Iterator<Item = usize> {
    std::iter::once(a).chain((b != a).then_some(b))
}

/// A Fenwick tree: prefix sums over flags that can be cleared, both in O(log n).
struct Fenwick(Vec<isize>);

impl Fenwick {
    fn from_flags(flags: impl Iterator<Item = bool>) -> Self {
        let mut tree: Vec<isize> = std::iter::once(0).chain(flags.map(isize::from)).collect();
        // build in O(n): every node passes its sum on to its parent
        for i in 1..tree.len() {
            let parent = i + i.isolate_lowest_one();
            if parent < tree.len() {
                tree[parent] += tree[i];
            }
        }
        Self(tree)
    }

    fn add(&mut self, index: usize, delta: isize) {
        let mut i = index + 1;
        while i < self.0.len() {
            self.0[i] += delta;
            i += i.isolate_lowest_one();
        }
    }

    fn prefix_sum(&self, end: usize) -> isize {
        let mut sum = 0;
        let mut i = end;
        while i > 0 {
            sum += self.0[i];
            i -= i.isolate_lowest_one();
        }
        sum
    }

    fn sum(&self, range: Range<usize>) -> usize {
        usize::try_from(self.prefix_sum(range.end) - self.prefix_sum(range.start))
            .expect("flags are never cleared twice")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{RngExt, SeedableRng, rngs::StdRng};

    /// Cache states over `[times, rows, cols]`: `true` = cached. One band.
    fn grid(dims: [usize; 3], cached: impl Fn(usize, usize, usize) -> bool) -> PlanGrid {
        let [times, rows, cols] = dims;
        let missing =
            (0..times).flat_map(|t| (0..rows).flat_map(move |r| (0..cols).map(move |c| (t, r, c))));
        PlanGrid::new(
            dims,
            vec![true; times],
            missing
                .map(|(t, r, c)| if cached(t, r, c) { vec![] } else { vec![0] })
                .collect::<Vec<_>>(),
        )
    }

    /// Runs the planner the way the merge does and checks its guarantees: boxes deliver the
    /// tile the merge needs next, every missing tile exactly once, and never more than
    /// `max_open` boxes are open. Returns the number of boxes and the most that were open.
    fn run(mut grid: PlanGrid, max_open: usize) -> (usize, usize) {
        let mut boxes: Vec<(PlannedBox, std::vec::IntoIter<usize>)> = Vec::new();
        let mut open: Vec<usize> = Vec::new();
        let mut peak = 0;

        for tile in 0..grid.tile_count() {
            if grid.missing_bands(tile).is_empty() {
                assert_eq!(grid.owner(tile), None, "cached tiles get no box");
                continue;
            }
            let id = if let Some(id) = grid.owner(tile) {
                id
            } else {
                let planned = grid
                    .plan_box(tile, open.len(), max_open, usize::MAX)
                    .expect("the merge can always open a box");
                assert_eq!(planned.id, boxes.len());
                // the child stream order of the box
                let order: Vec<usize> = planned
                    .times
                    .clone()
                    .flat_map(|t| {
                        let cols = planned.cols.clone();
                        planned
                            .rows
                            .clone()
                            .flat_map(move |r| cols.clone().map(move |c| (t, r, c)))
                    })
                    .map(|(t, r, c)| grid.index(t, r, c))
                    .collect();
                for &own in &order {
                    assert_eq!(grid.owner(own), Some(planned.id));
                    assert!(
                        !grid.missing_bands(own).is_empty(),
                        "boxes hold only misses"
                    );
                }
                boxes.push((planned, order.into_iter()));
                open.push(boxes.len() - 1);
                peak = peak.max(open.len());
                boxes.len() - 1
            };

            assert_eq!(
                boxes[id].1.next(),
                Some(tile),
                "the box delivers the tile the merge needs next"
            );
            if boxes[id].1.len() == 0 {
                open.retain(|&o| o != id);
            }
        }

        assert!(open.is_empty(), "all boxes are finished");
        assert!(peak <= max_open);
        (boxes.len(), peak)
    }

    const DIMS: [usize; 3] = [4, 10, 12];

    #[test]
    fn it_matches_the_parent_query_when_cold_and_plans_nothing_when_warm() {
        for max_open in [1, 2, 4] {
            assert_eq!(run(grid(DIMS, |_, _, _| false), max_open), (1, 1));
            assert_eq!(run(grid(DIMS, |_, _, _| true), max_open), (0, 0));
        }
    }

    #[test]
    fn it_plans_one_box_for_pans() {
        for max_open in [1, 4] {
            assert_eq!(run(grid(DIMS, |_, _, c| c < 6), max_open).0, 1, "pan right");
            assert_eq!(run(grid(DIMS, |_, r, _| r < 5), max_open).0, 1, "pan down");
        }
    }

    #[test]
    fn it_splits_at_a_cached_time_step() {
        assert_eq!(run(grid(DIMS, |t, _, _| t == 1), 1).0, 2);
    }

    #[test]
    fn it_uses_slots_for_interleaved_boxes() {
        let diagonal = |_, r, c| r < 5 && c < 6;
        assert_eq!(run(grid(DIMS, diagonal), 1).0, 24);
        assert_eq!(run(grid(DIMS, diagonal), 4), (2, 2));

        let middle = |_, r, c| (3..7).contains(&r) && (4..8).contains(&c);
        assert_eq!(run(grid(DIMS, middle), 8), (4, 4));
    }

    #[test]
    fn it_keeps_its_guarantees_on_random_cache_states() {
        let mut rng = StdRng::seed_from_u64(7);
        for _ in 0..200 {
            let dims = [
                rng.random_range(1..4),
                rng.random_range(1..8),
                rng.random_range(1..8),
            ];
            let share: f64 = rng.random_range(0.0..1.0);
            let cached: Vec<bool> = (0..dims.iter().product::<usize>())
                .map(|_| rng.random_bool(share))
                .collect();
            for max_open in [1, 2, 3, 8] {
                run(
                    grid(dims, |t, r, c| cached[(t * dims[1] + r) * dims[2] + c]),
                    max_open,
                );
            }
        }
    }

    #[test]
    fn it_keeps_band_sets_apart() {
        // two bands: band 1 is cached in the left half, so those tiles miss only band 0
        let missing = (0..4).map(|tile| if tile % 2 == 0 { vec![0] } else { vec![0, 1] });
        let mut grid = PlanGrid::new([1, 2, 2], vec![true], missing.collect::<Vec<_>>());

        let left = grid.plan_box(0, 0, 4, usize::MAX).unwrap();
        assert_eq!(
            (left.cols.clone(), left.rows.clone(), left.bands.clone()),
            (0..1, 0..2, vec![0])
        );
        let right = grid.plan_box(1, 1, 4, usize::MAX).unwrap();
        assert_eq!(
            (right.cols, right.rows, right.bands),
            (1..2, 0..2, vec![0, 1])
        );
    }

    #[test]
    fn it_does_not_span_time_steps_that_do_not_join() {
        let mut grid = PlanGrid::new([2, 1, 1], vec![true, false], vec![vec![0], vec![0]]);
        assert_eq!(grid.plan_box(0, 0, 1, usize::MAX).unwrap().times, 0..1);
    }

    #[test]
    fn it_returns_no_box_without_a_slot() {
        let mut grid = grid([1, 1, 1], |_, _, _| false);
        assert_eq!(grid.plan_box(0, 1, 1, usize::MAX), None);
    }

    #[test]
    fn fenwick_sums_ranges_and_clears_flags() {
        let flags = [true, false, true, true, false, true, true];
        let mut tree = Fenwick::from_flags(flags.iter().copied());
        assert_eq!(tree.sum(0..7), 5);
        assert_eq!(tree.sum(2..4), 2);
        tree.add(3, -1);
        assert_eq!(tree.sum(2..4), 1);
        assert_eq!(tree.sum(0..7), 4);
    }
}
