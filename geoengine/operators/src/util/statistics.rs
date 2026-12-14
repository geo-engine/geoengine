use geoengine_error::ClassifiedError;
use num::Integer;
use num_traits::AsPrimitive;
use snafu::Snafu;
use std::marker::PhantomData;
use std::ops::Range;

/// Enum for any errors encountered while creating statistics.
#[derive(Debug, Snafu, ClassifiedError)]
#[classify(strict)]
pub enum StatisticsError {
    #[snafu(display("Error initializing statistics. Reason: {}", reason))]
    #[classify(internal)]
    Initialization { reason: String },
    #[snafu(display("Cannot compute statistics on empty sample."))]
    #[classify(invalid_input)]
    Empty,
}

/// Adds `new_value` to the running mean `(mean, count)` and returns the new `(mean, count)`.
///
/// This is the numerically stable incremental mean of Welford's algorithm.
pub fn incremental_mean((mean, count): (f64, usize), new_value: f64) -> (f64, usize) {
    let new_count = count + 1;
    let delta = new_value - mean;
    (mean + delta / (new_count as f64), new_count)
}

/// Single quantile estimation with the P^2 algorithm
///
/// The P^2 algorithm estimates a quantile dynamically without storing samples. Instead of
/// storing the whole sample cumulative distribution, only five points (markers) are stored. The heights
/// of these markers are the minimum and the maximum of the samples and the current estimates of the
/// (p/2)-, p- and (1+p)/2-quantiles. Their positions are equal to the number
/// of samples that are smaller or equal to the markers. Each time a new samples is recorded, the
/// positions of the markers are updated and if necessary their heights are adjusted using a piecewise-
/// parabolic formula.
///
/// For further details, see
///
/// R. Jain and I. Chlamtac, The P^2 algorithm for dynamic calculation of quantiles and
/// histograms without storing observations, Communications of the ACM,
/// Volume 28 (October), Number 10, 1985, p. 1076-1085.
/// <https://www.cse.wustl.edu/~jain/papers/ftp/psqr.pdf>
///
#[derive(Debug, Clone, Copy)]
pub struct PSquareQuantileEstimator<T>
where
    T: AsPrimitive<f64>,
{
    quantile: f64,
    positions: [i64; 5],
    markers: [f64; 5],
    desired: [f64; 5],
    increment: [f64; 5],
    sample_count: u64,
    _phantom: PhantomData<T>,
}

impl<T> PSquareQuantileEstimator<T>
where
    T: AsPrimitive<f64>,
{
    /// Creates a new estimator for the given quantile. The estimator is
    /// update with all valid values from the given `initial_samples`.
    ///
    /// # Note
    /// The initial samples must at least contain 5 valid elements
    /// (i.e., 5 elements that satisfy `f64::is_finite`).
    ///
    /// # Panics
    /// If the given quantile is not within the interval (0,1).
    ///
    /// # Errors
    /// If the `initial_samples` contain less than 5 valid elements.
    pub fn new(
        quantile: f64,
        initial_samples: &[T],
    ) -> Result<PSquareQuantileEstimator<T>, StatisticsError> {
        assert!(
            quantile > 0.0 && quantile < 1.0,
            "The desired quantile must be in the interval (0,1)"
        );

        // Initialize marker positions
        let positions = [1, 2, 3, 4, 5];

        // Initialize desired marker positions
        let desired = [
            1.0,
            1.0 + 2.0 * quantile,
            1.0 + 4.0 * quantile,
            3.0 + 2.0 * quantile,
            5.0,
        ];
        // Initialize marker increment
        let increment = [
            0.0,
            quantile / 2.0,
            quantile,
            f64::midpoint(1.0, quantile),
            1.0,
        ];

        // Initialize marker values
        let mut markers = [0.0; 5];
        let mut iter = initial_samples
            .iter()
            .map(|v| v.as_())
            .filter(|v| v.is_finite());
        let mut sample_count = 0;

        for v in &mut iter {
            markers[sample_count] = v;
            sample_count += 1;
            if sample_count > 4 {
                break;
            }
        }

        // We require at least 5 valid initial samples
        if sample_count < 5 {
            return Err(StatisticsError::Initialization {
                reason: "Insufficient valid samples.".to_owned(),
            });
        }

        markers
            .sort_unstable_by(|a, b| a.partial_cmp(b).expect("Infinite values are filtered out"));

        let mut result = PSquareQuantileEstimator {
            quantile,
            positions,
            markers,
            desired,
            increment,
            sample_count: sample_count as u64,
            _phantom: PhantomData {},
        };

        // Add remaining values that are not required for the initialization
        for v in iter {
            result.update_f64(v);
        }
        Ok(result)
    }

    fn marker_value(&self, idx: usize) -> f64 {
        self.markers[idx]
    }

    /// Returns the quantile to estimate
    pub fn quantile(&self) -> f64 {
        self.quantile
    }

    /// Returns the number of samples seen so far
    pub fn sample_count(&self) -> u64 {
        self.sample_count
    }

    /// Returns the minimum of the samples seen so far
    pub fn min(&self) -> f64 {
        self.marker_value(0)
    }

    /// Returns the minimum of the samples seen so far
    pub fn max(&self) -> f64 {
        self.marker_value(4)
    }

    /// Returns the quantile estimate based on the samples seen so far
    pub fn quantile_estimate(&self) -> f64 {
        self.marker_value(2)
    }

    /// Returns the value of the second marker (i.e., an estimate of the p/2 quantile).
    pub fn marker2(&self) -> f64 {
        self.marker_value(1)
    }

    /// Returns the value of the fourth marker (i.e., an estimate of the (1+p)/2 quantile).
    pub fn marker4(&self) -> f64 {
        self.marker_value(3)
    }

    /// Updates the estimator with the given sample.
    /// # Note
    ///
    /// A `sample` that does not satisfy `f64::is_finite` is silently ignored.
    pub fn update(&mut self, sample: T) {
        self.update_f64(sample.as_());
    }

    /// Updates the estimator with the given sample.
    fn update_f64(&mut self, val: f64) {
        // Ignore infinite values
        if !val.is_finite() {
            return;
        }

        self.sample_count += 1;

        // Find bucket
        let idx = if val < self.markers[0] {
            self.markers[0] = val;
            0
        } else if val < self.markers[1] {
            0
        } else if val < self.markers[2] {
            1
        } else if val < self.markers[3] {
            2
        } else if val < self.markers[4] {
            3
        } else {
            self.markers[4] = val;
            3
        };

        // Shift marker positions
        for position in &mut self.positions[idx + 1..] {
            *position += 1;
        }

        // Update desired positions
        for i in 0..5 {
            self.desired[i] += self.increment[i];
        }

        // Adjust marker height
        for i in 1..4 {
            let delta = self.desired[i] - self.positions[i] as f64;

            // Check if an adjustment is required
            if delta >= 1.0 && self.positions[i + 1] - self.positions[i] > 1
                || delta <= -1.0 && self.positions[i - 1] - self.positions[i] < -1
            {
                let delta = delta.signum();

                // Apply p^2 formula
                let mut val = self.estimate_marker_psquare(i, delta);

                // Apply linear estimation if value is invalid
                if self.markers[i - 1] >= val || val >= self.markers[i + 1] {
                    val = self.estimate_marker_linear(i, delta);
                }
                self.markers[i] = val;
                self.positions[i] += delta as i64;
            }
        }
    }

    /// Estimates the new value of the `i-th` marker linearly
    fn estimate_marker_linear(&self, i: usize, delta: f64) -> f64 {
        let neighbor_idx = if delta < 0.0 { i - 1 } else { i + 1 };
        self.markers[i]
            + delta
                * ((self.markers[neighbor_idx] - self.markers[i])
                    / (self.positions[neighbor_idx] - self.positions[i]) as f64)
    }

    /// Estimates the new value of the `i-th` marker using the p^2 method
    fn estimate_marker_psquare(&self, i: usize, delta: f64) -> f64 {
        let pos = self.positions[i] as f64;
        let pos_prev = self.positions[i - 1] as f64;
        let pos_next = self.positions[i + 1] as f64;

        let base = delta / (pos_next - pos_prev);
        let left =
            (pos - pos_prev + delta) * ((self.markers[i + 1] - self.markers[i]) / (pos_next - pos));
        let right =
            (pos_next - pos - delta) * ((self.markers[i] - self.markers[i - 1]) / (pos - pos_prev));
        self.markers[i] + base * (left + right) //* pos
    }
}

#[derive(Debug, Copy, Clone)]
pub enum SafePSquareQuantileEstimator<T: AsPrimitive<f64>> {
    Values {
        quantile: f64,
        samples: [T; 5],
        num_samples: usize,
    },
    Estimator(PSquareQuantileEstimator<T>),
}

impl<T: AsPrimitive<f64>> SafePSquareQuantileEstimator<T> {
    /// Creates a new estimator for the given quantile.
    ///
    /// Uses all values for up to 5 samples.
    /// Then, it uses the P^2 algorithm to estimate the quantile.
    ///
    /// # Errors
    ///  - If the given quantile is not within the interval (0,1).
    ///  - If the `initial_sample` is not finite.
    ///
    pub fn new(quantile: f64, initial_sample: T) -> Result<Self, StatisticsError> {
        if quantile <= 0.0 || quantile >= 1.0 {
            return Err(StatisticsError::Initialization {
                reason: "The desired quantile must be in the interval (0,1)".into(),
            });
        }
        if !f64::is_finite(initial_sample.as_()) {
            return Err(StatisticsError::Initialization {
                reason: "The initial sample must be finite".into(),
            });
        }

        Ok(Self::Values {
            quantile,
            samples: [initial_sample; 5],
            num_samples: 1,
        })
    }

    /// Returns the quantile to estimate
    ///
    pub fn quantile_estimate(&self) -> f64 {
        match self {
            Self::Values {
                quantile,
                samples,
                num_samples,
            } => {
                fn position(n: usize, quantile: f64) -> usize {
                    f64::floor(n as f64 * quantile) as usize
                }

                if num_samples.is_even() {
                    let upper = samples[position(*num_samples, *quantile)].as_();
                    let lower = samples[position(*num_samples - 1, *quantile)].as_();
                    f64::midpoint(upper, lower)
                } else {
                    samples[position(*num_samples, *quantile)].as_()
                }
            }
            Self::Estimator(estimator) => estimator.quantile_estimate(),
        }
    }

    /// Returns the quantile that's being estimated
    pub fn quantile_arg(&self) -> f64 {
        match self {
            Self::Values { quantile, .. } => *quantile,
            Self::Estimator(estimator) => estimator.quantile(),
        }
    }

    /// Updates the estimator with the given sample.
    ///
    /// # Note
    /// A `sample` that does not satisfy `f64::is_finite` is silently ignored.
    ///
    /// # Panics
    ///
    /// Must not panic.
    ///
    pub fn update(&mut self, sample: T) {
        match self {
            Self::Values {
                quantile,
                samples,
                num_samples,
            } => {
                if !f64::is_finite(sample.as_()) {
                    return;
                }

                // keep the samples sorted, since `quantile_estimate` reads them by position
                let position =
                    samples[..*num_samples].partition_point(|value| value.as_() <= sample.as_());
                samples.copy_within(position..*num_samples, position + 1);
                samples[position] = sample;
                *num_samples += 1;

                if *num_samples < 5 {
                    return;
                }

                let estimator = PSquareQuantileEstimator::new(*quantile, samples.as_slice())
                    .expect("at least 5 valid samples");

                *self = Self::Estimator(estimator);
            }
            Self::Estimator(estimator) => estimator.update(sample),
        }
    }
}

/// Single quantile estimation with the P^2 algorithm
///
/// The P^2 algorithm computes an approximate equi-probable b-bucket histogram with. Instead of
/// storing the whole sample cumulative distribution, only b+1 (markers) are stored. The heights
/// of these markers are the minimum and the maximum of the samples and the current estimates of the
/// 1/b, 2/b, ..., (b-1)/b-quantiles. Their positions are equal to the number
/// of samples that are smaller or equal to the markers. Each time a new sample is recorded, the
/// positions of the markers are updated and if necessary their heights are adjusted using a piecewise-
/// parabolic formula.
///
/// For further details, see
///
/// R. Jain and I. Chlamtac, The P^2 algorithm for dynamic calculation of quantiles and
/// histograms without storing observations, Communications of the ACM,
/// Volume 28 (October), Number 10, 1985, p. 1076-1085.
/// <https://www.cse.wustl.edu/~jain/papers/ftp/psqr.pdf>
///
#[derive(Debug)]
pub struct PSquareHistogram<T>
where
    T: AsPrimitive<f64>,
{
    markers: Vec<Marker>,
    bucket_count: usize,
    sample_count: u64,
    _phantom: PhantomData<T>,
}

impl<T> PSquareHistogram<T>
where
    T: AsPrimitive<f64>,
{
    /// Creates a new histogram with `bucket_count` buckets. The
    /// histogram is updated with all valid values from the given
    /// `initial_samples`.
    ///
    /// # Note
    /// The initial samples must at least contain (`bucket_count`+1) valid elements
    /// (i.e., elements that satisfy `f64::is_finite`).
    ///
    /// # Panics
    /// If the given `bucket_count` is 0.
    ///
    /// # Errors
    /// If the `initial_samples` contain less than (`bucket_count`+1) valid elements.
    pub fn new(
        bucket_count: usize,
        initial_samples: &[T],
    ) -> Result<PSquareHistogram<T>, StatisticsError> {
        assert!(bucket_count > 0, "bucket_count must be > 0");

        let mut values = Vec::with_capacity(bucket_count + 1);
        let mut iter = initial_samples
            .iter()
            .map(|v| v.as_())
            .filter(|v| v.is_finite());
        let mut sample_count = 0;

        for v in &mut iter {
            values.push(v);
            sample_count += 1;
            if sample_count > bucket_count {
                break;
            }
        }

        // We require at least 5 valid initial samples
        if sample_count <= bucket_count {
            return Err(StatisticsError::Initialization {
                reason: "Insufficient valid samples.".to_owned(),
            });
        }
        values.sort_unstable_by(|a, b| a.partial_cmp(b).expect("Infinite values are filtered out"));

        // Create markers
        let mut markers = Vec::with_capacity(values.len());
        for (idx, v) in values.into_iter().enumerate() {
            markers.push(Marker {
                marker: v,
                position: idx as i64 + 1,
            });
        }

        let mut result = PSquareHistogram {
            markers,
            bucket_count,
            sample_count: sample_count as u64,
            _phantom: PhantomData {},
        };

        // Add remaining values
        for v in iter {
            result.update_f64(v);
        }
        Ok(result)
    }

    /// Updates the estimator with the given sample.
    ///
    /// # Note
    /// A `sample` that does not satisfy `f64::is_finite` is silently ignored.
    pub fn update(&mut self, sample: T) {
        self.update_f64(sample.as_());
    }

    /// Updates the histogram with the given sample.
    fn update_f64(&mut self, val: f64) {
        // Ignore infinite values
        if !val.is_finite() {
            return;
        }

        self.sample_count += 1;

        let k = self.find_k(val);

        for m in &mut self.markers[k + 1..] {
            m.position += 1;
        }

        for i in 1..self.bucket_count {
            let window = &mut self.markers[i - 1..=i + 1];

            let desired_pos =
                1.0 + (i as f64) * (self.sample_count as f64 - 1.0) / self.bucket_count as f64;
            let delta = desired_pos - window[1].position as f64;

            if delta >= 1.0 && window[2].position - window[1].position > 1
                || delta <= -1.0 && window[0].position - window[1].position < -1
            {
                let sign = delta.signum();

                // Apply p^2 formula
                let mut val = Self::estimate_marker_psquare(window, sign);

                // Apply linear estimation if value is invalid
                if window[0].marker >= val || val >= window[2].marker {
                    val = Self::estimate_marker_linear(window, sign);
                }
                window[1].marker = val;
                window[1].position += delta as i64;
            }
        }
    }

    /// Returns the histogram for the samples seen so far.
    pub fn histogram(&self) -> Vec<PSquareHistogramBucket> {
        let mut result = Vec::with_capacity(self.bucket_count);

        for w in self.markers.windows(2) {
            result.push(PSquareHistogramBucket {
                bounds: (w[0].marker..w[1].marker),
                frequency: (w[1].position - w[0].position) as u64,
            });
        }
        result[0].frequency += 1;
        result
    }

    /// Returns the number of samples seen so far
    pub fn sample_count(&self) -> u64 {
        self.sample_count
    }

    /// Finds the bucket for the given value
    fn find_k(&mut self, v: f64) -> usize {
        for (idx, m) in self.markers.iter_mut().enumerate() {
            if v < m.marker {
                // New minimum
                if idx == 0 {
                    m.marker = v;
                    return idx;
                }
                return idx - 1;
            }
        }
        // New maximum
        self.markers.last_mut().expect("Impossible").marker = v;
        self.markers.len() - 2
    }

    /// Estimates the new value of the marker at `window[1]` linearly
    fn estimate_marker_linear(window: &[Marker], delta: f64) -> f64 {
        let neighbor_idx = (delta + 1.0) as usize;
        window[1].marker
            + delta
                * ((window[neighbor_idx].marker - window[1].marker)
                    / (window[neighbor_idx].position - window[1].position) as f64)
    }

    /// Estimates the new value of the marker at `window[1]` using the p^2 method
    fn estimate_marker_psquare(window: &[Marker], sign: f64) -> f64 {
        let pos = window[1].position as f64;
        let pos_prev = window[0].position as f64;
        let pos_next = window[2].position as f64;

        let base = sign / (pos_next - pos_prev);
        let left =
            (pos - pos_prev + sign) * ((window[2].marker - window[1].marker) / (pos_next - pos));
        let right =
            (pos_next - pos - sign) * ((window[1].marker - window[0].marker) / (pos - pos_prev));
        window[1].marker + base * (left + right) //* pos
    }
}

#[derive(Debug)]
struct Marker {
    position: i64,
    marker: f64,
}

/// Represents a single bucket of a `PSquareHistogram`
#[derive(Debug)]
pub struct PSquareHistogramBucket {
    bounds: Range<f64>,
    frequency: u64,
}

impl PSquareHistogramBucket {
    /// Returns the bounds of this bucket.
    pub fn bounds(&self) -> Range<f64> {
        self.bounds.clone()
    }

    /// Returns the number of elements within this bucket.
    pub fn frequency(&self) -> u64 {
        self.frequency
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::seq::SliceRandom;

    #[test]
    #[allow(clippy::too_many_lines)]
    fn test_paper_example() {
        let data = vec![
            0.02, 0.15, 0.74, 3.39, 0.83, 22.37, 10.15, 15.43, 38.62, 15.92, 34.60, 10.28, 1.47,
            0.40, 0.05, 11.39, 0.27, 0.42, 0.09, 11.37,
        ];

        let expected_markers = [
            [0.02, 0.15, 0.74, 0.83, 22.37],
            [0.02, 0.15, 0.74, 4.465, 22.37],
            [
                0.02,
                0.15,
                2.178_333_333_333_333,
                8.592_500_000_000_001,
                22.37,
            ],
            [
                0.02,
                0.869_444_444_444_444_2,
                4.752_685_185_185_185,
                15.516_990_740_740_741,
                38.62,
            ],
            [
                0.02,
                0.869_444_444_444_444_2,
                4.752_685_185_185_185,
                15.516_990_740_740_741,
                38.62,
            ],
            [
                0.02,
                0.869_444_444_444_444_2,
                9.274_704_861_111_111,
                21.572_663_194_444_445,
                38.62,
            ],
            [
                0.02,
                0.869_444_444_444_444_2,
                9.274_704_861_111_111,
                21.572_663_194_444_445,
                38.62,
            ],
            [
                0.02,
                2.132_463_107_638_888_5,
                9.274_704_861_111_111,
                21.572_663_194_444_445,
                38.62,
            ],
            [
                0.02,
                2.132_463_107_638_888_5,
                9.274_704_861_111_111,
                21.572_663_194_444_445,
                38.62,
            ],
            [
                0.02,
                0.730_843_171_296_295_7,
                6.297_302_000_661_376,
                21.572_663_194_444_445,
                38.62,
            ],
            [
                0.02,
                0.730_843_171_296_295_7,
                6.297_302_000_661_376,
                21.572_663_194_444_445,
                38.62,
            ],
            [
                0.02,
                0.588_674_537_037_036_5,
                6.297_302_000_661_376,
                17.203_904_274_140_214,
                38.62,
            ],
            [
                0.02,
                0.588_674_537_037_036_5,
                6.297_302_000_661_376,
                17.203_904_274_140_214,
                38.62,
            ],
            [
                0.02,
                0.493_895_447_530_863_8,
                4.440_634_353_260_337,
                17.203_904_274_140_214,
                38.62,
            ],
            [
                0.02,
                0.493_895_447_530_863_8,
                4.440_634_353_260_337,
                17.203_904_274_140_214,
                38.62,
            ],
        ];

        let expected_positions: [[i64; 5]; 15] = [
            [1, 2, 3, 4, 6],
            [1, 2, 3, 5, 7],
            [1, 2, 4, 6, 8],
            [1, 3, 5, 7, 9],
            [1, 3, 5, 7, 10],
            [1, 3, 6, 8, 11],
            [1, 3, 6, 9, 12],
            [1, 4, 7, 10, 13],
            [1, 5, 8, 11, 14],
            [1, 5, 8, 12, 15],
            [1, 5, 8, 13, 16],
            [1, 5, 9, 13, 17],
            [1, 6, 10, 14, 18],
            [1, 6, 10, 15, 19],
            [1, 6, 10, 16, 20],
        ];

        let mut estimator = PSquareQuantileEstimator::new(0.5, &data.as_slice()[0..5]).unwrap();

        for (idx, &v) in data.as_slice()[5..].iter().enumerate() {
            estimator.update(v);
            assert_eq!(expected_positions[idx], estimator.positions);
            for (i, &item) in expected_markers[idx].iter().enumerate().take(5) {
                float_cmp::assert_approx_eq!(f64, item, estimator.markers[i]);
            }
        }
    }

    #[test]
    fn test_all_markers() {
        let mut data = Vec::<i32>::with_capacity(100_000);

        for v in 1..=100_000 {
            data.push(v);
        }

        let mut rng = rand::rng();
        data.shuffle(&mut rng);

        let estimator = PSquareQuantileEstimator::new(0.5, data.as_slice()).unwrap();

        float_cmp::assert_approx_eq!(f64, 1.0, estimator.min());
        float_cmp::assert_approx_eq!(f64, 100_000.0, estimator.max());
        assert!((50000.0 - estimator.quantile_estimate()).abs() < 50.0);
        assert!((25000.0 - estimator.marker2()).abs() < 50.0);
        assert!((75000.0 - estimator.marker4()).abs() < 50.0);
    }

    #[test]
    fn test_bad_initial_value() {
        let initial = vec![0.02, 0.15, f64::NAN, 3.39, 0.83];
        let estimator = PSquareQuantileEstimator::new(0.5, initial.as_slice());
        assert!(estimator.is_err());
    }

    #[test]
    fn test_bad_value() {
        let initial = vec![0.02, 0.15, 0.74, 3.39, 0.83];

        let mut estimator = PSquareQuantileEstimator::new(0.5, initial.as_slice()).unwrap();

        let samples = estimator.sample_count();

        estimator.update(f64::NAN);

        assert_eq!(samples, estimator.sample_count());

        estimator.update(42.0);

        assert_eq!(samples + 1, estimator.sample_count());
    }

    #[test]
    #[should_panic = "The desired quantile must be in the interval (0,1)"]
    fn test_bad_quantile() {
        let initial = vec![0.02, 0.15, 0.74, 3.39, 0.83];
        PSquareQuantileEstimator::new(1.2, initial.as_slice()).unwrap();
    }

    #[test]
    #[should_panic = "The desired quantile must be in the interval (0,1)"]
    fn test_bad_quantile2() {
        let initial = vec![0.02, 0.15, 0.74, 3.39, 0.83];
        PSquareQuantileEstimator::new(-1.0, initial.as_slice()).unwrap();
    }

    #[test]
    fn test_histogram() {
        let data = [
            0.02, 0.15, 0.74, 3.39, 0.83, 22.37, 10.15, 15.43, 38.62, 15.92, 34.60, 10.28, 1.47,
            0.40, 0.05, 11.39, 0.27, 0.42, 0.09, 11.37,
        ];

        let mut hist = PSquareHistogram::new(4, &data[..5]).unwrap();
        for v in &data[5..] {
            hist.update(*v);
        }

        // The quantile estimator is tested, so we compare our histogram with it to verify correctness
        let mut quant = PSquareQuantileEstimator::new(0.5, &data[..5]).unwrap();
        for v in &data[5..] {
            quant.update(*v);
        }

        let res = hist.histogram();

        float_cmp::assert_approx_eq!(f64, quant.min(), res[0].bounds.start);
        float_cmp::assert_approx_eq!(f64, quant.marker2(), res[1].bounds.start);
        float_cmp::assert_approx_eq!(f64, quant.quantile_estimate(), res[2].bounds.start);
        float_cmp::assert_approx_eq!(f64, quant.marker4(), res[3].bounds.start);
        float_cmp::assert_approx_eq!(f64, quant.max(), res[3].bounds.end);

        let fc: u64 = res.iter().map(|b| b.frequency).sum();

        assert_eq!(data.len() as u64, fc);
    }

    #[test]
    fn test_histogram_bad_initial_value() {
        let initial = vec![0.02, 0.15, f64::NAN, 3.39, 0.83];
        let estimator = PSquareHistogram::new(4, initial.as_slice());
        assert!(estimator.is_err());
    }

    #[test]
    fn test_histogram_bad_value() {
        let initial = vec![0.02, 0.15, 0.74, 3.39, 0.83];

        let mut estimator = PSquareHistogram::new(4, initial.as_slice()).unwrap();

        let samples = estimator.sample_count();

        estimator.update(f64::NAN);

        assert_eq!(samples, estimator.sample_count());

        estimator.update(42.0);

        assert_eq!(samples + 1, estimator.sample_count());
    }

    #[test]
    fn it_can_be_safely_with_1_to_4_values() {
        let mut medians = Vec::new();
        for i in 0..=5 {
            let mut estimator = SafePSquareQuantileEstimator::new(0.5, 0).unwrap();

            for v in 1..=i {
                estimator.update(v);
            }

            medians.push(estimator.quantile_estimate());
        }

        assert_eq!(
            medians,
            vec![
                0.0, // 0
                0.5, // 0,1
                1.0, // 0,1,2
                1.5, // 0,1,2,3
                2.0, // 0,1,2,3,4
                2.0, // 0,1,2,3,4,5
            ]
        );
    }

    #[test]
    fn it_estimates_quantiles_of_unsorted_values_safely() {
        let mut estimator = SafePSquareQuantileEstimator::new(0.5, 3.).unwrap();
        estimator.update(1.);
        estimator.update(4.);
        assert_eq!(estimator.quantile_estimate(), 3.);

        estimator.update(2.);
        assert_eq!(estimator.quantile_estimate(), 2.5);
    }
}
