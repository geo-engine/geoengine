use postgres_types::{FromSql, ToSql};
use serde::{Deserialize, Serialize};
use snafu::ensure;
use std::ops::Range;

use crate::{
    delegate_from_to_sql,
    error::{self, Error},
    primitives::{TimeInstance, TimeInterval, TimeStep},
    util::Result,
};

use super::time_step::num_steps;

/// Regular time steps: step `k` is `[origin + k * step, origin + (k + 1) * step)` for every integer `k`.
/// Every start is computed from the `origin`, never from another step, see [`TimeStep::step_start`].
#[derive(Debug, Copy, Clone, Serialize, Deserialize, ToSql, FromSql, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RegularTimeDimension {
    pub origin: TimeInstance,
    pub step: TimeStep,
}

impl RegularTimeDimension {
    pub fn new_with_epoch_origin(step: TimeStep) -> Self {
        Self {
            origin: TimeInstance::EPOCH_START,
            step,
        }
    }

    pub fn new(origin: TimeInstance, step: TimeStep) -> Self {
        Self { origin, step }
    }

    /// Checks whether two `RegularTimeDimension`s are compatible, i.e. have the same step and
    /// their origins align on the same time steps.
    pub fn compatible_with(&self, other: RegularTimeDimension) -> bool {
        // both directions, since monthly steps from January 31 and from February 29 meet only sometimes
        self.step.has_same_length(other.step)
            && self.valid_step(other.origin)
            && other.valid_step(self.origin)
    }

    /// Merges two compatible dimensions. The result has the step of `self` and the earlier origin.
    pub fn merge(&self, other: RegularTimeDimension) -> Option<RegularTimeDimension> {
        if self.compatible_with(other) {
            let origin = if self.origin < other.origin {
                self.origin
            } else {
                other.origin
            };
            Some(RegularTimeDimension {
                origin,
                step: self.step,
            })
        } else {
            None
        }
    }

    pub fn valid_step(&self, time: TimeInstance) -> bool {
        self.snap_prev(time).is_ok_and(|snapped| snapped == time)
    }

    pub fn valid_interval(&self, time: TimeInterval) -> bool {
        self.valid_step(time.start()) && self.valid_step(time.end())
    }

    /// The start of step `index`, i.e., `origin + index * step`, see [`TimeStep::step_start`]
    pub fn step_start(&self, index: i64) -> Result<TimeInstance> {
        self.step.step_start(self.origin, index)
    }

    /// The index of the step that contains the given `time_instance`
    pub fn step_index(&self, time_instance: TimeInstance) -> Result<i64> {
        self.step.step_index(self.origin, time_instance)
    }

    /// The index of the first step that starts at or after the given `time_instance`
    fn next_step_index(&self, time_instance: TimeInstance) -> Result<i64> {
        self.step.next_step_index(self.origin, time_instance)
    }

    /// The step that contains the given `time_instance`
    pub fn containing_step(&self, time_instance: TimeInstance) -> Result<TimeInterval> {
        let index = self.step_index(time_instance)?;
        TimeInterval::new(self.step_start(index)?, self.step_start(index + 1)?)
    }

    /// Snaps the given `time_instance` to the previous (smaller or equal) time instance
    pub fn snap_prev(&self, time_instance: TimeInstance) -> Result<TimeInstance> {
        self.step_start(self.step_index(time_instance)?)
    }

    /// Snaps the given `time_instance` to the next (larger or equal) time instance
    pub fn snap_next(&self, time_instance: TimeInstance) -> Result<TimeInstance> {
        self.step_start(self.next_step_index(time_instance)?)
    }

    /// The indexes of the steps that are fully contained in the given `time_interval`
    fn contained_indexes(&self, time_interval: TimeInterval) -> Result<Range<i64>> {
        Ok(self.next_step_index(time_interval.start())?..self.step_index(time_interval.end())?)
    }

    /// The indexes of the steps that intersect with the given `time_interval`
    fn intersected_indexes(&self, time_interval: TimeInterval) -> Result<Range<i64>> {
        Ok(self.step_index(time_interval.start())?..self.next_step_index(time_interval.end())?)
    }

    /// Returns the largest `TimeInterval` that is fully contained in the given `time_interval`.
    /// If no time steps are contained, `Ok(None)` is returned.
    pub fn contained_interval(&self, time_interval: TimeInterval) -> Result<Option<TimeInterval>> {
        let indexes = self.contained_indexes(time_interval)?;
        if indexes.is_empty() {
            return Ok(None);
        }
        TimeInterval::new(
            self.step_start(indexes.start)?,
            self.step_start(indexes.end)?,
        )
        .map(Some)
    }

    /// Returns the smallest `TimeInterval` that contains the given `time_interval`
    pub fn intersected_interval(&self, time_interval: TimeInterval) -> Result<TimeInterval> {
        let start = self.snap_prev(time_interval.start())?;
        let end = self.snap_next(time_interval.end())?;
        TimeInterval::new(start, end)
    }

    /// Returns the number of time steps that are fully contained in the given `time_interval`
    /// If no time steps are contained, `0` is returned.
    pub fn steps_contained_in(&self, time_interval: TimeInterval) -> Result<u32> {
        let indexes = self.contained_indexes(time_interval)?;
        num_steps((indexes.end - indexes.start).max(0))
    }

    /// Returns the number of time steps that intersect with the given `time_interval`
    pub fn steps_intersecting(&self, time_interval: TimeInterval) -> Result<u32> {
        let indexes = self.intersected_indexes(time_interval)?;
        num_steps(indexes.end - indexes.start)
    }

    /// Returns an iterator over all time steps that are fully contained in the given `time_interval`
    /// If no time steps are contained, `Ok(None)` is returned.
    pub fn contained_intervals(
        &self,
        time_interval: TimeInterval,
    ) -> Result<Option<impl Iterator<Item = TimeInterval>>> {
        let indexes = self.contained_indexes(time_interval)?;
        if indexes.is_empty() {
            return Ok(None);
        }
        self.intervals(indexes).map(Some)
    }

    /// Returns an iterator over all time steps that intersect with the given `time_interval`.
    /// For an instant, this is the step that contains it.
    pub fn intersecting_intervals(
        &self,
        time_interval: TimeInterval,
    ) -> Result<impl Iterator<Item = TimeInterval> + use<>> {
        let Range { start, end } = self.intersected_indexes(time_interval)?;
        self.intervals(start..end.max(start + 1))
    }

    /// The steps with the given, non-empty `indexes`
    fn intervals(&self, indexes: Range<i64>) -> Result<impl Iterator<Item = TimeInterval> + use<>> {
        ensure!(
            !self.step_start(indexes.start)?.is_min(),
            error::TimeStepIterStartMustNotBeBeginOfTime
        );
        self.step_start(indexes.end)?;

        let dimension = *self;
        let step_start = move |index| {
            dimension
                .step_start(index)
                .expect("first and last step are in range, so all steps between them are, too")
        };
        Ok(indexes.map(move |index| {
            TimeInterval::new_unchecked(step_start(index), step_start(index + 1))
        }))
    }
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum TimeDimension {
    Regular(RegularTimeDimension),
    Irregular,
}

impl TimeDimension {
    pub fn is_regular(&self) -> bool {
        matches!(self, TimeDimension::Regular(_))
    }

    pub fn origin(&self) -> Option<TimeInstance> {
        match self {
            TimeDimension::Regular(r) => Some(r.origin),
            TimeDimension::Irregular => None,
        }
    }

    pub fn new_irregular() -> Self {
        TimeDimension::Irregular
    }

    pub fn new_regular(origin: TimeInstance, step: TimeStep) -> Self {
        TimeDimension::Regular(RegularTimeDimension { origin, step })
    }

    pub fn new_regular_with_epoch(step: TimeStep) -> Self {
        TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(step))
    }

    pub fn unwrap_regular(self) -> Option<RegularTimeDimension> {
        match self {
            TimeDimension::Regular(r) => Some(r),
            TimeDimension::Irregular => None,
        }
    }
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq, ToSql, FromSql)]
#[postgres(name = "TimeDimensionDiscriminator")]
pub enum TimeDimensionDiscriminatorDbType {
    Regular,
    Irregular,
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq, ToSql, FromSql)]
#[postgres(name = "TimeDimension")]
pub struct TimeDimensionDbType {
    pub regular_dimension: Option<RegularTimeDimension>,
    pub discriminant: TimeDimensionDiscriminatorDbType,
}

impl From<&TimeDimension> for TimeDimensionDbType {
    fn from(value: &TimeDimension) -> Self {
        match value {
            TimeDimension::Regular(r) => Self {
                regular_dimension: Some(*r),
                discriminant: TimeDimensionDiscriminatorDbType::Regular,
            },
            TimeDimension::Irregular => Self {
                regular_dimension: None,
                discriminant: TimeDimensionDiscriminatorDbType::Irregular,
            },
        }
    }
}

impl TryFrom<TimeDimensionDbType> for TimeDimension {
    type Error = Error;

    fn try_from(value: TimeDimensionDbType) -> Result<Self> {
        match value.discriminant {
            TimeDimensionDiscriminatorDbType::Regular => Ok(TimeDimension::Regular(
                value
                    .regular_dimension
                    .ok_or(Error::UnexpectedInvalidDbTypeConversion)?,
            )),
            TimeDimensionDiscriminatorDbType::Irregular => Ok(TimeDimension::Irregular),
        }
    }
}

delegate_from_to_sql!(TimeDimension, TimeDimensionDbType);

#[cfg(test)]
mod tests {

    use crate::primitives::{DateTime, TimeGranularity};

    use super::*;

    #[test]
    fn test_compatible() {
        let dim1 = RegularTimeDimension::new_with_epoch_origin(TimeStep::years(1).unwrap());
        let dim2 = RegularTimeDimension::new_with_epoch_origin(TimeStep::years(1).unwrap());
        assert!(dim1.compatible_with(dim2));
        assert!(dim2.compatible_with(dim1));
        let dim3 = RegularTimeDimension::new(
            DateTime::new_utc(2020, 1, 1, 0, 0, 0).into(),
            TimeStep::years(1).unwrap(),
        );
        assert!(dim1.compatible_with(dim3));
        assert!(dim3.compatible_with(dim1));
        let dim4 = RegularTimeDimension::new(
            DateTime::new_utc(2021, 2, 1, 0, 0, 0).into(),
            TimeStep::years(1).unwrap(),
        );
        assert!(!dim1.compatible_with(dim4));
        assert!(!dim4.compatible_with(dim1));

        let dim5 = RegularTimeDimension::new(
            DateTime::new_utc(2021, 2, 1, 0, 0, 0).into(),
            TimeStep::years(7).unwrap(),
        );
        assert!(!dim1.compatible_with(dim5));
        assert!(!dim5.compatible_with(dim1));
    }

    #[test]
    fn test_merge() {
        let dim1 = RegularTimeDimension::new_with_epoch_origin(TimeStep::years(1).unwrap());
        let dim2 = RegularTimeDimension::new_with_epoch_origin(TimeStep::years(1).unwrap());
        assert_eq!(dim1.merge(dim2).unwrap(), dim1);
        let dim3 = RegularTimeDimension::new(
            DateTime::new_utc(2020, 1, 1, 0, 0, 0).into(),
            TimeStep::years(1).unwrap(),
        );
        assert_eq!(dim1.merge(dim3).unwrap(), dim1);
        let dim4 = RegularTimeDimension::new(
            DateTime::new_utc(2021, 1, 1, 0, 0, 0).into(),
            TimeStep::years(2).unwrap(),
        );
        assert!(dim1.merge(dim4).is_none());
    }

    #[test]
    fn test_snap() {
        let dim = RegularTimeDimension::new_with_epoch_origin(TimeStep::years(1).unwrap());
        let time = DateTime::new_utc(2023, 6, 15, 12, 0, 0).into();
        let snapped_prev = dim.snap_prev(time).unwrap();
        assert_eq!(snapped_prev, DateTime::new_utc(2023, 1, 1, 0, 0, 0).into());
        let snapped_next = dim.snap_next(time).unwrap();
        assert_eq!(snapped_next, DateTime::new_utc(2024, 1, 1, 0, 0, 0).into());
    }

    #[test]
    fn test_contained_interval() {
        let dim = RegularTimeDimension::new_with_epoch_origin(TimeStep::years(1).unwrap());
        let interval = TimeInterval::new(
            DateTime::new_utc(2020, 6, 15, 0, 0, 0),
            DateTime::new_utc(2023, 6, 15, 0, 0, 0),
        )
        .unwrap();
        let contained = dim.contained_interval(interval).unwrap().unwrap();
        assert_eq!(
            contained,
            TimeInterval::new(
                DateTime::new_utc(2021, 1, 1, 0, 0, 0),
                DateTime::new_utc(2023, 1, 1, 0, 0, 0)
            )
            .unwrap()
        );
    }

    #[test]
    fn test_intersected_interval() {
        let dim = RegularTimeDimension::new_with_epoch_origin(TimeStep::years(1).unwrap());
        let interval = TimeInterval::new(
            DateTime::new_utc(2020, 6, 15, 0, 0, 0),
            DateTime::new_utc(2023, 6, 15, 0, 0, 0),
        )
        .unwrap();
        let intersected = dim.intersected_interval(interval).unwrap();
        assert_eq!(
            intersected,
            TimeInterval::new(
                DateTime::new_utc(2020, 1, 1, 0, 0, 0),
                DateTime::new_utc(2024, 1, 1, 0, 0, 0)
            )
            .unwrap()
        );
    }

    #[test]
    fn test_steps_contained_in() {
        let dim = RegularTimeDimension::new_with_epoch_origin(TimeStep::years(1).unwrap());
        let interval = TimeInterval::new(
            DateTime::new_utc(2020, 6, 15, 0, 0, 0),
            DateTime::new_utc(2023, 6, 15, 0, 0, 0),
        )
        .unwrap();
        let steps = dim.steps_contained_in(interval).unwrap();
        assert_eq!(steps, 2);
    }

    #[test]
    fn test_steps_intersecting() {
        let dim = RegularTimeDimension::new_with_epoch_origin(TimeStep::years(1).unwrap());
        let interval = TimeInterval::new(
            DateTime::new_utc(2020, 6, 15, 0, 0, 0),
            DateTime::new_utc(2023, 6, 15, 0, 0, 0),
        )
        .unwrap();
        let steps = dim.steps_intersecting(interval).unwrap();
        assert_eq!(steps, 4);
    }

    #[test]
    fn test_contained_intervals() {
        let dim = RegularTimeDimension::new_with_epoch_origin(TimeStep::years(1).unwrap());
        let interval = TimeInterval::new(
            DateTime::new_utc(2020, 6, 15, 0, 0, 0),
            DateTime::new_utc(2023, 6, 15, 0, 0, 0),
        )
        .unwrap();
        let contained = dim.contained_intervals(interval).unwrap().unwrap();
        let contained: Vec<TimeInterval> = contained.collect();
        assert_eq!(
            contained,
            vec![
                TimeInterval::new(
                    DateTime::new_utc(2021, 1, 1, 0, 0, 0),
                    DateTime::new_utc(2022, 1, 1, 0, 0, 0)
                )
                .unwrap(),
                TimeInterval::new(
                    DateTime::new_utc(2022, 1, 1, 0, 0, 0),
                    DateTime::new_utc(2023, 1, 1, 0, 0, 0)
                )
                .unwrap(),
            ]
        );
    }

    #[test]
    fn test_intersecting_intervals() {
        let dim = RegularTimeDimension::new_with_epoch_origin(TimeStep::years(1).unwrap());
        let interval = TimeInterval::new(
            DateTime::new_utc(2020, 6, 15, 0, 0, 0),
            DateTime::new_utc(2023, 6, 15, 0, 0, 0),
        )
        .unwrap();
        let intersecting = dim.intersecting_intervals(interval).unwrap();
        let intersecting: Vec<TimeInterval> = intersecting.collect();
        assert_eq!(
            intersecting,
            vec![
                TimeInterval::new(
                    DateTime::new_utc(2020, 1, 1, 0, 0, 0),
                    DateTime::new_utc(2021, 1, 1, 0, 0, 0)
                )
                .unwrap(),
                TimeInterval::new(
                    DateTime::new_utc(2021, 1, 1, 0, 0, 0),
                    DateTime::new_utc(2022, 1, 1, 0, 0, 0)
                )
                .unwrap(),
                TimeInterval::new(
                    DateTime::new_utc(2022, 1, 1, 0, 0, 0),
                    DateTime::new_utc(2023, 1, 1, 0, 0, 0)
                )
                .unwrap(),
                TimeInterval::new(
                    DateTime::new_utc(2023, 1, 1, 0, 0, 0),
                    DateTime::new_utc(2024, 1, 1, 0, 0, 0)
                )
                .unwrap(),
            ]
        );
    }

    fn date(year: i32, month: u8, day: u8) -> TimeInstance {
        DateTime::new_utc(year, month, day, 0, 0, 0).into()
    }

    /// The gap-free intervals between `bounds`
    fn intervals_between(bounds: &[TimeInstance]) -> Vec<TimeInterval> {
        bounds
            .windows(2)
            .map(|w| TimeInterval::new(w[0], w[1]).unwrap())
            .collect()
    }

    fn monthly_from_january_31() -> RegularTimeDimension {
        RegularTimeDimension::new(date(2020, 1, 31), TimeStep::months(1).unwrap())
    }

    fn yearly_from_leap_day() -> RegularTimeDimension {
        RegularTimeDimension::new(date(2020, 2, 29), TimeStep::years(1).unwrap())
    }

    #[test]
    fn it_intersects_month_steps_from_the_last_day_of_a_month() {
        let query = TimeInterval::new(date(2020, 1, 31), date(2020, 5, 31)).unwrap();

        let steps: Vec<TimeInterval> = monthly_from_january_31()
            .intersecting_intervals(query)
            .unwrap()
            .collect();

        assert_eq!(
            steps,
            intervals_between(&[
                date(2020, 1, 31),
                date(2020, 2, 29),
                date(2020, 3, 31),
                date(2020, 4, 30),
                date(2020, 5, 31),
            ])
        );
    }

    #[test]
    fn it_intersects_month_steps_from_the_last_day_of_a_month_with_an_unaligned_query() {
        let query = TimeInterval::new(date(2020, 2, 10), date(2020, 5, 1)).unwrap();

        let steps: Vec<TimeInterval> = monthly_from_january_31()
            .intersecting_intervals(query)
            .unwrap()
            .collect();

        assert_eq!(
            steps,
            intervals_between(&[
                date(2020, 1, 31),
                date(2020, 2, 29),
                date(2020, 3, 31),
                date(2020, 4, 30),
                date(2020, 5, 31),
            ])
        );
    }

    #[test]
    fn it_contains_month_steps_from_the_last_day_of_a_month() {
        let query = TimeInterval::new(date(2020, 1, 31), date(2020, 5, 31)).unwrap();

        let steps: Vec<TimeInterval> = monthly_from_january_31()
            .contained_intervals(query)
            .unwrap()
            .unwrap()
            .collect();

        assert_eq!(
            steps,
            intervals_between(&[
                date(2020, 1, 31),
                date(2020, 2, 29),
                date(2020, 3, 31),
                date(2020, 4, 30),
                date(2020, 5, 31),
            ])
        );
    }

    #[test]
    fn it_contains_month_steps_from_the_last_day_of_a_month_with_an_unaligned_query() {
        let query = TimeInterval::new(date(2020, 2, 10), date(2020, 5, 1)).unwrap();

        let steps: Vec<TimeInterval> = monthly_from_january_31()
            .contained_intervals(query)
            .unwrap()
            .unwrap()
            .collect();

        assert_eq!(
            steps,
            intervals_between(&[date(2020, 2, 29), date(2020, 3, 31), date(2020, 4, 30)])
        );
    }

    #[test]
    fn it_snaps_to_the_previous_month_step_from_the_last_day_of_a_month() {
        let dimension = monthly_from_january_31();

        assert_eq!(
            dimension.snap_prev(date(2020, 3, 15)).unwrap(),
            date(2020, 2, 29)
        );
        assert_eq!(
            dimension.snap_prev(date(2020, 2, 29)).unwrap(),
            date(2020, 2, 29)
        );
        assert_eq!(
            dimension.snap_prev(date(2020, 2, 10)).unwrap(),
            date(2020, 1, 31)
        );
    }

    #[test]
    fn it_snaps_to_the_next_month_step_from_the_last_day_of_a_month() {
        let dimension = monthly_from_january_31();

        assert_eq!(
            dimension.snap_next(date(2020, 2, 10)).unwrap(),
            date(2020, 2, 29)
        );
        assert_eq!(
            dimension.snap_next(date(2020, 3, 15)).unwrap(),
            date(2020, 3, 31)
        );
    }

    #[test]
    fn it_intersects_year_steps_from_a_leap_day() {
        let query = TimeInterval::new(date(2020, 2, 29), date(2024, 2, 29)).unwrap();

        let steps: Vec<TimeInterval> = yearly_from_leap_day()
            .intersecting_intervals(query)
            .unwrap()
            .collect();

        assert_eq!(
            steps,
            intervals_between(&[
                date(2020, 2, 29),
                date(2021, 2, 28),
                date(2022, 2, 28),
                date(2023, 2, 28),
                date(2024, 2, 29),
            ])
        );
    }

    #[test]
    fn it_contains_year_steps_from_a_leap_day() {
        let query = TimeInterval::new(date(2020, 2, 29), date(2024, 2, 29)).unwrap();

        let steps: Vec<TimeInterval> = yearly_from_leap_day()
            .contained_intervals(query)
            .unwrap()
            .unwrap()
            .collect();

        assert_eq!(
            steps,
            intervals_between(&[
                date(2020, 2, 29),
                date(2021, 2, 28),
                date(2022, 2, 28),
                date(2023, 2, 28),
                date(2024, 2, 29),
            ])
        );
    }

    #[test]
    fn it_snaps_to_year_steps_from_a_leap_day() {
        let dimension = yearly_from_leap_day();

        assert_eq!(
            dimension.snap_prev(date(2021, 6, 1)).unwrap(),
            date(2021, 2, 28)
        );
        assert_eq!(
            dimension.snap_prev(date(2024, 6, 1)).unwrap(),
            date(2024, 2, 29)
        );
        assert_eq!(
            dimension.snap_next(date(2021, 6, 1)).unwrap(),
            date(2022, 2, 28)
        );
    }

    #[test]
    fn it_steps_backwards_from_the_last_day_of_a_month() {
        let dimension = monthly_from_january_31();

        assert_eq!(dimension.step_start(-1).unwrap(), date(2019, 12, 31));
        assert_eq!(dimension.step_start(-2).unwrap(), date(2019, 11, 30));
        assert_eq!(dimension.step_start(-11).unwrap(), date(2019, 2, 28));
        assert_eq!(dimension.step_index(date(2019, 2, 28)).unwrap(), -11);
        assert_eq!(dimension.step_index(date(2019, 2, 27)).unwrap(), -12);

        let query = TimeInterval::new(date(2019, 2, 27), date(2019, 5, 1)).unwrap();
        assert_eq!(
            dimension
                .intersecting_intervals(query)
                .unwrap()
                .collect::<Vec<_>>(),
            intervals_between(&[
                date(2019, 1, 31),
                date(2019, 2, 28),
                date(2019, 3, 31),
                date(2019, 4, 30),
                date(2019, 5, 31),
            ])
        );
        assert_eq!(dimension.steps_intersecting(query).unwrap(), 4);
        assert_eq!(dimension.steps_contained_in(query).unwrap(), 2);
    }

    #[test]
    fn it_does_not_merge_month_steps_that_meet_only_sometimes() {
        let step = TimeStep::months(1).unwrap();
        let from_january_31 = monthly_from_january_31();
        let from_february_29 = RegularTimeDimension::new(date(2020, 2, 29), step);

        assert!(!from_january_31.compatible_with(from_february_29));
        assert!(!from_february_29.compatible_with(from_january_31));
        assert!(
            from_january_31.compatible_with(RegularTimeDimension::new(date(2020, 3, 31), step))
        );
    }

    #[test]
    fn it_returns_an_error_for_steps_out_of_range() {
        for step in [TimeStep::days(1).unwrap(), TimeStep::months(1).unwrap()] {
            let dimension = RegularTimeDimension::new_with_epoch_origin(step);

            assert!(dimension.snap_next(TimeInstance::MAX).is_err());
            assert!(
                dimension
                    .intersecting_intervals(TimeInterval::default())
                    .is_err()
            );
        }
    }

    #[test]
    fn it_returns_an_error_for_a_step_of_zero() {
        let dimension = RegularTimeDimension::new_with_epoch_origin(TimeStep {
            granularity: TimeGranularity::Months,
            step: 0,
        });

        assert!(dimension.snap_prev(date(2020, 1, 1)).is_err());
    }

    #[test]
    fn it_answers_all_queries_from_the_steps_from_the_origin() {
        const NUMBER_OF_TIMES: i64 = 60;
        // about 37 days, so that the times are spread over the days of a month and the times of day
        const TIME_DISTANCE: i64 = 3_212_345_678;
        const MAX_STEPS_IN_QUERY: i64 = 1000;

        let origins = [
            date(2020, 1, 28),
            date(2020, 1, 29),
            date(2020, 1, 30),
            date(2020, 1, 31),
            date(2019, 2, 28),
            date(2020, 2, 29),
            DateTime::new_utc_with_millis(2020, 3, 31, 12, 34, 56, 789).into(),
        ];
        let steps = [
            TimeStep::hours(5).unwrap(),
            TimeStep::days(1).unwrap(),
            TimeStep::days(16).unwrap(),
            TimeStep::months(1).unwrap(),
            TimeStep::months(5).unwrap(),
            TimeStep::years(1).unwrap(),
            TimeStep::years(3).unwrap(),
        ];

        let dimensions = origins
            .into_iter()
            .flat_map(|origin| steps.map(|step| RegularTimeDimension::new(origin, step)));

        for dimension in dimensions {
            // times around the origin and the borders of the steps themselves
            let times = (-NUMBER_OF_TIMES..NUMBER_OF_TIMES).flat_map(|i| {
                let border = dimension.step_start(i).unwrap();
                [
                    dimension.origin + i * TIME_DISTANCE,
                    border - 1,
                    border,
                    border + 1,
                ]
            });

            for time in times {
                let context = format!("{dimension:?} at {time}");

                let index = dimension.step_index(time).unwrap();
                let start = dimension.snap_prev(time).unwrap();
                let next = dimension.snap_next(time).unwrap();
                let end = dimension.step_start(index + 1).unwrap();

                assert_eq!(start, dimension.step_start(index).unwrap(), "{context}");
                assert!(start <= time && time < end, "{context}");
                assert_eq!(next, if start == time { start } else { end }, "{context}");
                assert_eq!(dimension.snap_prev(start).unwrap(), start, "{context}");
                assert_eq!(dimension.snap_next(next).unwrap(), next, "{context}");

                let query = TimeInterval::new(time, time + 2 * TIME_DISTANCE).unwrap();
                let expected = (index..index + MAX_STEPS_IN_QUERY)
                    .map(|k| {
                        TimeInterval::new(
                            dimension.step_start(k).unwrap(),
                            dimension.step_start(k + 1).unwrap(),
                        )
                        .unwrap()
                    })
                    .take_while(|step| step.start() < query.end())
                    .collect::<Vec<_>>();
                let contained = expected
                    .iter()
                    .copied()
                    .filter(|step| query.contains(step))
                    .collect::<Vec<_>>();

                assert_eq!(
                    dimension
                        .intersecting_intervals(query)
                        .unwrap()
                        .collect::<Vec<_>>(),
                    expected,
                    "{context}"
                );
                assert_eq!(
                    dimension
                        .contained_intervals(query)
                        .unwrap()
                        .into_iter()
                        .flatten()
                        .collect::<Vec<_>>(),
                    contained,
                    "{context}"
                );
                assert_eq!(
                    dimension.steps_intersecting(query).unwrap() as usize,
                    expected.len(),
                    "{context}"
                );
                assert_eq!(
                    dimension.steps_contained_in(query).unwrap() as usize,
                    contained.len(),
                    "{context}"
                );
            }
        }
    }

    #[test]
    fn it_merges_steps_of_12_months_and_1_year() {
        let origin = date(2020, 1, 1);
        let dim1 = RegularTimeDimension::new(origin, TimeStep::months(12).unwrap());
        let dim2 = RegularTimeDimension::new(origin, TimeStep::years(1).unwrap());

        assert!(dim1.compatible_with(dim2));
        assert!(dim2.compatible_with(dim1));
        assert!(dim1.merge(dim2).is_some());
    }

    #[test]
    fn it_does_not_merge_steps_of_different_lengths() {
        let origin = date(2020, 1, 1);
        let dim = |step| RegularTimeDimension::new(origin, step);
        let days_30 = dim(TimeStep::days(30).unwrap());
        let month = dim(TimeStep::months(1).unwrap());
        let months_12 = dim(TimeStep::months(12).unwrap());
        let year = dim(TimeStep::years(1).unwrap());

        assert!(days_30.merge(month).is_none());
        assert!(month.merge(year).is_none());
        // the step of the first dimension is kept
        assert_eq!(months_12.merge(year), Some(months_12));
        assert_eq!(year.merge(months_12), Some(year));
    }

    #[test]
    fn it_merges_steps_of_60_seconds_and_1_minute() {
        let origin = date(2020, 1, 1);
        let dim1 = RegularTimeDimension::new(origin, TimeStep::seconds(60).unwrap());
        let dim2 = RegularTimeDimension::new(origin, TimeStep::minutes(1).unwrap());

        assert!(dim1.compatible_with(dim2));
        assert!(dim2.compatible_with(dim1));
        assert!(dim1.merge(dim2).is_some());
    }
}
