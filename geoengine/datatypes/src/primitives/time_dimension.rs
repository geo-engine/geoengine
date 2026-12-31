use postgres_types::{FromSql, ToSql};
use serde::{Deserialize, Serialize};
use snafu::ensure;

use crate::{
    delegate_from_to_sql,
    error::{self, Error},
    primitives::{TimeInstance, TimeInterval, TimeStep, TimeStepIter},
    util::Result,
};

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
    ///
    /// Both origins must be a step of the other dimension. One direction is not enough for months:
    /// 28 February is a step of an origin on 31 January, but its own steps are on day 28.
    pub fn compatible_with(&self, other: RegularTimeDimension) -> bool {
        let step_identical = self.step == other.step;
        // TODO: handle special cases like 12 months and 1 year, or 60 seconds and 1 minute
        step_identical && self.valid_step(other.origin) && other.valid_step(self.origin)
    }

    pub fn merge(&self, other: RegularTimeDimension) -> Option<RegularTimeDimension> {
        if self.compatible_with(other) {
            let origin = if self.origin < other.origin {
                self.origin
            } else {
                other.origin
            };
            // TODO: handle special cases like 12 months and 1 year, or 60 seconds and 1 minute where we must decide which step to take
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

    /// Snaps the given `time_instance` to the previous (smaller or equal) time instance
    pub fn snap_prev(&self, time_instance: TimeInstance) -> Result<TimeInstance> {
        self.step.snap_relative(self.origin, time_instance)
    }

    /// Snaps the given `time_instance` to the next (larger or equal) time instance
    pub fn snap_next(&self, time_instance: TimeInstance) -> Result<TimeInstance> {
        let snapped = self.snap_prev(time_instance)?;
        if snapped < time_instance {
            self.next_step(time_instance)
        } else {
            Ok(snapped)
        }
    }

    /// The first step that is after `time_instance`, even if `time_instance` is a step itself.
    ///
    /// Prefer this over adding the step to a time, since the steps are counted from the origin.
    /// With an origin on 31 January, the step after 29 February is 31 March and not 29 March.
    pub fn next_step(&self, time_instance: TimeInstance) -> Result<TimeInstance> {
        let steps = self.step.steps_since(self.origin, time_instance)?;
        self.step.add_steps_to(self.origin, steps + 1)
    }

    /// The step before the latest one that is not after `time_instance`
    fn previous_step(&self, time_instance: TimeInstance) -> Result<TimeInstance> {
        let steps = self.step.steps_since(self.origin, time_instance)?;
        self.step.add_steps_to(self.origin, steps - 1)
    }

    /// Returns an iterator over the steps that intersect with the given `time_interval`.
    /// It has at least one step.
    ///
    /// # Errors
    /// Fails if the origin or the start is the begin of time or if a step is outside of the valid times.
    pub fn step_iter(&self, time_interval: TimeInterval) -> Result<TimeStepIter> {
        ensure!(
            !self.origin.is_min() && !time_interval.start().is_min(),
            error::TimeStepIterStartMustNotBeBeginOfTime,
        );

        let first = self.step.steps_since(self.origin, time_interval.start())?;
        let last = self.step.steps_since(self.origin, time_interval.end())?;
        let end = if self.valid_step(time_interval.end()) {
            last
        } else {
            last + 1
        };

        TimeStepIter::new_with_steps(self.origin, self.step, first, end.max(first + 1))
    }

    /// Returns the largest `TimeInterval` that is fully contained in the given `time_interval`.
    /// If no time steps are contained, `Ok(None)` is returned.
    pub fn contained_interval(&self, time_interval: TimeInterval) -> Result<Option<TimeInterval>> {
        let intersected = self.intersected_interval(time_interval)?;

        let start = if time_interval.start() == intersected.start() {
            intersected.start()
        } else {
            self.next_step(intersected.start())?
        };

        let end = if time_interval.end() == intersected.end() {
            intersected.end()
        } else {
            self.previous_step(intersected.end())?
        };

        if end <= start {
            Ok(None)
        } else {
            TimeInterval::new(start, end).map(Some)
        }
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
        let Some(contained) = self.contained_interval(time_interval)? else {
            return Ok(0);
        };
        self.step.num_steps_in_interval(contained)
    }

    /// Returns the number of time steps that intersect with the given `time_interval`
    pub fn steps_intersecting(&self, time_interval: TimeInterval) -> Result<u32> {
        let intersected = self.intersected_interval(time_interval)?;
        self.step.num_steps_in_interval(intersected)
    }

    /// Returns an iterator over all time steps that are fully contained in the given `time_interval`
    /// If no time steps are contained, `Ok(None)` is returned.
    pub fn contained_intervals(
        &self,
        time_interval: TimeInterval,
    ) -> Result<Option<impl Iterator<Item = TimeInterval>>> {
        let Some(contained) = self.contained_interval(time_interval)? else {
            return Ok(None);
        };
        let intervals = self.step_iter(contained)?.into_intervals(contained.end());
        Ok(Some(intervals))
    }

    /// Returns an iterator over all time steps that intersect with the given `time_interval`
    pub fn intersecting_intervals(
        &self,
        time_interval: TimeInterval,
    ) -> Result<impl Iterator<Item = TimeInterval> + use<>> {
        let intersected = self.intersected_interval(time_interval)?;
        Ok(self
            .step_iter(intersected)?
            .into_intervals(intersected.end()))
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

    use crate::primitives::DateTime;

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

    fn day(year: i32, month: u8, day: u8) -> TimeInstance {
        crate::primitives::DateTime::new_utc(year, month, day, 0, 0, 0).into()
    }

    #[test]
    fn it_counts_months_from_the_origin_for_every_query() {
        let dimension = RegularTimeDimension::new(day(2024, 1, 31), TimeStep::months(1).unwrap());
        let interval = |start, end| TimeInterval::new(start, end).unwrap();
        let february = interval(day(2024, 2, 29), day(2024, 3, 31));
        let march = interval(day(2024, 3, 31), day(2024, 4, 30));
        let april = interval(day(2024, 4, 30), day(2024, 5, 31));

        // the first step is the shortened one
        let query = interval(day(2024, 3, 10), day(2024, 5, 2));
        assert_eq!(
            dimension
                .intersecting_intervals(query)
                .unwrap()
                .collect::<Vec<_>>(),
            [february, march, april]
        );
        assert_eq!(dimension.steps_intersecting(query).unwrap(), 3);
        assert_eq!(
            dimension
                .contained_intervals(query)
                .unwrap()
                .unwrap()
                .collect::<Vec<_>>(),
            [march]
        );
        assert_eq!(dimension.steps_contained_in(query).unwrap(), 1);

        // a single day returns the same step as a longer query
        assert_eq!(
            dimension
                .intersecting_intervals(interval(day(2024, 3, 30), day(2024, 3, 30)))
                .unwrap()
                .collect::<Vec<_>>(),
            [february]
        );
        assert_eq!(
            dimension.next_step(day(2024, 2, 29)).unwrap(),
            day(2024, 3, 31)
        );
        assert_eq!(
            dimension.snap_next(day(2024, 3, 1)).unwrap(),
            day(2024, 3, 31)
        );
    }

    #[test]
    fn it_only_merges_months_with_the_same_steps() {
        let monthly = |origin| RegularTimeDimension::new(origin, TimeStep::months(1).unwrap());
        let last_day = monthly(day(2024, 1, 31));

        assert!(last_day.compatible_with(monthly(day(2024, 3, 31))));
        // 29 February is a step of both, but the next ones are 31 March and 29 March
        assert!(!last_day.compatible_with(monthly(day(2024, 2, 29))));
        assert!(!monthly(day(2024, 2, 29)).compatible_with(last_day));
    }
}
