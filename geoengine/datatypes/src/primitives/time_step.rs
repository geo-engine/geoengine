use std::ops::{Mul, Sub};
use std::{convert::TryInto, ops::Add};

use serde::{Deserialize, Deserializer, Serialize};

use postgres_types::{FromSql, ToSql};
use snafu::{OptionExt, ensure};

use crate::error::{self, Error};
use crate::primitives::TimeInstance;
use crate::util::Result;

use super::{Duration, RegularTimeDimension, TimeInterval};

const MONTHS_PER_YEAR: i64 = 12;

/// A time granularity.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize, ToSql, FromSql)]
#[serde(rename_all = "camelCase")]
pub enum TimeGranularity {
    Millis,
    Seconds,
    Minutes,
    Hours,
    Days,
    Months,
    Years,
}

/// The length of a [`TimeStep`] in the unit of its arithmetic: months have no fixed duration.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum StepLength {
    Millis(i64),
    Months(i64),
}

/// A step in time.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize, ToSql, FromSql)]
pub struct TimeStep {
    pub granularity: TimeGranularity,
    #[serde(deserialize_with = "deserialize_step")]
    pub step: u32,
}

/// Deserializes the `step` of a [`TimeStep`] and rejects zero
pub fn deserialize_step<'de, D>(deserializer: D) -> Result<u32, D::Error>
where
    D: Deserializer<'de>,
{
    let step = u32::deserialize(deserializer)?;
    if step == 0 {
        return Err(serde::de::Error::custom(
            Error::TimeStepStepMustBeGreaterThanZero { step },
        ));
    }
    Ok(step)
}

impl TimeStep {
    pub fn new(granularity: TimeGranularity, step: u32) -> Result<Self> {
        ensure!(step > 0, error::TimeStepStepMustBeGreaterThanZero { step });

        Ok(Self { granularity, step })
    }

    pub fn years(step: u32) -> Result<Self> {
        Self::new(TimeGranularity::Years, step)
    }

    pub fn months(step: u32) -> Result<Self> {
        Self::new(TimeGranularity::Months, step)
    }

    pub fn days(step: u32) -> Result<Self> {
        Self::new(TimeGranularity::Days, step)
    }

    pub fn hours(step: u32) -> Result<Self> {
        Self::new(TimeGranularity::Hours, step)
    }

    pub fn minutes(step: u32) -> Result<Self> {
        Self::new(TimeGranularity::Minutes, step)
    }

    pub fn seconds(step: u32) -> Result<Self> {
        Self::new(TimeGranularity::Seconds, step)
    }

    pub fn millis(step: u32) -> Result<Self> {
        Self::new(TimeGranularity::Millis, step)
    }

    fn length(self) -> StepLength {
        let step = i64::from(self.step);
        match self.granularity {
            TimeGranularity::Millis => StepLength::Millis(step),
            TimeGranularity::Seconds => {
                StepLength::Millis(Duration::seconds(step).num_milliseconds())
            }
            TimeGranularity::Minutes => {
                StepLength::Millis(Duration::minutes(step).num_milliseconds())
            }
            TimeGranularity::Hours => StepLength::Millis(Duration::hours(step).num_milliseconds()),
            TimeGranularity::Days => StepLength::Millis(Duration::days(step).num_milliseconds()),
            TimeGranularity::Months => StepLength::Months(step),
            TimeGranularity::Years => StepLength::Months(step * MONTHS_PER_YEAR),
        }
    }

    /// Whether both steps are the same, also in different granularities, e.g., 12 months and 1 year
    pub fn has_same_length(self, other: TimeStep) -> bool {
        self.length() == other.length()
    }

    /// The start of step `index` of the steps that are anchored at `reference`, i.e.,
    /// `reference + index * step`. The index is negative before the `reference`.
    ///
    /// Months and years keep the day and the time of day of the `reference`. A day that the target
    /// month does not have becomes the last day of that month. So the monthly steps from January 31
    /// are January 31, February 28 (or 29), March 31, …, and adding single steps to each other
    /// gives a different result.
    ///
    /// # Errors
    /// Fails if the result is outside of the range of `TimeInstance`.
    ///
    pub fn step_start(self, reference: TimeInstance, index: i64) -> Result<TimeInstance> {
        let start = match self.length() {
            StepLength::Millis(millis) => TimeInstance::from_millis(
                // a saturated value is out of range
                reference
                    .inner()
                    .saturating_add(millis.saturating_mul(index)),
            )
            .ok(),
            StepLength::Months(months) => reference
                .add_months_clamped(months.saturating_mul(index))
                .map(Into::into),
        };

        start.context(error::TimeStepOutOfBounds {
            reference,
            step: self,
            index,
        })
    }

    /// The index of the step that contains `time`, see [`Self::step_start`].
    ///
    /// # Errors
    /// Fails if the step is zero or if a `TimeInstance` is out of range.
    ///
    pub fn step_index(self, reference: TimeInstance, time: TimeInstance) -> Result<i64> {
        ensure!(
            self.step > 0,
            error::TimeStepStepMustBeGreaterThanZero { step: self.step }
        );

        match self.length() {
            StepLength::Millis(millis) => Ok((time.inner() - reference.inner()).div_euclid(millis)),
            StepLength::Months(months) => {
                let index = (month_number(time)? - month_number(reference)?).div_euclid(months);
                // the step can start later in the month than `time`
                if self.step_start(reference, index)? > time {
                    Ok(index - 1)
                } else {
                    Ok(index)
                }
            }
        }
    }

    /// The index of the first step that starts at or after `time`, see [`Self::step_start`].
    ///
    /// # Errors
    /// Fails if the step is zero or if a `TimeInstance` is out of range.
    ///
    pub fn next_step_index(self, reference: TimeInstance, time: TimeInstance) -> Result<i64> {
        let index = self.step_index(reference, time)?;
        if self.step_start(reference, index)? < time {
            Ok(index + 1)
        } else {
            Ok(index)
        }
    }

    /// Resolves how many `TimeStep`-sized intervals fit into a given `TimeInterval`.
    /// Remember that `TimeInterval` is not inclusive.
    ///
    /// # Errors
    /// This method uses chrono and therefore fails if a `TimeInstance` is outside chronos valid date range.
    ///
    pub fn num_steps_in_interval(self, time_interval: TimeInterval) -> Result<u32> {
        if time_interval.is_instant() || self.step == 0 {
            return Ok(0);
        }

        num_steps(self.step_index(time_interval.start(), time_interval.end())?)
    }

    /// Resolves how many `TimeStep`-sized intervals fit into a given `TimeInterval`.
    /// The last step is included into the result even if it does not fit completely.
    /// Remember that `TimeInterval` is not inclusive.
    ///
    /// # Errors
    /// This method uses chrono and therefore fails if a `TimeInstance` is outside chronos valid date range.
    ///
    pub fn num_steps_in_interval_ceil(self, time_interval: TimeInterval) -> Result<u32> {
        // this has to be at least 1 as the start of the interval is always contained
        num_steps(
            self.next_step_index(time_interval.start(), time_interval.end())?
                .max(1),
        )
    }

    /// Snaps a `TimeInstance` to the start of the step that contains it. The steps are anchored at the
    /// given reference `TimeInstance`. The result is never after `time_to_snap`.
    ///
    /// # Errors
    /// This method uses chrono and therefore fails if a `TimeInstance` is outside chronos valid date range.
    ///
    pub fn snap_relative<T>(self, reference: T, time_to_snap: T) -> Result<TimeInstance>
    where
        T: TryInto<TimeInstance>,
        Error: From<T::Error>,
    {
        let reference: TimeInstance = reference.try_into()?;
        self.step_start(
            reference,
            self.step_index(reference, time_to_snap.try_into()?)?,
        )
    }

    /// Snaps a `TimeInstance` relative to a given reference `TimeInstance`.
    ///
    /// This method keeps the result within `TimeInstance::MIN` and `TimeInstance::MAX`, respectively.
    ///
    pub fn snap_relative_preserve_bounds<T>(self, reference: T, time_to_snap: T) -> TimeInstance
    where
        T: Into<TimeInstance>,
    {
        let reference: TimeInstance = reference.into();
        let time_to_snap: TimeInstance = time_to_snap.into();

        match self.snap_relative(reference, time_to_snap) {
            Ok(time_instance) => time_instance,
            Err(_) => {
                // since `snap_relative` snaps to the left,
                // we can use this to determine if to return `TimeInstance::MIN` or `TimeInstance::MAX`
                if time_to_snap < TimeInstance::MAX {
                    TimeInstance::MIN
                } else {
                    TimeInstance::MAX
                }
            }
        }
    }
}

/// Converts a difference of step indexes to a number of steps
pub(super) fn num_steps(steps: i64) -> Result<u32> {
    u32::try_from(steps)
        .ok()
        .context(error::InvalidNumberOfTimeSteps { steps })
}

/// The number of months since the year 0
fn month_number(time: TimeInstance) -> Result<i64> {
    let date_time = time.as_date_time().context(error::NoDateTimeValid {
        time_instance: time,
    })?;
    Ok(i64::from(date_time.year()) * MONTHS_PER_YEAR + i64::from(date_time.month0()))
}

impl Add<TimeStep> for TimeInstance {
    type Output = Result<TimeInstance>;

    /// Adds one step, see [`TimeStep::step_start`]
    fn add(self, rhs: TimeStep) -> Self::Output {
        if self.is_min() || self.is_max() {
            // begin and end of time are special values, we don't want to do arithmetics on them
            return Ok(self);
        }

        rhs.step_start(self, 1)
    }
}

impl Sub<TimeStep> for TimeInstance {
    type Output = Result<TimeInstance>;

    /// Subtracts one step, see [`TimeStep::step_start`]
    fn sub(self, rhs: TimeStep) -> Self::Output {
        if self.is_min() || self.is_max() {
            // begin and end of time are special values, we don't want to do arithmetics on them
            return Ok(self);
        }

        rhs.step_start(self, -1)
    }
}

impl Add<TimeStep> for TimeInterval {
    type Output = Result<TimeInterval>;

    fn add(self, step: TimeStep) -> Self::Output {
        Self::new((self.start() + step)?, (self.end() + step)?)
    }
}

impl Sub<TimeStep> for TimeInterval {
    type Output = Result<TimeInterval>;

    fn sub(self, step: TimeStep) -> Self::Output {
        Self::new((self.start() - step)?, (self.end() - step)?)
    }
}

impl Mul<u32> for TimeStep {
    type Output = TimeStep;

    fn mul(self, rhs: u32) -> Self::Output {
        TimeStep {
            granularity: self.granularity,
            step: self.step * rhs,
        }
    }
}

impl TryFrom<Duration> for TimeStep {
    type Error = Error;

    fn try_from(value: Duration) -> Result<Self> {
        match [
            value.num_days(),
            value.num_hours(),
            value.num_minutes(),
            value.num_seconds(),
            value.num_milliseconds(),
        ] {
            [d, 0, 0, 0, 0] => TimeStep::days(d as u32),
            [_, h, 0, 0, 0] => TimeStep::hours(h as u32),
            [_, _, m, 0, 0] => TimeStep::minutes(m as u32),
            [_, _, _, s, 0] => TimeStep::seconds(s as u32),
            [_, _, _, _, ms] => TimeStep::millis(ms as u32),
        }
    }
}

/// An `Iterator` to iterate over time in steps
#[derive(Debug, Clone)]
pub struct TimeStepIter {
    reference_time: TimeInstance,
    time_step: TimeStep,
    curr: i64,
    end: i64,
}

impl TimeStepIter {
    /// Create a new `TimeStepIter` with given amount of `steps`.
    /// # Errors
    /// This method fails if the interval [start, max) is not valid in chrono.
    pub fn new(reference_time: TimeInstance, time_step: TimeStep, steps: u32) -> Result<Self> {
        ensure!(
            !reference_time.is_min(),
            error::TimeStepIterStartMustNotBeBeginOfTime,
        );

        time_step.step_start(reference_time, i64::from(steps))?;
        Ok(Self::new_unchecked(reference_time, time_step, steps))
    }

    /// Create a new `TimeStepIter` with given amount of `steps`.
    /// This method does not check if the generated `TimeInstance` values are valid.
    pub fn new_unchecked(reference_time: TimeInstance, time_step: TimeStep, steps: u32) -> Self {
        Self {
            reference_time,
            time_step,
            curr: 0,
            end: i64::from(steps),
        }
    }

    /// Create a new `TimeStepIter` which produces all `TimeInstance`s contained in the given `time_interval`.
    /// # Errors
    /// This method fails if the start or end values of the interval are not valid in chrono, or if the start
    /// value is the begin of time (`TimeInstance::MIN`).
    pub fn new_with_interval(time_interval: TimeInterval, time_step: TimeStep) -> Result<Self> {
        Self::new_relative(time_interval.start(), time_step, time_interval)
    }

    /// Create a new `TimeStepIter` which produces the starts of all steps that intersect the given `time_interval`.
    /// The steps are anchored at `reference_time`, see [`TimeStep::step_start`]. For an instant, this is the step that contains it.
    /// # Errors
    /// This method fails if a step is not valid in chrono, or if the first step starts at the begin of time
    /// (`TimeInstance::MIN`).
    pub fn new_relative(
        reference_time: TimeInstance,
        time_step: TimeStep,
        time_interval: TimeInterval,
    ) -> Result<Self> {
        let curr = time_step.step_index(reference_time, time_interval.start())?;
        let end = time_step
            .next_step_index(reference_time, time_interval.end())?
            .max(curr + 1);

        ensure!(
            !time_step.step_start(reference_time, curr)?.is_min(),
            error::TimeStepIterStartMustNotBeBeginOfTime,
        );
        time_step.step_start(reference_time, end)?;

        Ok(Self {
            reference_time,
            time_step,
            curr,
            end,
        })
    }

    /// Create a new `Iterator` which will return `TimeInterval` starting at each `TimeInstance`.
    /// The `Iterator` uses a maximum value `max_t2` if the end of the `TimeInterval` is not valid.
    pub fn into_intervals(self, max_t2: TimeInstance) -> impl Iterator<Item = TimeInterval> {
        let dimension = RegularTimeDimension::new(self.reference_time, self.time_step);
        self.map(move |t_1| {
            let t_2 = dimension
                .containing_step(t_1)
                .map_or(max_t2, |step| step.end());
            TimeInterval::new_unchecked(t_1, t_2)
        })
    }
}

impl Iterator for TimeStepIter {
    type Item = TimeInstance;

    fn next(&mut self) -> Option<Self::Item> {
        if self.curr >= self.end {
            return None;
        }

        let next = self
            .time_step
            .step_start(self.reference_time, self.curr)
            .ok()?;

        self.curr += 1;

        Some(next)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let steps = (self.end - self.curr) as usize;
        (steps, Some(steps))
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    use crate::primitives::{DateTime, DateTimeParseFormat};

    fn test_snap(
        granularity: TimeGranularity,
        t_step: u32,
        t_start: &str,
        t_in: &str,
        t_expect: &str,
    ) {
        let format = DateTimeParseFormat::custom("%Y-%m-%dT%H:%M:%S%.3f".to_string());

        let t_ref = TimeInstance::from(DateTime::parse_from_str(t_start, &format).unwrap());
        let t_1 = TimeInstance::from(DateTime::parse_from_str(t_in, &format).unwrap());
        let t_exp = TimeInstance::from(DateTime::parse_from_str(t_expect, &format).unwrap());

        let time_snapper = TimeStep {
            granularity,
            step: t_step,
        };

        assert_eq!(time_snapper.snap_relative(t_ref, t_1).unwrap(), t_exp);
    }

    fn test_num_steps(
        granularity: TimeGranularity,
        t_step: u32,
        t_1: &str,
        t_2: &str,
        steps_expect: u32,
    ) {
        let format = DateTimeParseFormat::custom("%Y-%m-%dT%H:%M:%S%.3f".to_string());

        let t_1 = TimeInstance::from(DateTime::parse_from_str(t_1, &format).unwrap());
        let t_2 = TimeInstance::from(DateTime::parse_from_str(t_2, &format).unwrap());

        let time_snapper = TimeStep {
            granularity,
            step: t_step,
        };

        assert_eq!(
            time_snapper
                .num_steps_in_interval(TimeInterval::new_unchecked(t_1, t_2))
                .unwrap(),
            steps_expect
        );
    }

    fn test_add(granularity: TimeGranularity, t_step: u32, t_1: &str, t_expect: &str) {
        let format = DateTimeParseFormat::custom("%Y-%m-%dT%H:%M:%S%.3f".to_string());

        let t_1 = TimeInstance::from(DateTime::parse_from_str(t_1, &format).unwrap());
        let t_expect = TimeInstance::from(DateTime::parse_from_str(t_expect, &format).unwrap());

        let time_step = TimeStep {
            granularity,
            step: t_step,
        };

        assert_eq!((t_1 + time_step).unwrap(), t_expect);
    }

    fn test_sub(granularity: TimeGranularity, t_step: u32, t_1: &str, t_expect: &str) {
        let format = DateTimeParseFormat::custom("%Y-%m-%dT%H:%M:%S%.3f".to_string());

        let t_1 = TimeInstance::from(DateTime::parse_from_str(t_1, &format).unwrap());
        let t_expect = TimeInstance::from(DateTime::parse_from_str(t_expect, &format).unwrap());

        let time_step = TimeStep {
            granularity,
            step: t_step,
        };

        let t_result = (t_1 - time_step).unwrap();

        assert_eq!(
            t_result,
            t_expect,
            "left: {} right: {}",
            t_1.as_datetime_string(),
            t_result.as_datetime_string()
        );
    }

    #[test]
    fn test_add_y_0() {
        test_add(
            TimeGranularity::Years,
            0,
            "2000-01-01T00:00:00.000",
            "2000-01-01T00:00:00.000",
        );
    }

    #[test]
    fn test_add_y_1() {
        test_add(
            TimeGranularity::Years,
            1,
            "2000-01-01T00:00:00.0",
            "2001-01-01T00:00:00.0",
        );
    }

    #[test]
    fn test_add_m_0() {
        test_add(
            TimeGranularity::Months,
            0,
            "2000-01-01T00:00:00.0",
            "2000-01-01T00:00:00.0",
        );
    }

    #[test]
    fn test_add_m_1() {
        test_add(
            TimeGranularity::Months,
            1,
            "2000-01-01T00:00:00.0",
            "2000-02-01T00:00:00.0",
        );
    }

    #[test]
    fn test_add_m_11() {
        test_add(
            TimeGranularity::Months,
            11,
            "2000-01-01T00:00:00.0",
            "2000-12-01T00:00:00.0",
        );
    }

    #[test]
    fn test_add_m_12() {
        test_add(
            TimeGranularity::Months,
            12,
            "2000-01-01T00:00:00.0",
            "2001-01-01T00:00:00.0",
        );
    }

    #[test]
    fn test_add_d_0() {
        test_add(
            TimeGranularity::Days,
            0,
            "2000-01-01T00:00:00.0",
            "2000-01-01T00:00:00.0",
        );
    }

    #[test]
    fn test_add_d_1() {
        test_add(
            TimeGranularity::Days,
            1,
            "2000-01-01T00:00:00.0",
            "2000-01-02T00:00:00.0",
        );
    }

    #[test]
    fn test_add_d_31() {
        test_add(
            TimeGranularity::Days,
            31,
            "2000-01-01T00:00:00.0",
            "2000-02-01T00:00:00.0",
        );
    }

    #[test]
    fn test_add_h_0() {
        test_add(
            TimeGranularity::Hours,
            0,
            "2000-01-01T00:00:00.0",
            "2000-01-01T00:00:00.0",
        );
    }

    #[test]
    fn test_add_h_1() {
        test_add(
            TimeGranularity::Hours,
            1,
            "2000-01-01T00:00:00.0",
            "2000-01-01T01:00:00.0",
        );
    }

    #[test]
    fn test_add_h_24() {
        test_add(
            TimeGranularity::Hours,
            24,
            "2000-01-01T00:00:00.0",
            "2000-01-02T00:00:00.0",
        );
    }

    #[test]
    fn test_add_min_0() {
        test_add(
            TimeGranularity::Minutes,
            0,
            "2000-01-01T00:00:00.0",
            "2000-01-01T00:00:00.0",
        );
    }

    #[test]
    fn test_add_min_1() {
        test_add(
            TimeGranularity::Minutes,
            1,
            "2000-01-01T00:00:00.0",
            "2000-01-01T00:01:00.0",
        );
    }

    #[test]
    fn test_add_min_60() {
        test_add(
            TimeGranularity::Minutes,
            60,
            "2000-01-01T00:00:00.0",
            "2000-01-01T01:00:00.0",
        );
    }

    #[test]
    fn test_add_s_0() {
        test_add(
            TimeGranularity::Seconds,
            0,
            "2000-01-01T00:00:00.0",
            "2000-01-01T00:00:00.0",
        );
    }

    #[test]
    fn test_add_s_1() {
        test_add(
            TimeGranularity::Seconds,
            1,
            "2000-01-01T00:00:00.0",
            "2000-01-01T00:00:01.0",
        );
    }

    #[test]
    fn test_add_s_60() {
        test_add(
            TimeGranularity::Seconds,
            60,
            "2000-01-01T00:00:00.0",
            "2000-01-01T00:01:00.0",
        );
    }

    #[test]
    fn test_add_millis_0() {
        test_add(
            TimeGranularity::Millis,
            0,
            "2000-01-01T00:00:00.0",
            "2000-01-01T00:00:00.0",
        );
    }

    #[test]
    fn test_add_millis_1() {
        test_add(
            TimeGranularity::Millis,
            10,
            "2000-01-01T00:00:00.0",
            "2000-01-01T00:00:00.01",
        );
    }

    #[test]
    fn test_add_millis_1000() {
        test_add(
            TimeGranularity::Millis,
            1000,
            "2000-01-01T00:00:00.0",
            "2000-01-01T00:00:01.0",
        );
    }

    #[test]
    fn test_sub_year() {
        test_sub(
            TimeGranularity::Years,
            0,
            "2000-01-01T00:00:00.000",
            "2000-01-01T00:00:00.000",
        );

        test_sub(
            TimeGranularity::Years,
            1,
            "2000-01-01T00:00:00.000",
            "1999-01-01T00:00:00.000",
        );
    }

    #[test]
    fn test_sub_month() {
        test_sub(
            TimeGranularity::Months,
            0,
            "2000-01-01T00:00:00.000",
            "2000-01-01T00:00:00.000",
        );

        test_sub(
            TimeGranularity::Months,
            1,
            "2000-01-01T00:00:00.000",
            "1999-12-01T00:00:00.000",
        );

        test_sub(
            TimeGranularity::Months,
            1,
            "2000-02-01T00:00:00.000",
            "2000-01-01T00:00:00.000",
        );
    }

    #[test]
    fn test_sub_day() {
        test_sub(
            TimeGranularity::Days,
            0,
            "2000-01-01T00:00:00.000",
            "2000-01-01T00:00:00.000",
        );

        test_sub(
            TimeGranularity::Days,
            1,
            "2000-01-01T00:00:00.000",
            "1999-12-31T00:00:00.000",
        );

        test_sub(
            TimeGranularity::Days,
            1,
            "2000-01-02T00:00:00.000",
            "2000-01-01T00:00:00.000",
        );
    }

    #[test]
    fn test_sub_hour() {
        test_sub(
            TimeGranularity::Hours,
            0,
            "2000-01-01T00:00:00.000",
            "2000-01-01T00:00:00.000",
        );

        test_sub(
            TimeGranularity::Hours,
            1,
            "2000-01-01T00:00:00.000",
            "1999-12-31T23:00:00.000",
        );

        test_sub(
            TimeGranularity::Hours,
            1,
            "2000-01-01T01:00:00.000",
            "2000-01-01T00:00:00.000",
        );
    }

    #[test]
    fn test_sub_minute() {
        test_sub(
            TimeGranularity::Minutes,
            0,
            "2000-01-01T00:00:00.000",
            "2000-01-01T00:00:00.000",
        );

        test_sub(
            TimeGranularity::Minutes,
            1,
            "2000-01-01T00:01:00.000",
            "2000-01-01T00:00:00.000",
        );

        test_sub(
            TimeGranularity::Minutes,
            1,
            "2000-01-01T00:00:00.000",
            "1999-12-31T23:59:00.000",
        );
    }

    #[test]
    fn test_sub_second() {
        test_sub(
            TimeGranularity::Seconds,
            0,
            "2000-01-01T00:00:00.000",
            "2000-01-01T00:00:00.000",
        );

        test_sub(
            TimeGranularity::Seconds,
            1,
            "2000-01-01T00:00:00.000",
            "1999-12-31T23:59:59.000",
        );

        test_sub(
            TimeGranularity::Seconds,
            1,
            "2000-01-01T00:00:01.000",
            "2000-01-01T00:00:00.000",
        );
    }

    #[test]
    fn test_sub_millisecond() {
        test_sub(
            TimeGranularity::Millis,
            0,
            "2000-01-01T00:00:00.000",
            "2000-01-01T00:00:00.000",
        );

        test_sub(
            TimeGranularity::Millis,
            1,
            "2000-01-01T00:00:00.001",
            "2000-01-01T00:00:00.000",
        );

        test_sub(
            TimeGranularity::Millis,
            1,
            "2000-01-01T00:00:00.000",
            "1999-12-31T23:59:59.999",
        );
    }

    #[test]
    fn time_snap_month_n1() {
        test_snap(
            TimeGranularity::Months,
            1,
            "2000-01-01T00:00:00.0",
            "1999-11-01T00:00:00.0",
            "1999-11-01T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_month_n_after_ref() {
        test_snap(
            TimeGranularity::Months,
            1,
            "2000-06-01T00:00:00.0",
            "1998-07-15T00:00:00.0",
            "1998-07-01T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_month_n_before_ref() {
        test_snap(
            TimeGranularity::Months,
            1,
            "2000-06-01T00:00:00.0",
            "1998-05-15T00:00:00.0",
            "1998-05-01T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_month_wrap() {
        test_snap(
            TimeGranularity::Months,
            7,
            "2000-06-01T00:00:00.0",
            "2001-01-01T00:00:00.0",
            "2001-01-01T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_month_1() {
        test_snap(
            TimeGranularity::Months,
            1,
            "2000-01-01T00:00:00.0",
            "2000-11-11T11:11:11.0",
            "2000-11-01T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_month_3() {
        test_snap(
            TimeGranularity::Months,
            3,
            "2000-01-01T00:00:00.0",
            "2000-11-11T11:11:11.0",
            "2000-10-01T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_month_7() {
        test_snap(
            TimeGranularity::Months,
            7,
            "2000-01-01T00:00:00.0",
            "2001-01-01T11:11:11.0",
            "2000-08-01T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_month_wrap2() {
        test_snap(
            TimeGranularity::Months,
            1,
            "2014-01-01T00:00:00.0",
            "2013-12-01T00:00:00.0",
            "2013-12-01T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_year_1() {
        test_snap(
            TimeGranularity::Years,
            1,
            "2010-01-01T00:00:00.0",
            "2014-01-03T01:01:00.0",
            "2014-01-01T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_year_3() {
        test_snap(
            TimeGranularity::Years,
            3,
            "2010-01-01T00:00:00.0",
            "2014-01-03T01:01:00.0",
            "2013-01-01T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_year_3_2() {
        test_snap(
            TimeGranularity::Years,
            3,
            "2010-01-01T00:02:00.0",
            "2014-01-03T01:01:00.0",
            "2013-01-01T00:02:00.0",
        );
    }

    #[test]
    fn time_snap_day_1() {
        test_snap(
            TimeGranularity::Days,
            1,
            "2010-01-01T00:00:00.0",
            "2013-01-01T01:00:00.0",
            "2013-01-01T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_day_1_2() {
        test_snap(
            TimeGranularity::Days,
            1,
            "2010-01-01T00:02:03.0",
            "2013-01-01T00:00:00.0",
            "2012-12-31T00:02:03.0",
        );
    }

    #[test]
    fn time_snap_day_16() {
        test_snap(
            TimeGranularity::Days,
            16,
            "2018-01-01T00:00:00.0",
            "2018-02-16T01:00:00.0",
            "2018-02-02T00:00:00.0",
        );
    }

    #[test]
    fn time_snap_hour_1() {
        test_snap(
            TimeGranularity::Hours,
            1,
            "2010-01-01T00:00:00.0",
            "2013-01-01T01:12:00.0",
            "2013-01-01T01:00:00.0",
        );
    }

    #[test]
    fn time_snap_hour_13() {
        test_snap(
            TimeGranularity::Hours,
            13,
            "2010-01-01T00:00:00.0",
            "2010-01-02T04:00:00.0",
            "2010-01-02T02:00:00.0",
        );
    }

    #[test]
    fn time_snap_hour_13_2() {
        test_snap(
            TimeGranularity::Hours,
            13,
            "2010-01-01T00:00:01.0",
            "2010-01-02T01:00:02.0",
            "2010-01-01T13:00:01.0",
        );
    }

    #[test]
    fn time_snap_minute_1() {
        test_snap(
            TimeGranularity::Minutes,
            1,
            "2010-01-01T00:00:00.0",
            "2013-01-01T01:12:00.0",
            "2013-01-01T01:12:00.0",
        );
    }

    #[test]
    fn time_snap_minute_1_2() {
        test_snap(
            TimeGranularity::Minutes,
            1,
            "2010-01-01T00:00:03.0",
            "2013-01-01T01:12:05.0",
            "2013-01-01T01:12:03.0",
        );
    }

    #[test]
    fn time_snap_minute_15() {
        test_snap(
            TimeGranularity::Minutes,
            15,
            "2010-01-01T00:00:00.0",
            "2013-01-01T01:16:00.0",
            "2013-01-01T01:15:00.0",
        );
    }

    #[test]
    fn time_snap_minute_31() {
        test_snap(
            TimeGranularity::Minutes,
            31,
            "2010-01-01T00:00:00.0",
            "2010-01-01T01:01:00.0",
            "2010-01-01T00:31:00.0",
        );
    }

    #[test]
    fn time_snap_second_1() {
        test_snap(
            TimeGranularity::Seconds,
            1,
            "2010-01-01T00:00:00.0",
            "2010-01-01T01:01:12.0",
            "2010-01-01T01:01:12.0",
        );
    }

    #[test]
    fn time_snap_second_15() {
        test_snap(
            TimeGranularity::Seconds,
            1,
            "2010-01-01T00:00:00.0",
            "2010-01-01T01:01:12.0",
            "2010-01-01T01:01:12.0",
        );
    }

    #[test]
    fn time_snap_second_31() {
        test_snap(
            TimeGranularity::Seconds,
            31,
            "2010-01-01T23:59:00.0",
            "2010-01-02T00:00:02.0",
            "2010-01-02T00:00:02.0",
        );
    }

    #[test]
    fn time_snap_second_31_2() {
        test_snap(
            TimeGranularity::Seconds,
            31,
            "2010-01-01T23:59:00.0",
            "2010-01-02T00:00:01.0",
            "2010-01-01T23:59:31.0",
        );
    }

    #[test]
    fn time_snap_millis_1() {
        test_snap(
            TimeGranularity::Millis,
            1,
            "2010-01-01T01:01:01.0000",
            "2010-01-01T01:01:01.0001",
            "2010-01-01T01:01:01.0000",
        );
    }

    #[test]
    fn time_snap_millis_2() {
        test_snap(
            TimeGranularity::Millis,
            2,
            "2010-01-01T01:01:01.0000",
            "2010-01-01T01:01:01.0002",
            "2010-01-01T01:01:01.0003",
        );
    }

    #[test]
    fn time_snap_millis_500() {
        test_snap(
            TimeGranularity::Millis,
            500,
            "2010-01-01T01:01:01.0000",
            "2010-01-01T01:01:02.7",
            "2010-01-01T01:01:02.5",
        );
    }

    #[test]
    fn time_snap_0() {
        let time_snapper = TimeStep {
            granularity: TimeGranularity::Months,
            step: 1,
        };

        // snap with reference 2014-01-01T00:00:00 and time_to_snap 1970-01-01T00:00:00
        assert_eq!(
            time_snapper.snap_relative(1_388_534_400_000, 0).unwrap(),
            TimeInstance::from_millis_unchecked(0)
        );
    }

    #[test]
    fn num_steps_y_1_0() {
        test_num_steps(
            TimeGranularity::Years,
            1,
            "2001-01-01T01:01:01.0",
            "2001-01-01T01:01:01.0",
            0,
        );
    }

    #[test]
    fn num_steps_y_1_1() {
        test_num_steps(
            TimeGranularity::Years,
            1,
            "2001-01-01T01:01:01.0",
            "2002-01-01T01:01:01.0",
            1,
        );
    }

    #[test]
    fn num_steps_y_1_2() {
        test_num_steps(
            TimeGranularity::Years,
            1,
            "2001-01-01T01:01:01.0",
            "2002-01-01T01:01:02.0",
            1,
        );
    }

    #[test]
    fn num_steps_y_1_3() {
        test_num_steps(
            TimeGranularity::Years,
            1,
            "2001-01-01T01:01:01.0",
            "2003-01-01T01:01:02.0",
            2,
        );
    }

    #[test]
    fn num_steps_y_6() {
        test_num_steps(
            TimeGranularity::Years,
            2,
            "2001-01-01T01:01:01.0",
            "2013-02-02T02:02:02.0",
            6,
        );
    }

    #[test]
    fn num_steps_m_0() {
        test_num_steps(
            TimeGranularity::Months,
            2,
            "2001-01-01T01:01:01.0",
            "2001-02-01T01:01:01.0",
            0,
        );
    }

    #[test]
    fn num_steps_m_1() {
        test_num_steps(
            TimeGranularity::Months,
            1,
            "2001-01-01T01:01:01.0",
            "2001-02-02T02:02:02.0",
            1,
        );
    }

    #[test]
    fn num_steps_m_43() {
        test_num_steps(
            TimeGranularity::Months,
            3,
            "2001-01-01T01:01:01.0",
            "2011-10-02T02:02:02.0",
            43,
        );
    }

    #[test]
    fn num_steps_d_1() {
        test_num_steps(
            TimeGranularity::Days,
            1,
            "2001-01-01T01:01:01.0",
            "2001-01-02T02:02:02.0",
            1,
        );
    }

    #[test]
    fn num_steps_d_366() {
        test_num_steps(
            TimeGranularity::Days,
            2,
            "2001-01-01T01:01:01.0",
            "2003-01-03T02:02:02.0",
            366,
        );
    }

    #[test]
    fn num_steps_h_0() {
        test_num_steps(
            TimeGranularity::Hours,
            1,
            "2001-01-01T01:01:01.0",
            "2001-01-01T01:01:01.0",
            0,
        );
    }

    #[test]
    fn num_steps_h_1() {
        test_num_steps(
            TimeGranularity::Hours,
            1,
            "2001-01-01T01:01:01.0",
            "2001-01-01T02:02:02.0",
            1,
        );
    }

    #[test]
    fn num_steps_h_11() {
        test_num_steps(
            TimeGranularity::Hours,
            6,
            "2001-01-01T01:01:01.0",
            "2001-01-03T19:01:02.0",
            11,
        );
    }

    #[test]
    fn num_steps_min_1() {
        test_num_steps(
            TimeGranularity::Minutes,
            1,
            "2001-01-01T01:01:01.0",
            "2001-01-01T01:02:02.0",
            1,
        );
    }

    #[test]
    fn num_steps_min_7() {
        test_num_steps(
            TimeGranularity::Minutes,
            10,
            "2001-01-01T01:01:01.0",
            "2001-01-01T02:11:02.0",
            7,
        );
    }

    #[test]
    fn num_steps_sec_0() {
        test_num_steps(
            TimeGranularity::Seconds,
            1,
            "2001-01-01T01:01:01.0",
            "2001-01-01T01:01:01.0",
            0,
        );
    }

    #[test]
    fn num_steps_sec_0_1() {
        test_num_steps(
            TimeGranularity::Seconds,
            1,
            "2001-01-01T01:01:01.0",
            "2001-01-01T01:01:02.0",
            1,
        );
    }

    #[test]
    fn num_steps_sec_1() {
        test_num_steps(
            TimeGranularity::Seconds,
            1,
            "2001-01-01T01:01:01.0",
            "2001-01-01T01:01:03.0",
            2,
        );
    }

    #[test]
    fn num_steps_sec_7() {
        test_num_steps(
            TimeGranularity::Seconds,
            10,
            "2001-01-01T01:01:01.0",
            "2001-01-01T01:02:12.0",
            7,
        );
    }

    #[test]
    fn num_steps_millis() {
        let step = TimeStep {
            granularity: TimeGranularity::Millis,
            step: 11,
        };

        assert_eq!(
            step.num_steps_in_interval(TimeInterval::new_unchecked(0, 32))
                .unwrap(),
            2
        );
        assert_eq!(
            step.num_steps_in_interval(TimeInterval::new_unchecked(0, 33))
                .unwrap(),
            3
        );
        assert_eq!(
            step.num_steps_in_interval(TimeInterval::new_unchecked(0, 34))
                .unwrap(),
            3
        );
        assert_eq!(
            step.num_steps_in_interval(TimeInterval::new_unchecked(0, 0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn num_steps_ceil() {
        let step = TimeStep {
            granularity: TimeGranularity::Millis,
            step: 10,
        };

        assert_eq!(
            step.num_steps_in_interval_ceil(TimeInterval::new_unchecked(0, 5))
                .unwrap(),
            1
        );

        assert_eq!(
            step.num_steps_in_interval_ceil(TimeInterval::new_unchecked(0, 10))
                .unwrap(),
            1
        );

        assert_eq!(
            step.num_steps_in_interval_ceil(TimeInterval::new_unchecked(0, 11))
                .unwrap(),
            2
        );

        assert_eq!(
            step.num_steps_in_interval_ceil(TimeInterval::new_unchecked(0, 15))
                .unwrap(),
            2
        );
        assert_eq!(
            step.num_steps_in_interval_ceil(TimeInterval::new_unchecked(0, 20))
                .unwrap(),
            2
        );

        assert_eq!(
            step.num_steps_in_interval_ceil(TimeInterval::new_unchecked(0, 21))
                .unwrap(),
            3
        );
    }

    #[test]
    fn test_iter_h_0() {
        let t_1 = TimeInstance::from(DateTime::new_utc(2001, 1, 1, 0, 1, 1));
        let t_2 = TimeInstance::from(DateTime::new_utc(2001, 1, 1, 0, 1, 1));

        let t_step = TimeStep {
            granularity: TimeGranularity::Hours,
            step: 1,
        };

        let iter =
            TimeStepIter::new_with_interval(TimeInterval::new_unchecked(t_1, t_2), t_step).unwrap();

        let t_vec: Vec<TimeInstance> = iter.collect();

        assert_eq!(&t_vec, &[t_1]);
    }

    #[test]
    fn test_iter_h_3() {
        let t_1 = TimeInstance::from(DateTime::new_utc(2001, 1, 1, 0, 1, 1));
        let t_2 = TimeInstance::from(DateTime::new_utc(2001, 1, 1, 3, 1, 1));

        let t_step = TimeStep {
            granularity: TimeGranularity::Hours,
            step: 1,
        };

        let iter =
            TimeStepIter::new_with_interval(TimeInterval::new_unchecked(t_1, t_2), t_step).unwrap();

        let t_vec: Vec<TimeInstance> = iter.collect();

        assert_eq!(
            &t_vec,
            &[
                t_1,
                TimeInstance::from(DateTime::new_utc(2001, 1, 1, 1, 1, 1)),
                TimeInstance::from(DateTime::new_utc(2001, 1, 1, 2, 1, 1)),
            ]
        );
    }

    #[test]
    fn snap_neg_millis() {
        test_snap(
            TimeGranularity::Millis,
            3,
            "2000-01-01T00:00:00.0",
            "1999-12-31T23:59:59.999",
            "1999-12-31T23:59:59.997",
        );
    }

    #[test]
    fn snap_neg_secs() {
        test_snap(
            TimeGranularity::Seconds,
            3,
            "2000-01-01T00:00:00.0",
            "1999-12-31T00:00:59.0",
            "1999-12-31T00:00:57",
        );
    }

    #[test]
    fn snap_neg_mins() {
        test_snap(
            TimeGranularity::Minutes,
            3,
            "2000-01-01T00:00:00.0",
            "1999-12-31T00:59:00.0",
            "1999-12-31T00:57:00.0",
        );
    }

    #[test]
    fn snap_neg_hours() {
        test_snap(
            TimeGranularity::Hours,
            3,
            "2000-01-01T00:00:00.0",
            "1999-12-31T23:00:00.0",
            "1999-12-31T21:00:0",
        );
    }

    #[test]
    fn snap_neg_days() {
        test_snap(
            TimeGranularity::Days,
            3,
            "2000-01-01T00:00:00.0",
            "1999-12-31T00:00:00.0",
            "1999-12-29T00:00:0",
        );
    }

    #[test]
    fn snap_neg_months() {
        test_snap(
            TimeGranularity::Months,
            3,
            "2000-01-01T00:00:00.0",
            "1999-12-31T00:00:00.0",
            "1999-10-01T00:00:0",
        );
    }

    #[test]
    fn snap_neg_years() {
        test_snap(
            TimeGranularity::Years,
            3,
            "2000-01-01T00:00:00.0",
            "1999-01-01T00:00:00.0",
            "1997-01-01T00:00:00.0",
        );
    }

    #[test]
    fn snap_m_12m() {
        test_snap(
            TimeGranularity::Months,
            1,
            "2014-01-01T00:00:00.0",
            "2014-12-01T12:00:00.0",
            "2014-12-01T00:00:00.0",
        );
    }

    #[test]
    fn snap_m_13m() {
        test_snap(
            TimeGranularity::Months,
            1,
            "2014-01-01T00:00:00.0",
            "2015-01-01T12:00:00.0",
            "2015-01-01T00:00:00.0",
        );
    }

    #[test]
    fn snap_m_24m() {
        test_snap(
            TimeGranularity::Months,
            1,
            "2014-01-01T00:00:00.0",
            "2015-12-01T12:00:00.0",
            "2015-12-01T00:00:00.0",
        );
    }

    #[test]
    fn snap_m_12m_neg() {
        test_snap(
            TimeGranularity::Months,
            1,
            "2014-01-01T00:00:00.0",
            "2013-01-01T12:00:00.0",
            "2013-01-01T00:00:00.0",
        );
    }

    #[test]
    fn it_adds_a_month_clamped_to_the_leap_day() {
        test_add(
            TimeGranularity::Months,
            1,
            "2020-01-31T12:34:56.789",
            "2020-02-29T12:34:56.789",
        );
    }

    #[test]
    fn it_adds_a_month_clamped_to_the_end_of_february() {
        test_add(
            TimeGranularity::Months,
            1,
            "2021-01-31T12:34:56.789",
            "2021-02-28T12:34:56.789",
        );
    }

    #[test]
    fn it_subtracts_a_month_clamped_to_the_end_of_february() {
        test_sub(
            TimeGranularity::Months,
            1,
            "2021-03-31T12:34:56.789",
            "2021-02-28T12:34:56.789",
        );
    }

    #[test]
    fn it_adds_a_year_to_a_leap_day_clamped() {
        test_add(
            TimeGranularity::Years,
            1,
            "2020-02-29T12:34:56.789",
            "2021-02-28T12:34:56.789",
        );
    }

    #[test]
    fn it_subtracts_a_year_from_a_leap_day_clamped() {
        test_sub(
            TimeGranularity::Years,
            1,
            "2020-02-29T12:34:56.789",
            "2019-02-28T12:34:56.789",
        );
    }

    #[test]
    fn it_subtracts_12_months_from_january() {
        test_sub(
            TimeGranularity::Months,
            12,
            "2000-01-15T00:00:00.0",
            "1999-01-15T00:00:00.0",
        );
    }

    #[test]
    fn it_subtracts_14_months_from_march() {
        test_sub(
            TimeGranularity::Months,
            14,
            "2000-03-01T00:00:00.0",
            "1999-01-01T00:00:00.0",
        );
    }

    #[test]
    fn it_subtracts_24_months_from_january() {
        test_sub(
            TimeGranularity::Months,
            24,
            "2000-01-01T00:00:00.0",
            "1998-01-01T00:00:00.0",
        );
    }

    #[test]
    fn it_subtracts_13_months_from_february() {
        test_sub(
            TimeGranularity::Months,
            13,
            "2000-02-01T00:00:00.0",
            "1999-01-01T00:00:00.0",
        );
    }

    #[test]
    fn it_subtracts_18_months_from_june() {
        test_sub(
            TimeGranularity::Months,
            18,
            "2000-06-01T00:00:00.0",
            "1998-12-01T00:00:00.0",
        );
    }

    #[test]
    fn it_returns_an_error_for_a_result_out_of_range() {
        let almost_min = TimeInstance::from_millis(TimeInstance::MIN.inner() + 1).unwrap();
        let almost_max = TimeInstance::from_millis(TimeInstance::MAX.inner() - 1).unwrap();

        for step in [
            TimeStep::millis(2).unwrap(),
            TimeStep::days(1).unwrap(),
            TimeStep::months(1).unwrap(),
            TimeStep::years(u32::MAX).unwrap(),
        ] {
            assert!((almost_max + step).is_err());
            assert!((almost_min - step).is_err());
            assert!(
                step.step_start(TimeInstance::EPOCH_START, i64::MIN)
                    .is_err()
            );
            assert!(
                step.step_start(TimeInstance::EPOCH_START, i64::MAX)
                    .is_err()
            );

            assert_eq!((TimeInstance::MIN + step).unwrap(), TimeInstance::MIN);
            assert_eq!((TimeInstance::MAX - step).unwrap(), TimeInstance::MAX);
        }
    }

    #[test]
    fn it_snaps_months_to_a_time_not_after_the_input() {
        test_snap(
            TimeGranularity::Months,
            1,
            "2000-01-15T00:00:00.0",
            "2000-03-10T00:00:00.0",
            "2000-02-15T00:00:00.0",
        );
    }

    #[test]
    fn it_snaps_years_to_a_time_not_after_the_input() {
        test_snap(
            TimeGranularity::Years,
            1,
            "2000-06-01T00:00:00.0",
            "2002-03-01T00:00:00.0",
            "2001-06-01T00:00:00.0",
        );
    }

    #[test]
    fn it_snaps_half_a_day_before_the_reference_to_the_previous_day() {
        test_snap(
            TimeGranularity::Days,
            1,
            "2000-01-01T00:00:00.0",
            "1999-12-31T12:00:00.0",
            "1999-12-31T00:00:00.0",
        );
    }

    #[test]
    fn it_snaps_half_an_hour_before_the_reference_to_the_previous_hour() {
        test_snap(
            TimeGranularity::Hours,
            1,
            "2000-01-01T00:00:00.0",
            "1999-12-31T23:30:00.0",
            "1999-12-31T23:00:00.0",
        );
    }

    #[test]
    fn it_snaps_half_a_minute_before_the_reference_to_the_previous_minute() {
        test_snap(
            TimeGranularity::Minutes,
            1,
            "2000-01-01T00:00:00.0",
            "1999-12-31T23:59:30.0",
            "1999-12-31T23:59:00.0",
        );
    }

    #[test]
    fn it_snaps_half_a_second_before_the_reference_to_the_previous_second() {
        test_snap(
            TimeGranularity::Seconds,
            1,
            "2000-01-01T00:00:00.0",
            "1999-12-31T23:59:59.500",
            "1999-12-31T23:59:59.0",
        );
    }

    #[test]
    fn it_rejects_deserializing_a_step_of_zero() {
        assert!(serde_json::from_str::<TimeStep>(r#"{"granularity":"months","step":1}"#).is_ok());
        assert!(serde_json::from_str::<TimeStep>(r#"{"granularity":"months","step":0}"#).is_err());
    }
}
