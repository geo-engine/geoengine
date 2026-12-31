use std::ops::{Mul, Sub};
use std::{cmp::max, convert::TryInto, ops::Add};

use serde::{Deserialize, Serialize};

use postgres_types::{FromSql, ToSql};
use snafu::{OptionExt, ensure};

use crate::error::{self, Error};
use crate::primitives::TimeInstance;
use crate::util::Result;

use super::{DateTime, Duration, TimeInterval};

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

/// A step in time.
///
/// It is stored as an object, but it can also be read from an ISO 8601 duration like `P1M`.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, ToSql, FromSql)]
pub struct TimeStep {
    pub granularity: TimeGranularity,
    pub step: u32, // TODO: ensure on deserialization it is > 0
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

    /// Resolves how many `TimeStep`-sized intervals fit into a given `TimeInterval`.
    /// Remember that `TimeInterval` is not inclusive.
    ///
    /// # Errors
    /// This method uses chrono and therefore fails if a `TimeInstance` is outside chronos valid date range.
    ///
    pub fn num_steps_in_interval(self, time_interval: TimeInterval) -> Result<u32> {
        // TODO: assess failing
        let end = time_interval.end();
        // .as_naive_date_time()
        // .ok_or(NoDateTimeValid {
        //     time_instance: time_interval.end(),
        // })?;
        let start = time_interval.start();
        // .as_naive_date_time()
        // .ok_or(NoDateTimeValid {
        //     time_instance: time_interval.start(),
        // })?;

        let duration = end - start;

        if duration.is_zero() || self.step == 0 {
            return Ok(0);
        }

        let num_steps: i64 = match self.granularity {
            TimeGranularity::Millis => duration.num_milliseconds() / i64::from(self.step),
            TimeGranularity::Seconds => duration.num_seconds() / i64::from(self.step),
            TimeGranularity::Minutes => duration.num_minutes() / i64::from(self.step),
            TimeGranularity::Hours => duration.num_hours() / i64::from(self.step),
            TimeGranularity::Days => duration.num_days() / i64::from(self.step),
            TimeGranularity::Months => {
                let start = start.as_date_time().ok_or(Error::NoDateTimeValid {
                    time_instance: time_interval.start(),
                })?;
                let end = end.as_date_time().ok_or(Error::NoDateTimeValid {
                    time_instance: time_interval.start(),
                })?;

                let diff_years = i64::from(end.year() - start.year());
                let diff_months =
                    i64::from(end.month()) - i64::from(start.month()) + diff_years * 12;

                diff_months / i64::from(self.step)
            }
            TimeGranularity::Years => {
                let start = start.as_date_time().ok_or(Error::NoDateTimeValid {
                    time_instance: time_interval.start(),
                })?;
                let end = end.as_date_time().ok_or(Error::NoDateTimeValid {
                    time_instance: time_interval.start(),
                })?;

                i64::from(end.year() - start.year()) / i64::from(self.step)
            }
        };

        u32::try_from(max(0, num_steps)).map_err(|_| Error::TooManyTimeSteps { steps: num_steps })
    }

    /// Resolves how many `TimeStep`-sized intervals fit into a given `TimeInterval`.
    /// The last step is included into the result even if it does not fit completely.
    /// Remember that `TimeInterval` is not inclusive.
    ///
    /// # Errors
    /// This method uses chrono and therefore fails if a `TimeInstance` is outside chronos valid date range.
    ///
    pub fn num_steps_in_interval_ceil(self, time_interval: TimeInterval) -> Result<u32> {
        // compute the number of steps that are still contained in the `time_interval`
        // this has to be at least 1 as the start of the interval is always contained
        let mut num_steps = self.num_steps_in_interval(time_interval)?.max(1);
        if self.add_steps_to(time_interval.start(), i64::from(num_steps))? < time_interval.end() {
            // the next step is partially contained so we need to add one more step
            num_steps = num_steps.checked_add(1).ok_or(Error::TooManyTimeSteps {
                steps: i64::from(num_steps) + 1,
            })?;
        }
        Ok(num_steps)
    }

    /// The length of the step in its smallest unit
    fn length(self) -> StepLength {
        let step = i64::from(self.step);

        match self.granularity {
            TimeGranularity::Millis => StepLength::Millis(step),
            TimeGranularity::Seconds => StepLength::Millis(step * 1000),
            TimeGranularity::Minutes => StepLength::Millis(step * 60 * 1000),
            TimeGranularity::Hours => StepLength::Millis(step * 60 * 60 * 1000),
            TimeGranularity::Days => StepLength::Millis(step * 24 * 60 * 60 * 1000),
            TimeGranularity::Months => StepLength::Months(step),
            TimeGranularity::Years => StepLength::Months(step * 12),
        }
    }

    /// Moves `time` by a number of steps, which can be negative.
    ///
    /// If a month does not have the day of `time`, the result is the last day of this month.
    /// So 31 January plus one month is 28 or 29 February, and plus two months is 31 March.
    /// For a series of times, always count from the same `time` and not from the previous result,
    /// since a shorter month would otherwise change the day of all later times.
    ///
    /// # Errors
    /// Fails if the result is outside of the valid times.
    pub fn add_steps_to(self, time: TimeInstance, steps: i64) -> Result<TimeInstance> {
        if time.is_min() || time.is_max() {
            // begin and end of time are special values, we don't want to do arithmetics on them
            return Ok(time);
        }

        match self.length() {
            StepLength::Millis(millis) => {
                TimeInstance::from_millis(time.inner().saturating_add(millis.saturating_mul(steps)))
            }
            StepLength::Months(months) => add_months(time, months.saturating_mul(steps)),
        }
    }

    /// The number of steps from the `reference` to the latest step that is not after `time`.
    /// It is negative for a `time` before the `reference`.
    ///
    /// # Errors
    /// This method uses chrono and therefore fails if a `TimeInstance` is outside chronos valid date range.
    ///
    pub fn steps_since(self, reference: TimeInstance, time: TimeInstance) -> Result<i64> {
        // a step of zero has no other step than the reference
        let steps_between =
            |distance: i64, length: i64| distance.checked_div_euclid(length).unwrap_or(0);

        match self.length() {
            StepLength::Millis(millis) => {
                Ok(steps_between(time.inner() - reference.inner(), millis))
            }
            StepLength::Months(months) => {
                let distance = months_since_year_zero(date_time_of(time)?)
                    - months_since_year_zero(date_time_of(reference)?);
                let steps = steps_between(distance, months);

                // the reference can be at a later day or time of the month
                if self.add_steps_to(reference, steps)? > time {
                    Ok(steps - 1)
                } else {
                    Ok(steps)
                }
            }
        }
    }

    /// Snaps a `TimeInstance` relative to a given reference `TimeInstance`.
    /// The result is the latest step that is not after `time_to_snap`.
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
        let time_to_snap: TimeInstance = time_to_snap.try_into()?;

        self.add_steps_to(reference, self.steps_since(reference, time_to_snap)?)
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

/// The length of a [`TimeStep`]
enum StepLength {
    /// The same length for every step
    Millis(i64),
    /// The length depends on the months
    Months(i64),
}

fn date_time_of(time: TimeInstance) -> Result<DateTime> {
    time.as_date_time().context(error::NoDateTimeValid {
        time_instance: time,
    })
}

fn months_since_year_zero(date_time: DateTime) -> i64 {
    i64::from(date_time.year()) * 12 + i64::from(date_time.month0())
}

/// Moves `time` by a number of months to the same day and time of day, or to the last day of the
/// month if it does not have this day.
///
/// # Errors
/// Fails if the result is outside of the valid times.
fn add_months(time: TimeInstance, months: i64) -> Result<TimeInstance> {
    let date_time = date_time_of(time)?;

    let months = months_since_year_zero(date_time).saturating_add(months);
    let year = i32::try_from(months.div_euclid(12)).unwrap_or(if months < 0 {
        i32::MIN
    } else {
        i32::MAX
    });
    let month = months.rem_euclid(12) as u8 + 1;
    let day = date_time.day().min(days_in_month(year, month));

    let date_time = DateTime::new_utc_checked_with_millis(
        year,
        month,
        day,
        date_time.hour(),
        date_time.minute(),
        date_time.second(),
        date_time.millisecond(),
    )
    .context(error::DateTimeOutOfBounds { year, month, day })?;

    Ok(TimeInstance::from(date_time))
}

fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

impl Add<TimeStep> for TimeInstance {
    type Output = Result<TimeInstance>;

    fn add(self, rhs: TimeStep) -> Self::Output {
        rhs.add_steps_to(self, 1)
    }
}

impl Sub<TimeStep> for TimeInstance {
    type Output = Result<TimeInstance>;

    fn sub(self, rhs: TimeStep) -> Self::Output {
        rhs.add_steps_to(self, -1)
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
    /// The number of steps from the `reference_time` to the next item
    curr: i64,
    /// The number of steps from the `reference_time` to the first step that is not an item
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

        time_step.add_steps_to(reference_time, i64::from(steps))?;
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

    /// Create a new `TimeStepIter` for the steps from `first` to before `end`, counted from the `reference_time`.
    /// # Errors
    /// This method fails if the start of the first step or the end of the last one is not valid in chrono.
    pub(super) fn new_with_steps(
        reference_time: TimeInstance,
        time_step: TimeStep,
        first: i64,
        end: i64,
    ) -> Result<Self> {
        time_step.add_steps_to(reference_time, first)?;
        time_step.add_steps_to(reference_time, end)?;
        Ok(Self {
            reference_time,
            time_step,
            curr: first,
            end,
        })
    }

    /// Create a new `TimeStepIter` which produces all `TimeInstance`s contained in the given `time_interval`.
    /// # Errors
    /// This method fails if the start or end values of the interval are not valid in chrono, or if the start
    /// value is the begin of time (`TimeInstance::MIN`).
    pub fn new_with_interval(time_interval: TimeInterval, time_step: TimeStep) -> Result<Self> {
        ensure!(
            !time_interval.start().is_min(),
            error::TimeStepIterStartMustNotBeBeginOfTime,
        );

        let num_steps = time_step.num_steps_in_interval_ceil(time_interval)?;

        Self::new(time_interval.start(), time_step, num_steps)
    }

    /// Create a new `Iterator` which will return the `TimeInterval` from each step to the next one.
    /// The `Iterator` uses a maximum value `max_t2` if the end of the `TimeInterval` is not valid.
    pub fn into_intervals(self, max_t2: TimeInstance) -> TimeStepIntervalIter {
        TimeStepIntervalIter {
            steps: self,
            max_t2,
        }
    }

    /// The time of the next step, even if it is not an item anymore
    fn peek(&self) -> Result<TimeInstance> {
        self.time_step.add_steps_to(self.reference_time, self.curr)
    }
}

impl Iterator for TimeStepIter {
    type Item = TimeInstance;

    fn next(&mut self) -> Option<Self::Item> {
        if self.curr >= self.end {
            return None;
        }

        let next = self.peek().ok()?;

        self.curr += 1;

        Some(next)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = usize::try_from(self.end - self.curr).unwrap_or(0);
        (remaining, Some(remaining))
    }
}

/// An `Iterator` over the intervals between the steps of a [`TimeStepIter`]
#[derive(Debug, Clone)]
pub struct TimeStepIntervalIter {
    steps: TimeStepIter,
    max_t2: TimeInstance,
}

impl Iterator for TimeStepIntervalIter {
    type Item = TimeInterval;

    fn next(&mut self) -> Option<Self::Item> {
        let t_1 = self.steps.next()?;
        let t_2 = self.steps.peek().unwrap_or(self.max_t2);
        Some(TimeInterval::new_unchecked(t_1, t_2))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.steps.size_hint()
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    use crate::primitives::DateTimeParseFormat;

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
    fn it_snaps_to_an_earlier_time_before_the_reference() {
        for (granularity, expected) in [
            (TimeGranularity::Seconds, "1969-07-20T12:30:30.0"),
            (TimeGranularity::Minutes, "1969-07-20T12:30:00.0"),
            (TimeGranularity::Hours, "1969-07-20T12:00:00.0"),
            (TimeGranularity::Days, "1969-07-20T00:00:00.0"),
        ] {
            test_snap(
                granularity,
                1,
                "1970-01-01T00:00:00.0",
                "1969-07-20T12:30:30.5",
                expected,
            );
        }
    }

    #[test]
    fn it_snaps_to_an_earlier_time_for_a_reference_within_a_month() {
        let reference = "1970-06-15T12:00:00.0";
        let time = "2014-02-10T00:00:00.0";

        test_snap(
            TimeGranularity::Months,
            1,
            reference,
            time,
            "2014-01-15T12:00:00.0",
        );
        test_snap(
            TimeGranularity::Years,
            1,
            reference,
            time,
            "2013-06-15T12:00:00.0",
        );
    }

    #[test]
    fn it_does_not_panic_at_the_end_of_time() {
        let just_before_end = TimeInstance::from_millis(TimeInstance::MAX.inner() - 1000).unwrap();

        for granularity in [
            TimeGranularity::Seconds,
            TimeGranularity::Hours,
            TimeGranularity::Days,
            TimeGranularity::Months,
            TimeGranularity::Years,
        ] {
            let step = TimeStep::new(granularity, 7).unwrap();
            assert!((just_before_end + step).is_err());
        }
    }

    #[test]
    fn it_subtracts_whole_years_of_months() {
        let january = TimeInstance::from(DateTime::new_utc(2014, 1, 1, 0, 0, 0));

        assert_eq!(
            (january - TimeStep::months(12).unwrap()).unwrap(),
            TimeInstance::from(DateTime::new_utc(2013, 1, 1, 0, 0, 0))
        );
    }

    #[test]
    fn it_iterates_over_steps_that_exceed_u32_in_total() {
        let start = TimeInstance::from(DateTime::new_utc(2014, 1, 1, 0, 0, 0));
        let end = TimeInstance::from(DateTime::new_utc(2014, 3, 2, 0, 0, 0));
        let interval = TimeInterval::new(start, end).unwrap();
        let one_hour = TimeStep::millis(3_600_000).unwrap();

        let times: Vec<_> = TimeStepIter::new_with_interval(interval, one_hour)
            .unwrap()
            .collect();

        assert_eq!(times.len(), 60 * 24);
        assert_eq!(times.last(), Some(&(end - 3_600_000)));
        assert!(TimeStepIter::new_with_interval(interval, TimeStep::millis(1).unwrap()).is_err());
    }

    fn utc(year: i32, month: u8, day: u8) -> TimeInstance {
        DateTime::new_utc(year, month, day, 12, 30, 0).into()
    }

    #[test]
    fn it_uses_the_last_day_of_shorter_months() {
        let month = TimeStep::months(1).unwrap();
        let year = TimeStep::years(1).unwrap();

        assert_eq!((utc(2024, 1, 31) + month).unwrap(), utc(2024, 2, 29));
        assert_eq!((utc(2023, 1, 31) + month).unwrap(), utc(2023, 2, 28));
        assert_eq!((utc(1900, 1, 31) + month).unwrap(), utc(1900, 2, 28));
        assert_eq!((utc(2000, 1, 31) + month).unwrap(), utc(2000, 2, 29));
        assert_eq!((utc(2024, 3, 31) - month).unwrap(), utc(2024, 2, 29));
        assert_eq!((utc(2024, 2, 29) + year).unwrap(), utc(2025, 2, 28));

        // the last day of a shorter month stays the same day
        assert_eq!((utc(2024, 4, 30) + month).unwrap(), utc(2024, 5, 30));
    }

    #[test]
    fn it_counts_months_from_the_reference() {
        let steps = TimeStepIter::new(utc(2024, 1, 31), TimeStep::months(1).unwrap(), 5).unwrap();

        assert_eq!(
            steps.clone().collect::<Vec<_>>(),
            [
                utc(2024, 1, 31),
                utc(2024, 2, 29),
                utc(2024, 3, 31),
                utc(2024, 4, 30),
                utc(2024, 5, 31),
            ]
        );
        assert_eq!(
            steps.into_intervals(TimeInstance::MAX).last(),
            Some(TimeInterval::new(utc(2024, 5, 31), utc(2024, 6, 30)).unwrap())
        );
    }

    #[test]
    fn it_snaps_to_the_last_day_of_shorter_months() {
        let month = TimeStep::months(1).unwrap();
        let reference = utc(2024, 1, 31);
        let snap = |time| month.snap_relative(reference, time).unwrap();

        assert_eq!(snap(utc(2024, 2, 28)), utc(2024, 1, 31));
        assert_eq!(snap(utc(2024, 2, 29)), utc(2024, 2, 29));
        assert_eq!(snap(utc(2024, 3, 30)), utc(2024, 2, 29));
        assert_eq!(snap(utc(2024, 3, 31)), utc(2024, 3, 31));
        // before the reference
        assert_eq!(snap(utc(2023, 3, 1)), utc(2023, 2, 28));

        let leap_day = utc(2020, 2, 29);
        let year = TimeStep::years(1).unwrap();
        assert_eq!(
            year.snap_relative(leap_day, utc(2023, 6, 1)).unwrap(),
            utc(2023, 2, 28)
        );
        assert_eq!(
            year.snap_relative(leap_day, utc(2024, 6, 1)).unwrap(),
            utc(2024, 2, 29)
        );
    }
}
