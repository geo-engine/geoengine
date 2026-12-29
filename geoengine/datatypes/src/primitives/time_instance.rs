use super::datetime::DateTimeError;
use super::{DateTime, Duration};
use crate::{
    primitives::error::{self},
    util::Result,
};
use chrono::{Months, NaiveTime, Utc};
use postgres_types::{FromSql, ToSql};
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ensure};
use std::ops::AddAssign;
use std::{
    convert::TryFrom,
    fmt::Formatter,
    ops::{Add, Sub},
    str::FromStr,
};

#[derive(Clone, Copy, Serialize, PartialEq, Eq, PartialOrd, Ord, Debug, FromSql, ToSql, Hash)]
#[repr(C)]
#[postgres(transparent)]
pub struct TimeInstance(i64);

impl TimeInstance {
    pub fn from_millis(millis: i64) -> Result<Self> {
        ensure!(
            Self::MIN.inner() <= millis && millis <= Self::MAX.inner(),
            error::InvalidTimeInstance {
                min: Self::MIN,
                max: Self::MAX,
                is: millis
            }
        );

        Ok(TimeInstance(millis))
    }

    pub const fn from_millis_unchecked(millis: i64) -> Self {
        TimeInstance(millis)
    }

    #[expect(
        clippy::missing_panics_doc,
        reason = "every valid `TimeInstance` has a date time"
    )]
    pub fn as_datetime_string(self) -> String {
        let instance = self.clamp(TimeInstance::MIN, TimeInstance::MAX);

        instance
            .as_date_time()
            .expect("TimeInstance is not valid")
            .to_datetime_string()
    }

    #[expect(
        clippy::missing_panics_doc,
        reason = "every valid `TimeInstance` has a date time"
    )]
    pub fn as_datetime_string_with_millis(self) -> String {
        let instance = self.clamp(TimeInstance::MIN, TimeInstance::MAX);

        instance
            .as_date_time()
            .expect("TimeInstance is not valid")
            .to_datetime_string_with_millis()
    }

    pub const fn inner(self) -> i64 {
        self.0
    }

    pub fn now() -> Self {
        Self::from(DateTime::now())
    }

    /// Converts a `TimeInstance` to a `DateTime`.
    /// If this would overflow the range of `DateTime`, the result is `None`.
    pub fn as_date_time(self) -> Option<DateTime> {
        DateTime::try_from(self).ok()
    }

    /// Returns true if this instance equals `Self::MIN`, i.e., represents the start of time.
    #[inline]
    pub fn is_min(self) -> bool {
        self == Self::MIN
    }

    /// Returns true if this instance equals `Self::MAX`, i.e., represents the end of time.
    #[inline]
    pub fn is_max(self) -> bool {
        self == Self::MAX
    }

    /// Adds calendar months (or subtracts them if `months` is negative) and keeps the day and the
    /// time of day. A day that the target month does not have becomes the last millisecond of
    /// that month.
    ///
    /// Together with [`Self::sub_months_or_next_month`] this is a monotone pair:
    /// `x.sub_months_or_next_month(n) <= t` if and only if `x <= t.add_months_or_month_end(n)`.
    ///
    /// # Errors
    /// Fails if the result is outside of the range of `TimeInstance`.
    ///
    pub fn add_months_or_month_end(self, months: i64) -> Result<Self> {
        self.add_months(months, |next_month| next_month - 1)
    }

    /// Subtracts calendar months (or adds them if `months` is negative) and keeps the day and the
    /// time of day. A day that the target month does not have becomes the first instant of the
    /// month after it.
    ///
    /// This is the counterpart of [`Self::add_months_or_month_end`].
    ///
    /// # Errors
    /// Fails if the result is outside of the range of `TimeInstance`.
    ///
    pub fn sub_months_or_next_month(self, months: i64) -> Result<Self> {
        self.add_months(-months, |next_month| next_month)
    }

    /// `missing_day` gives the result for a day that the target month does not have, from the
    /// first instant of the month after it.
    fn add_months(self, months: i64, missing_day: impl Fn(Self) -> Self) -> Result<Self> {
        if self.is_min() || self.is_max() {
            // begin and end of time are special values, we don't want to do arithmetics on them
            return Ok(self);
        }

        let shift = || {
            let shifted = self.add_months_clamped(months)?;
            if shifted.day() == self.as_date_time()?.day() {
                return Some(shifted.into());
            }

            // the day does not exist, so `shifted` is on the last day of the month
            let next_day = chrono::DateTime::<Utc>::from(shifted)
                .date_naive()
                .succ_opt()?
                .and_time(NaiveTime::MIN);
            Some(missing_day(DateTime::from(next_day.and_utc()).into()))
        };

        shift().context(crate::error::NoDateTimeValid {
            time_instance: self,
        })
    }

    /// Adds calendar months (or subtracts them if `months` is negative) and keeps the day and the
    /// time of day. A day that the target month does not have becomes the last day of that month.
    /// Returns `None` if the result is out of range.
    pub(super) fn add_months_clamped(self, months: i64) -> Option<DateTime> {
        let date_time: chrono::DateTime<Utc> = self.as_date_time()?.into();
        let magnitude = Months::new(u32::try_from(months.unsigned_abs()).ok()?);
        if months.is_negative() {
            date_time.checked_sub_months(magnitude)
        } else {
            date_time.checked_add_months(magnitude)
        }
        .map(Into::into)
    }

    pub const MIN: Self = TimeInstance::from_millis_unchecked(-8_334_601_228_800_000);
    pub const MAX: Self = TimeInstance::from_millis_unchecked(8_210_266_876_799_999);

    pub const EPOCH_START: Self = TimeInstance::from_millis_unchecked(0);
}

impl std::fmt::Display for TimeInstance {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let instance = self.clamp(&TimeInstance::MIN, &TimeInstance::MAX);
        let datetime = instance
            .as_date_time()
            .expect("time instance was clamped into valid range");
        write!(f, "{datetime}")
    }
}

impl TryFrom<i64> for TimeInstance {
    type Error = crate::error::Error;

    fn try_from(milliseconds: i64) -> Result<Self> {
        TimeInstance::from_millis(milliseconds)
    }
}

impl From<TimeInstance> for i64 {
    fn from(time_instance: TimeInstance) -> Self {
        time_instance.inner()
    }
}

impl Add<i64> for TimeInstance {
    type Output = Self;

    fn add(self, rhs: i64) -> Self::Output {
        if self.is_min() || self.is_max() {
            // begin and end of time are special values, we don't want to do arithmetics on them
            return self;
        }
        TimeInstance::from_millis_unchecked(self.0 + rhs)
    }
}

impl AddAssign<i64> for TimeInstance {
    fn add_assign(&mut self, rhs: i64) {
        *self = *self + rhs;
    }
}

impl Sub<i64> for TimeInstance {
    type Output = Self;

    fn sub(self, rhs: i64) -> Self::Output {
        if self.is_min() || self.is_max() {
            // begin and end of time are special values, we don't want to do arithmetics on them
            return self;
        }
        TimeInstance::from_millis_unchecked(self.0 - rhs)
    }
}

impl Add<Duration> for TimeInstance {
    type Output = Self;

    fn add(self, rhs: Duration) -> Self::Output {
        if self.is_min() || self.is_max() {
            // begin and end of time are special values, we don't want to do arithmetics on them
            return self;
        }
        TimeInstance::from_millis_unchecked(self.0 + rhs.num_milliseconds())
    }
}

impl Sub<Duration> for TimeInstance {
    type Output = Self;

    fn sub(self, rhs: Duration) -> Self::Output {
        if self.is_min() || self.is_max() {
            // begin and end of time are special values, we don't want to do arithmetics on them
            return self;
        }
        TimeInstance::from_millis_unchecked(self.0 - rhs.num_milliseconds())
    }
}

impl Sub<TimeInstance> for TimeInstance {
    type Output = Duration;

    fn sub(self, rhs: Self) -> Self::Output {
        Duration::milliseconds(self.0 - rhs.0)
    }
}

impl FromStr for TimeInstance {
    type Err = DateTimeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let date_time = DateTime::from_str(s)?;
        Ok(date_time.into())
    }
}

impl<'de> Deserialize<'de> for TimeInstance {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct IsoStringOrUnixTimestamp;

        impl serde::de::Visitor<'_> for IsoStringOrUnixTimestamp {
            type Value = TimeInstance;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("RFC 3339 timestamp string or Unix timestamp integer")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                TimeInstance::from_str(value).map_err(E::custom)
            }

            fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                TimeInstance::from_millis(v).map_err(E::custom)
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Self::visit_i64(self, v as i64)
            }
        }

        if deserializer.is_human_readable() {
            deserializer.deserialize_any(IsoStringOrUnixTimestamp)
        } else {
            let millis = i64::deserialize(deserializer)?;
            TimeInstance::from_millis(millis).map_err(serde::de::Error::custom)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_wrt_chrono() {
        assert_eq!(TimeInstance::MIN, TimeInstance::from(DateTime::MIN));
        assert_eq!(TimeInstance::MAX, TimeInstance::from(DateTime::MAX));
    }

    #[test]
    fn time_limits() {
        assert_eq!(TimeInstance::MIN + 1, TimeInstance::MIN);
        assert_eq!(TimeInstance::MIN - 1, TimeInstance::MIN);
        assert_eq!(TimeInstance::MAX + 1, TimeInstance::MAX);
        assert_eq!(TimeInstance::MAX - 1, TimeInstance::MAX);
    }

    #[test]
    fn it_adds_months_as_a_monotone_pair() {
        let start = TimeInstance::from(DateTime::new_utc(2019, 1, 1, 0, 0, 0));
        // the first and last milliseconds of a day and a time in between
        let times: Vec<TimeInstance> = (0..5 * 366)
            .flat_map(|day| {
                [0, 1, 45_296_789, 86_399_999]
                    .map(|millis| start + Duration::days(day) + Duration::milliseconds(millis))
            })
            .collect();

        for months in -25..=25 {
            let query = |t: TimeInstance| t.add_months_or_month_end(months).unwrap();
            let result = |x: TimeInstance| x.sub_months_or_next_month(months).unwrap();

            for pair in times.windows(2) {
                assert!(query(pair[0]) <= query(pair[1]), "{} {months}", pair[0]);
                assert!(result(pair[0]) <= result(pair[1]), "{} {months}", pair[0]);
            }

            // Both sides are monotone, so `result(x) <= t` changes from true to false once along
            // `x`: it is enough to check the last `x` with true, and the one after it.
            for &t in &times {
                let last = query(t);
                assert!(result(last) <= t, "{t} {months}");
                assert!(result(last + 1) > t, "{t} {months}");
            }
        }
    }

    #[test]
    fn it_adds_months_at_month_ends() {
        let time =
            |year, month, day| TimeInstance::from(DateTime::new_utc(year, month, day, 6, 0, 0));
        let midnight =
            |year, month, day| TimeInstance::from(DateTime::new_utc(year, month, day, 0, 0, 0));

        for (start, months, month_end, next_month) in [
            // the day exists
            (time(2000, 1, 15), -12, time(1999, 1, 15), time(1999, 1, 15)),
            (time(2019, 2, 28), 12, time(2020, 2, 28), time(2020, 2, 28)),
            // it does not
            (
                time(2019, 1, 29),
                1,
                midnight(2019, 3, 1) - 1,
                midnight(2019, 3, 1),
            ),
            (
                time(2020, 3, 31),
                -1,
                midnight(2020, 3, 1) - 1,
                midnight(2020, 3, 1),
            ),
            (
                time(2020, 2, 29),
                12,
                midnight(2021, 3, 1) - 1,
                midnight(2021, 3, 1),
            ),
        ] {
            assert_eq!(start.add_months_or_month_end(months).unwrap(), month_end);
            assert_eq!(start.sub_months_or_next_month(-months).unwrap(), next_month);
        }
    }

    #[test]
    fn it_adds_months_at_the_limits_of_time() {
        for limit in [TimeInstance::MIN, TimeInstance::MAX] {
            assert_eq!(limit.add_months_or_month_end(1).unwrap(), limit);
            assert_eq!(limit.sub_months_or_next_month(1).unwrap(), limit);
        }

        for months in [i64::from(i32::MIN) * 12, i64::from(i32::MAX) * 12] {
            assert!(
                TimeInstance::EPOCH_START
                    .add_months_or_month_end(months)
                    .is_err()
            );
            assert!(
                TimeInstance::EPOCH_START
                    .sub_months_or_next_month(months)
                    .is_err()
            );
        }
    }
}
