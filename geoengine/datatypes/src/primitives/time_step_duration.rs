//! Reading [`TimeStep`]s from ISO 8601 durations

use super::{TimeGranularity, TimeStep};
use crate::error::Error;
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, Visitor, value::MapAccessDeserializer},
};
use std::{fmt, str::FromStr};

const MILLIS_PER_SECOND: u64 = 1000;

/// Reads an ISO 8601 duration, for example `P1M` for one month or `PT1M` for one minute.
///
/// The granularity of the step is the smallest unit of the duration, so `P1Y6M` is 18 months.
/// Months and years follow the calendar, so they cannot be combined with units of a fixed length.
impl FromStr for TimeStep {
    type Err = Error;

    fn from_str(duration: &str) -> Result<Self, Self::Err> {
        parse_duration(duration).map_err(|reason| Error::InvalidTimeStepDuration {
            duration: duration.to_owned(),
            reason,
        })
    }
}

fn parse_duration(duration: &str) -> Result<TimeStep, &'static str> {
    let units = duration
        .strip_prefix('P')
        .ok_or("an ISO 8601 duration starts with `P`, for example `P1M` for one month")?;
    let (date, time) = match units.split_once('T') {
        Some((_, "")) => return Err("a time unit must follow the `T`"),
        Some((date, time)) => (date, time),
        None => (units, ""),
    };

    let mut parts = parse_parts(date, &DATE_UNITS)?;
    parts.extend(parse_parts(time, &TIME_UNITS)?);

    let granularity = parts.last().ok_or("the duration has no units")?.granularity;
    if parts
        .iter()
        .any(|part| is_calendar_unit(part.granularity) != is_calendar_unit(granularity))
    {
        return Err("months and years cannot be combined with units of a fixed length");
    }

    let step = parts
        .iter()
        .try_fold(0_u64, |sum, part| {
            let length = length_in(part.granularity, granularity);
            sum.checked_add(part.number.checked_mul(length)?)
        })
        .and_then(|step| u32::try_from(step).ok())
        .ok_or("the duration is too long")?;

    TimeStep::new(granularity, step).map_err(|_| "the duration must be greater than zero")
}

/// A number with its unit
struct Part {
    number: u64,
    granularity: TimeGranularity,
}

/// The designators in the order in which they must appear, with their number of units
type Designators = [(char, TimeGranularity, u64)];

const DATE_UNITS: [(char, TimeGranularity, u64); 4] = [
    ('Y', TimeGranularity::Years, 1),
    ('M', TimeGranularity::Months, 1),
    ('W', TimeGranularity::Days, 7),
    ('D', TimeGranularity::Days, 1),
];

const TIME_UNITS: [(char, TimeGranularity, u64); 3] = [
    ('H', TimeGranularity::Hours, 1),
    ('M', TimeGranularity::Minutes, 1),
    ('S', TimeGranularity::Seconds, 1),
];

fn parse_parts(mut text: &str, mut designators: &Designators) -> Result<Vec<Part>, &'static str> {
    let mut parts = Vec::new();

    while !text.is_empty() {
        let end = text
            .find(|c: char| c.is_ascii_alphabetic())
            .ok_or("a number has no unit")?;
        let (number, rest) = text.split_at(end);
        let index = designators
            .iter()
            .position(|(designator, ..)| rest.starts_with(*designator))
            .ok_or("a unit is unknown, repeated or in the wrong order")?;
        let (_, granularity, units) = designators[index];

        parts.push(parse_part(number, granularity, units)?);
        designators = &designators[index + 1..];
        text = &rest[1..];
    }

    Ok(parts)
}

fn parse_part(
    number: &str,
    granularity: TimeGranularity,
    units: u64,
) -> Result<Part, &'static str> {
    let (whole, fraction) = match number.split_once(['.', ',']) {
        Some((whole, fraction)) => (parse_number(whole)?, parse_fraction(fraction, granularity)?),
        None => (parse_number(number)?, 0),
    };

    // whole seconds stay seconds, so that `PT1.0S` is the same step as `PT1S`
    let (number, granularity) = if fraction == 0 {
        (whole.checked_mul(units), granularity)
    } else {
        let millis = whole
            .checked_mul(MILLIS_PER_SECOND)
            .and_then(|millis| millis.checked_add(fraction));
        (millis, TimeGranularity::Millis)
    };

    Ok(Part {
        number: number.ok_or("the duration is too long")?,
        granularity,
    })
}

/// Reads the decimal places of seconds as milliseconds
fn parse_fraction(fraction: &str, granularity: TimeGranularity) -> Result<u64, &'static str> {
    if granularity != TimeGranularity::Seconds {
        return Err("only seconds can have decimal places");
    }
    if fraction.is_empty() || fraction.len() > 3 {
        return Err("seconds need one to three digits after the decimal separator");
    }
    parse_number(&format!("{fraction:0<3}"))
}

fn parse_number(number: &str) -> Result<u64, &'static str> {
    if number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("each unit needs a positive whole number");
    }
    number.parse().map_err(|_| "the duration is too long")
}

fn is_calendar_unit(granularity: TimeGranularity) -> bool {
    matches!(
        granularity,
        TimeGranularity::Months | TimeGranularity::Years
    )
}

/// How many units of `smaller` are in one `unit`. Both follow the calendar or both have a fixed length.
fn length_in(unit: TimeGranularity, smaller: TimeGranularity) -> u64 {
    base_units(unit) / base_units(smaller)
}

/// The length in months for units that follow the calendar and in milliseconds for the others
fn base_units(granularity: TimeGranularity) -> u64 {
    match granularity {
        TimeGranularity::Millis | TimeGranularity::Months => 1,
        TimeGranularity::Seconds => MILLIS_PER_SECOND,
        TimeGranularity::Minutes => 60 * MILLIS_PER_SECOND,
        TimeGranularity::Hours => 60 * 60 * MILLIS_PER_SECOND,
        TimeGranularity::Days => 24 * 60 * 60 * MILLIS_PER_SECOND,
        TimeGranularity::Years => 12,
    }
}

impl<'de> Deserialize<'de> for TimeStep {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(TimeStepVisitor)
    }
}

struct TimeStepVisitor;

impl<'de> Visitor<'de> for TimeStepVisitor {
    type Value = TimeStep;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("an object with `granularity` and `step` or an ISO 8601 duration")
    }

    fn visit_str<E: de::Error>(self, duration: &str) -> Result<Self::Value, E> {
        duration.parse().map_err(E::custom)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        #[derive(Deserialize)]
        #[serde(rename = "TimeStep")]
        struct TimeStepObject {
            granularity: TimeGranularity,
            step: u32,
        }

        let TimeStepObject { granularity, step } =
            TimeStepObject::deserialize(MapAccessDeserializer::new(map))?;
        Ok(TimeStep { granularity, step })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parse(duration: &str) -> TimeStep {
        duration.parse().unwrap()
    }

    #[test]
    fn it_reads_durations() {
        assert_eq!(parse("P1Y"), TimeStep::years(1).unwrap());
        assert_eq!(parse("P1M"), TimeStep::months(1).unwrap());
        assert_eq!(parse("P2W"), TimeStep::days(14).unwrap());
        assert_eq!(parse("P10D"), TimeStep::days(10).unwrap());
        assert_eq!(parse("PT6H"), TimeStep::hours(6).unwrap());
        assert_eq!(parse("PT1M"), TimeStep::minutes(1).unwrap());
        assert_eq!(parse("PT30S"), TimeStep::seconds(30).unwrap());
        assert_eq!(parse("PT0.25S"), TimeStep::millis(250).unwrap());
        assert_eq!(parse("PT1,5S"), TimeStep::millis(1500).unwrap());
        assert_eq!(parse("PT1.000S"), parse("PT1S"));
    }

    #[test]
    fn it_combines_units_into_the_smallest_one() {
        assert_eq!(parse("P1Y6M"), TimeStep::months(18).unwrap());
        assert_eq!(parse("P1W1D"), TimeStep::days(8).unwrap());
        assert_eq!(parse("P1DT12H"), TimeStep::hours(36).unwrap());
        assert_eq!(parse("PT1M0.5S"), TimeStep::millis(60_500).unwrap());
    }

    #[test]
    fn it_rejects_invalid_durations() {
        for duration in [
            "",
            "1M",
            "p1m",
            "P",
            "PT",
            "P1DT",
            "P1",
            "PM",
            "P1X",
            "P1H",
            "PT1D",
            "P1M1Y",
            "P1D1D",
            "P-1M",
            "P+1M",
            "-P1M",
            "P 1M",
            "P1.5M",
            "P1.5D",
            "PT0.1234S",
            "PT.5S",
            "PT1.S",
            "PT1,S",
            "P0D",
            "P0Y0M",
            "P1M2D",
            "P1MT1H",
            "P1Y1W",
            "P4294967296D",
            "P99999999999999999999D",
            "P18446744073709551615W",
            "Pä1M",
            "P1ä",
        ] {
            assert!(
                matches!(
                    duration.parse::<TimeStep>(),
                    Err(Error::InvalidTimeStepDuration { .. })
                ),
                "{duration} must be invalid"
            );
        }
    }

    #[test]
    fn it_deserializes_objects_and_durations_but_serializes_objects() {
        let object = json!({"granularity": "months", "step": 1});
        let month = TimeStep::months(1).unwrap();

        assert_eq!(
            serde_json::from_value::<TimeStep>(object.clone()).unwrap(),
            month
        );
        assert_eq!(
            serde_json::from_value::<TimeStep>(json!("P1M")).unwrap(),
            month
        );
        assert_eq!(serde_json::to_value(month).unwrap(), object);

        let error = |value| {
            serde_json::from_value::<TimeStep>(value)
                .unwrap_err()
                .to_string()
        };
        assert_eq!(
            error(json!("P1M2D")),
            "`P1M2D` is not a valid time step: months and years cannot be combined with units of a fixed length"
        );
        assert!(
            error(json!({"granularity": "month", "step": 1})).contains("unknown variant `month`")
        );
        assert!(error(json!(1)).contains("ISO 8601 duration"));
    }
}
