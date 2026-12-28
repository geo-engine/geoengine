use std::fmt::Display;
use std::hash::Hasher;

use crate::util::Result;
use crate::{error::Error, processing::circle_merging_quadtree::weighted_mean};

use geoengine_datatypes::primitives::{DataRef, FeatureDataRef, FiniteCoordinate2D, TimeInstance};
use rustc_hash::FxHasher;
use serde::{Deserialize, Serialize};

const MAX_STRINGS_IN_SAMPLE: usize = 3;

#[derive(Debug, Clone, PartialEq, Default)]
pub enum AttributeAggregate {
    MeanNumber(MeanAggregator),
    StringSample(StringSampler),
    #[default]
    Null, // Representing a missing aggregate
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AttributeAggregateType {
    MeanNumber,
    StringSample,
    Null, // Representing a missing aggregate
}

pub trait AttributeAggregator {
    fn merge(&mut self, other: &Self) -> Result<()>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct MeanAggregator {
    pub mean: f64,
    n: usize,
}

/// A random sample of the different texts of a circle, weighted by the number of locations of each text.
///
/// This is bottom-k sampling: each value gets a priority and the sample keeps the lowest ones.
/// Each text is kept only once, with its lowest priority, which corresponds to the weighted reservoir sampling of
/// [Efraimidis and Spirakis (2006)](https://doi.org/10.1016/j.ipl.2005.11.003).
///
/// The priorities are hashes of the value and its location instead of random numbers.
/// Thus, the sample neither depends on the order of the points nor on the order in which circles are merged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StringSampler {
    /// Ordered by priority, with at most [`MAX_STRINGS_IN_SAMPLE`] different texts
    samples: Vec<SampledText>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SampledText {
    key: SampleKey,
    text: Box<str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SampleKey {
    priority: u64,
    /// Identifies equal texts without creating them
    value_hash: u64,
}

impl SampleKey {
    fn for_text(text: &str, coordinate: FiniteCoordinate2D) -> Self {
        let mut hasher = FxHasher::default();
        hasher.write(text.as_bytes());
        Self::new(hasher.finish(), coordinate)
    }

    fn for_time(time: TimeInstance, coordinate: FiniteCoordinate2D) -> Self {
        let mut hasher = FxHasher::default();
        hasher.write_i64(time.inner());
        Self::new(hasher.finish(), coordinate)
    }

    fn new(value_hash: u64, coordinate: FiniteCoordinate2D) -> Self {
        let mut hasher = FxHasher::default();
        hasher.write_u64(value_hash);
        hasher.write_u64(coordinate.x.get().to_bits());
        hasher.write_u64(coordinate.y.get().to_bits());

        Self {
            priority: mix_bits(hasher.finish()),
            value_hash,
        }
    }
}

/// The finalizer of `SplitMix64`. `FxHasher` alone does not distribute similar coordinates evenly.
fn mix_bits(mut hash: u64) -> u64 {
    hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}

impl MeanAggregator {
    pub fn from_value(value: f64) -> Self {
        MeanAggregator { mean: value, n: 1 }
    }
}

impl Display for AttributeAggregateType {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::result::Result<(), std::fmt::Error> {
        match self {
            AttributeAggregateType::MeanNumber => fmt.write_str("MeanNumber"),
            AttributeAggregateType::StringSample => fmt.write_str("StringSample"),
            AttributeAggregateType::Null => fmt.write_str("Null"),
        }
    }
}

impl AttributeAggregate {
    /// Merge two aggregates. Sets it to `Null` if there is any error.
    pub fn merge(&mut self, other: &AttributeAggregate) {
        // nulls are ignored, like in SQL aggregates

        let mut self_and_other = (self, other);

        let was_error = match &mut self_and_other {
            (AttributeAggregate::MeanNumber(a), AttributeAggregate::MeanNumber(b)) => a.merge(b),

            (AttributeAggregate::StringSample(a), AttributeAggregate::StringSample(b)) => {
                a.merge(b)
            }
            // if there is null on the other side, just leave it as it is
            (_, AttributeAggregate::Null) => Ok(()),
            // if there is null on this side, just take the other side
            &mut (ref mut this @ &mut AttributeAggregate::Null, ref mut other) => {
                **this = other.clone();
                Ok(())
            }
            // for now, if anything weird happens, just set it to null
            (this, o) => Err(Error::InvalidType {
                expected: this.variant_type().to_string(),
                found: o.variant_type().to_string(),
            }),
        }
        .is_err();

        if was_error {
            *self_and_other.0 = AttributeAggregate::Null;
        }
    }

    pub fn variant_type(&self) -> AttributeAggregateType {
        match self {
            AttributeAggregate::MeanNumber(_) => AttributeAggregateType::MeanNumber,
            AttributeAggregate::StringSample(_) => AttributeAggregateType::StringSample,
            AttributeAggregate::Null => AttributeAggregateType::Null,
        }
    }

    pub fn mean_number(&self) -> Option<&MeanAggregator> {
        match self {
            AttributeAggregate::MeanNumber(a) => Some(a),
            _ => None,
        }
    }

    pub fn string_sample(&self) -> Option<&StringSampler> {
        match self {
            AttributeAggregate::StringSample(a) => Some(a),
            _ => None,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, AttributeAggregate::Null)
    }
}

impl AttributeAggregator for MeanAggregator {
    fn merge(&mut self, other: &Self) -> Result<()> {
        self.mean = weighted_mean(self.mean, self.n, other.mean, other.n);
        self.n += other.n;

        Ok(())
    }
}

impl StringSampler {
    fn from_value(key: SampleKey, text: Box<str>) -> Self {
        Self {
            samples: vec![SampledText { key, text }],
        }
    }

    pub fn texts(&self) -> Vec<&str> {
        self.samples
            .iter()
            .map(|sample| sample.text.as_ref())
            .collect()
    }

    /// Adds a value if its priority is low enough. Creates the text only if it is needed.
    fn add_with(&mut self, key: SampleKey, text: impl FnOnce() -> Box<str>) {
        let is_full = self.samples.len() >= MAX_STRINGS_IN_SAMPLE;
        if is_full
            && self
                .samples
                .last()
                .is_some_and(|last| last.key.priority <= key.priority)
        {
            return;
        }

        let same_text = self
            .samples
            .iter()
            .position(|sample| sample.key.value_hash == key.value_hash);

        let text = match same_text {
            Some(index) if self.samples[index].key.priority <= key.priority => return,
            Some(index) => self.samples.remove(index).text,
            None => text(),
        };

        let index = self
            .samples
            .partition_point(|sample| sample.key.priority < key.priority);
        self.samples.insert(index, SampledText { key, text });
        self.samples.truncate(MAX_STRINGS_IN_SAMPLE);
    }
}

impl AttributeAggregator for StringSampler {
    fn merge(&mut self, other: &Self) -> Result<()> {
        for sample in &other.samples {
            self.add_with(sample.key, || sample.text.clone());
        }

        Ok(())
    }
}

/// A column of a chunk and how it is aggregated
pub struct AttributeColumn<'c> {
    /// `None` if the chunk does not have the column
    pub data: Option<FeatureDataRef<'c>>,
    pub aggregate_type: AttributeAggregateType,
}

impl AttributeColumn<'_> {
    fn value(&self, row: usize) -> AttributeValue<'_> {
        let Some(data) = &self.data else {
            return AttributeValue::Null;
        };

        match (data, self.aggregate_type) {
            (FeatureDataRef::Category(data), AttributeAggregateType::MeanNumber)
                if data.is_valid(row) =>
            {
                AttributeValue::Number(f64::from(data.as_ref()[row]))
            }
            (FeatureDataRef::Float(data), AttributeAggregateType::MeanNumber)
                if data.is_valid(row) =>
            {
                AttributeValue::Number(data.as_ref()[row])
            }
            (FeatureDataRef::Int(data), AttributeAggregateType::MeanNumber)
                if data.is_valid(row) =>
            {
                AttributeValue::Number(data.as_ref()[row] as f64)
            }
            (FeatureDataRef::Text(data), AttributeAggregateType::StringSample) => data
                .text_at(row)
                .ok()
                .flatten()
                .map_or(AttributeValue::Null, AttributeValue::Text),
            (FeatureDataRef::DateTime(data), AttributeAggregateType::StringSample)
                if data.is_valid(row) =>
            {
                AttributeValue::DateTime(data.as_ref()[row])
            }
            _ => AttributeValue::Null,
        }
    }
}

/// A single value that is borrowed from its column
enum AttributeValue<'v> {
    Number(f64),
    Text(&'v str),
    DateTime(TimeInstance),
    Null,
}

impl AttributeValue<'_> {
    fn into_aggregate(self, coordinate: FiniteCoordinate2D) -> AttributeAggregate {
        match self {
            Self::Number(value) => {
                AttributeAggregate::MeanNumber(MeanAggregator::from_value(value))
            }
            Self::Text(value) => AttributeAggregate::StringSample(StringSampler::from_value(
                SampleKey::for_text(value, coordinate),
                value.into(),
            )),
            Self::DateTime(value) => AttributeAggregate::StringSample(StringSampler::from_value(
                SampleKey::for_time(value, coordinate),
                value.to_string().into(),
            )),
            Self::Null => AttributeAggregate::Null,
        }
    }

    /// Has the same result as merging [`Self::into_aggregate`], but avoids to allocate it.
    fn merge_into(self, coordinate: FiniteCoordinate2D, aggregate: &mut AttributeAggregate) {
        match (aggregate, self) {
            (AttributeAggregate::StringSample(sampler), Self::Text(value)) => {
                sampler.add_with(SampleKey::for_text(value, coordinate), || value.into());
            }
            (AttributeAggregate::StringSample(sampler), Self::DateTime(value)) => {
                sampler.add_with(SampleKey::for_time(value, coordinate), || {
                    value.to_string().into()
                });
            }
            // numbers do not allocate, and the other cases are rare
            (aggregate, value) => aggregate.merge(&value.into_aggregate(coordinate)),
        }
    }
}

/// The attributes of a single point, i.e., one row of the columns of its chunk
#[derive(Clone, Copy, Default)]
pub struct PointAttributes<'c> {
    pub columns: &'c [AttributeColumn<'c>],
    pub row: usize,
}

impl PointAttributes<'_> {
    pub fn to_aggregates(self, coordinate: FiniteCoordinate2D) -> Vec<AttributeAggregate> {
        self.columns
            .iter()
            .map(|column| column.value(self.row).into_aggregate(coordinate))
            .collect()
    }

    pub fn merge_into(self, coordinate: FiniteCoordinate2D, aggregates: &mut [AttributeAggregate]) {
        debug_assert_eq!(self.columns.len(), aggregates.len());

        for (column, aggregate) in self.columns.iter().zip(aggregates) {
            column.value(self.row).merge_into(coordinate, aggregate);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use geoengine_datatypes::{
        collections::{DataCollection, FeatureCollectionInfos},
        primitives::{CacheHint, FeatureData, TimeInterval},
    };

    #[test]
    #[allow(clippy::float_cmp)]
    fn test_mean() {
        let mut mean = MeanAggregator::from_value(4.);
        mean.merge(&MeanAggregator::from_value(2.)).unwrap();

        assert_eq!(mean.mean, 3.);

        mean.merge(&MeanAggregator::from_value(3.)).unwrap();

        assert_eq!(mean.mean, 3.);

        mean.merge(&MeanAggregator::from_value(7.)).unwrap();

        assert_eq!(mean.mean, 4.);

        let mut mean_a = MeanAggregator::from_value(4.);
        let mut mean_b = MeanAggregator::from_value(8.);
        for _ in 0..10 {
            mean_a.merge(&MeanAggregator::from_value(4.)).unwrap();
            mean_b.merge(&MeanAggregator::from_value(8.)).unwrap();
        }
        mean_a.merge(&mean_b).unwrap();

        assert_eq!(mean_a.mean, 6.);
    }

    fn sample_of(text: &str, x: f64) -> StringSampler {
        StringSampler::from_value(
            SampleKey::for_text(text, FiniteCoordinate2D::new_unchecked(x, 0.)),
            text.into(),
        )
    }

    fn merge_all(samples: impl IntoIterator<Item = StringSampler>) -> StringSampler {
        samples
            .into_iter()
            .reduce(|mut merged, sample| {
                merged.merge(&sample).unwrap();
                merged
            })
            .unwrap()
    }

    #[test]
    fn it_samples_independently_of_the_merge_order() {
        let samples: Vec<StringSampler> = (0..100)
            .map(|i| sample_of(&format!("text {}", i % 20), f64::from(i)))
            .collect();

        let expected = merge_all(samples.clone());
        assert_eq!(expected.texts().len(), MAX_STRINGS_IN_SAMPLE);

        assert_eq!(merge_all(samples.iter().rev().cloned()), expected);
        assert_eq!(
            merge_all(samples.chunks(7).map(|chunk| merge_all(chunk.to_vec()))),
            expected
        );
    }

    #[test]
    fn it_samples_each_text_once() {
        let sample = merge_all((0..100).map(|i| {
            let text = if i % 10 == 0 { "rare" } else { "frequent" };
            sample_of(text, f64::from(i))
        }));

        let mut texts = sample.texts();
        texts.sort_unstable();
        assert_eq!(texts, ["frequent", "rare"]);
    }

    #[test]
    fn it_samples_all_points_with_the_same_probability() {
        const NUMBER_OF_TEXTS: usize = 10;
        const NUMBER_OF_SAMPLES: usize = 10_000;

        let mut counts = [0_usize; NUMBER_OF_TEXTS];
        for location in 0..NUMBER_OF_SAMPLES {
            let sample = merge_all(
                (0..NUMBER_OF_TEXTS).map(|text| sample_of(&text.to_string(), location as f64)),
            );
            for text in sample.texts() {
                counts[text.parse::<usize>().unwrap()] += 1;
            }
        }

        // 3 of 10 texts are part of each sample, the standard deviation is about 46
        let expected = NUMBER_OF_SAMPLES * MAX_STRINGS_IN_SAMPLE / NUMBER_OF_TEXTS;
        assert!(
            counts.iter().all(|count| count.abs_diff(expected) < 250),
            "{counts:?}"
        );
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn test_attribute_aggregate_mean() {
        let mut mean = AttributeAggregate::MeanNumber(MeanAggregator::from_value(1.));
        mean.merge(&AttributeAggregate::MeanNumber(MeanAggregator::from_value(
            3.,
        )));

        assert_eq!(mean.mean_number().unwrap().mean, 2.);

        mean.merge(&AttributeAggregate::Null);

        assert_eq!(mean.mean_number().unwrap().mean, 2.);
    }

    #[test]
    fn test_attribute_aggregate_strings() {
        let mut strings = AttributeAggregate::StringSample(sample_of("foo", 0.));
        strings.merge(&AttributeAggregate::StringSample(sample_of("bar", 1.)));

        let mut texts = strings.string_sample().unwrap().texts();
        texts.sort_unstable();
        assert_eq!(texts, ["bar", "foo"]);

        let before = strings.clone();
        strings.merge(&AttributeAggregate::Null);
        assert_eq!(strings, before);
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn test_attribute_aggregate_nulls() {
        let mut mean = AttributeAggregate::Null;
        mean.merge(&AttributeAggregate::MeanNumber(MeanAggregator::from_value(
            42.,
        )));

        assert_eq!(mean.mean_number().unwrap().mean, 42.);

        mean.merge(&AttributeAggregate::StringSample(sample_of("foo", 0.)));

        assert!(mean.is_null());
    }

    #[test]
    fn it_merges_values_like_aggregates() {
        let numbers =
            FeatureData::NullableFloat(vec![None, Some(1.), Some(3.), None, Some(5.), Some(7.)]);
        let texts = FeatureData::NullableText(
            [Some("a"), None, Some(""), Some("b"), Some("c"), Some("d")]
                .map(|text| text.map(ToString::to_string))
                .to_vec(),
        );
        let times = FeatureData::DateTime(
            (0..6)
                .map(TimeInstance::from_millis_unchecked)
                .collect::<Vec<_>>(),
        );
        let collection = DataCollection::from_data(
            vec![],
            vec![TimeInterval::default(); 6],
            [("numbers", numbers), ("texts", texts), ("times", times)]
                .map(|(name, data)| (name.to_string(), data))
                .into(),
            CacheHint::max_duration(),
        )
        .unwrap();

        let columns = [
            ("numbers", AttributeAggregateType::MeanNumber),
            ("texts", AttributeAggregateType::StringSample),
            ("times", AttributeAggregateType::StringSample),
            ("texts", AttributeAggregateType::MeanNumber), // does not fit together
            ("missing", AttributeAggregateType::MeanNumber),
        ]
        .map(|(name, aggregate_type)| AttributeColumn {
            data: collection.data(name).ok(),
            aggregate_type,
        });
        let point = |row| PointAttributes {
            columns: &columns,
            row,
        };

        let coordinate = |row: usize| FiniteCoordinate2D::new_unchecked(row as f64, 0.);

        let mut merged_values = point(0).to_aggregates(coordinate(0));
        let mut merged_aggregates = point(0).to_aggregates(coordinate(0));
        for row in 1..6 {
            point(row).merge_into(coordinate(row), &mut merged_values);

            for (aggregate, other) in merged_aggregates
                .iter_mut()
                .zip(point(row).to_aggregates(coordinate(row)))
            {
                aggregate.merge(&other);
            }
        }

        assert_eq!(merged_values, merged_aggregates);
        assert_eq!(
            merged_values[0].mean_number(),
            Some(&MeanAggregator { mean: 4., n: 4 })
        );
        assert_eq!(merged_values[1].string_sample().unwrap().texts().len(), 3);
        assert_eq!(merged_values[2].string_sample().unwrap().texts().len(), 3);
        assert!(merged_values[3].is_null());
        assert!(merged_values[4].is_null());
    }
}
