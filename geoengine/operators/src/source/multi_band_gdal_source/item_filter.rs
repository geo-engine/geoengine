use crate::error::Error;
use serde::{Deserialize, Serialize};
use std::hash::{Hash, Hasher};

/// A percentage from 0 to 100, which may have decimals. It is never NaN, so it is `Eq` and `Hash`
/// and can be part of operator parameters.
#[derive(Debug, Clone, Copy, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "f64", into = "f64")]
pub struct Percent(f64);

impl Percent {
    /// 100 %, which no value exceeds.
    pub const MAX: Self = Self(100.);

    /// The percentage `value`, or an error if it is NaN or not within 0 to 100.
    pub fn new(value: f64) -> Result<Self, Error> {
        if !(0. ..=100.).contains(&value) {
            return Err(Error::InvalidPercent { value });
        }
        // -0 and 0 are the same percentage, so they must be equal and hash the same
        Ok(Self(value + 0.))
    }

    pub fn value(self) -> f64 {
        self.0
    }
}

impl PartialEq for Percent {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

// never NaN and -0 is stored as 0, so the bits are a total equality
impl Eq for Percent {}

impl Hash for Percent {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.to_bits().hash(state);
    }
}

impl TryFrom<f64> for Percent {
    type Error = Error;

    fn try_from(value: f64) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Percent> for f64 {
    fn from(value: Percent) -> Self {
        value.0
    }
}

impl std::fmt::Display for Percent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Which items (e.g. STAC items, the granules of a dataset) a source reads. Only data whose meta
/// data can filter items accepts a filter; others fail when the source is initialized.
///
/// The default filters nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemFilter {
    /// The maximum cloud cover of an item in percent. Items above it and items without a cloud
    /// cover are not read. 100 filters nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cloud_cover: Option<Percent>,
}

impl ItemFilter {
    /// The maximum cloud cover that drops items, i.e. none for no limit and for 100, which is
    /// the same as no limit.
    pub fn effective_max_cloud_cover(&self) -> Option<Percent> {
        self.max_cloud_cover.filter(|max| *max < Percent::MAX)
    }

    /// Whether the filter drops any item at all.
    pub fn filters(&self) -> bool {
        self.effective_max_cloud_cover().is_some()
    }

    /// `filter` if it drops items, otherwise none, so that a filter that filters nothing (like
    /// 100 % or `{}`) is the same as no filter, also in the JSON and id of a graph.
    pub fn normalized(filter: Option<Self>) -> Option<Self> {
        filter.filter(Self::filters)
    }

    /// Whether `filter` filters nothing, for `skip_serializing_if`.
    #[allow(clippy::ref_option, reason = "the signature of `skip_serializing_if`")]
    pub(crate) fn is_noop(filter: &Option<Self>) -> bool {
        Self::normalized(*filter).is_none()
    }

    /// Deserializes an optional filter as [`Self::normalized`], for `deserialize_with`.
    pub(crate) fn deserialize_normalized<'de, D>(deserializer: D) -> Result<Option<Self>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Option::<Self>::deserialize(deserializer).map(Self::normalized)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_accepts_percentages_from_0_to_100() {
        assert_eq!(Percent::new(0.).unwrap().value(), 0.);
        assert_eq!(Percent::new(12.5).unwrap().value(), 12.5);
        assert_eq!(Percent::new(100.).unwrap(), Percent::MAX);
        assert_eq!(Percent::new(-0.).unwrap(), Percent::new(0.).unwrap());
    }

    #[test]
    fn it_rejects_nan_and_values_outside_0_to_100() {
        for value in [f64::NAN, -0.1, 100.1, f64::INFINITY, f64::NEG_INFINITY, -1.] {
            assert!(Percent::new(value).is_err(), "{value}");
        }
        assert!(serde_json::from_str::<Percent>("101").is_err());
        assert!(serde_json::from_str::<Percent>("-5").is_err());
        assert_eq!(
            serde_json::from_str::<Percent>("20.5").unwrap(),
            Percent::new(20.5).unwrap()
        );
    }

    #[test]
    fn it_treats_100_percent_as_no_filter() {
        assert!(!ItemFilter::default().filters());
        assert!(
            !ItemFilter {
                max_cloud_cover: Some(Percent::MAX)
            }
            .filters()
        );
        let filter = ItemFilter {
            max_cloud_cover: Some(Percent::new(20.).unwrap()),
        };
        assert_eq!(
            filter.effective_max_cloud_cover(),
            Some(Percent::new(20.).unwrap())
        );
    }

    #[test]
    fn it_normalizes_a_filter_that_filters_nothing_to_none() {
        assert_eq!(ItemFilter::normalized(None), None);
        assert_eq!(ItemFilter::normalized(Some(ItemFilter::default())), None);
        assert_eq!(
            ItemFilter::normalized(Some(ItemFilter {
                max_cloud_cover: Some(Percent::MAX)
            })),
            None
        );
        let filter = Some(ItemFilter {
            max_cloud_cover: Some(Percent::new(20.).unwrap()),
        });
        assert_eq!(ItemFilter::normalized(filter), filter);
    }

    #[test]
    fn it_serializes_the_item_filter_in_camel_case() {
        let filter = ItemFilter {
            max_cloud_cover: Some(Percent::new(20.).unwrap()),
        };
        assert_eq!(
            serde_json::to_value(filter).unwrap(),
            serde_json::json!({ "maxCloudCover": 20.0 })
        );
        assert_eq!(
            serde_json::to_value(ItemFilter::default()).unwrap(),
            serde_json::json!({})
        );
    }
}
