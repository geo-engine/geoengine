use crate::engine::{OperatorData, OperatorInput, TypedRasterOperator, TypedVectorOperator};
use geoengine_datatypes::dataset::NamedData;
use serde::{Deserialize, Serialize};

/// It is either a set of `RasterOperator` or a single `VectorOperator`
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MultiRasterOrVectorOperator {
    Raster(Vec<TypedRasterOperator>),
    Vector(TypedVectorOperator),
}

impl MultiRasterOrVectorOperator {
    pub fn is_raster(&self) -> bool {
        match self {
            Self::Raster(_) => true,
            Self::Vector(_) => false,
        }
    }

    pub fn is_vector(&self) -> bool {
        match self {
            Self::Raster(_) => false,
            Self::Vector(_) => true,
        }
    }
}

impl From<TypedRasterOperator> for MultiRasterOrVectorOperator {
    fn from(operator: TypedRasterOperator) -> Self {
        Self::Raster(vec![operator])
    }
}

impl From<Vec<TypedRasterOperator>> for MultiRasterOrVectorOperator {
    fn from(operators: Vec<TypedRasterOperator>) -> Self {
        Self::Raster(operators)
    }
}

impl From<TypedVectorOperator> for MultiRasterOrVectorOperator {
    fn from(operator: TypedVectorOperator) -> Self {
        Self::Vector(operator)
    }
}

impl OperatorData for MultiRasterOrVectorOperator {
    fn data_names_collect(&self, data_names: &mut Vec<NamedData>) {
        match self {
            Self::Raster(rs) => {
                for r in rs {
                    r.data_names_collect(data_names);
                }
            }
            Self::Vector(v) => v.data_names_collect(data_names),
        }
    }

    /// The vector at the index `0`, or the rasters from the index `1` on, as
    /// [`MultipleRasterOrSingleVectorSource`](crate::engine::MultipleRasterOrSingleVectorSource)
    /// initializes them.
    fn operator_inputs(&self) -> Vec<OperatorInput> {
        match self {
            Self::Raster(rs) => {
                OperatorInput::numbered(rs.iter().map(TypedRasterOperator::type_name), 1)
            }
            Self::Vector(v) => vec![OperatorInput::new(v.type_name(), 0)],
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::RasterOperator;
    use crate::source::{GdalSource, GdalSourceParameters};
    use geoengine_datatypes::dataset::NamedData;

    use super::*;

    #[test]
    fn it_serializes() {
        let operator = MultiRasterOrVectorOperator::Raster(vec![
            GdalSource {
                params: GdalSourceParameters::new(NamedData::with_namespaced_name("foo", "bar")),
            }
            .typed(),
        ]);

        assert_eq!(
            serde_json::to_value(&operator).unwrap(),
            serde_json::json!([{
                "type": "GdalSource",
                "params": {
                    "data": "foo:bar",
                }
            }])
        );
    }

    #[test]
    fn it_deserializes_raster_ops() {
        let processing_graph = serde_json::json!([{
            "type": "GdalSource",
            "params": {
                "data": "foo:bar"
            }
        }])
        .to_string();

        let raster_or_vector_operator: MultiRasterOrVectorOperator =
            serde_json::from_str(&processing_graph).unwrap();

        assert!(raster_or_vector_operator.is_raster());
        assert!(!raster_or_vector_operator.is_vector());
    }

    #[test]
    fn it_deserializes_vector_ops() {
        let processing_graph = serde_json::json!({
            "type": "OgrSource",
            "params": {
                "data": "foo:bar",
                "attribute_projection": null,
            }
        })
        .to_string();

        let raster_or_vector_operator: MultiRasterOrVectorOperator =
            serde_json::from_str(&processing_graph).unwrap();

        assert!(raster_or_vector_operator.is_vector());
        assert!(!raster_or_vector_operator.is_raster());
    }
}
