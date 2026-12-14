use super::listing::LayerCollectionId;
use crate::config::{LayerService, get_config_element};
use crate::processing_graphs::bind::{
    BindError, Binding, InvalidParameterDeclarationSnafu, UndeclaredParameterSnafu, bind,
};
use crate::processing_graphs::processing_graph::ProcessingGraph;
use crate::projects::Symbology;
use geoengine_datatypes::dataset::{DataProviderId, LayerId, NamedData};
use geoengine_macros::type_tag;
use serde::{Deserialize, Serialize};
use snafu::OptionExt;
use std::borrow::Cow;
use std::collections::HashMap;
use utoipa::openapi::ArrayBuilder;
use utoipa::{IntoParams, PartialSchema, ToSchema};
use validator::{Validate, ValidationError};

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProviderLayerId {
    #[schema(value_type = crate::api::model::datatypes::DataProviderId)]
    pub provider_id: DataProviderId,
    #[schema(value_type = crate::api::model::datatypes::LayerId)]
    pub layer_id: LayerId,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProviderLayerCollectionId {
    #[schema(value_type = crate::api::model::datatypes::DataProviderId)]
    pub provider_id: DataProviderId,
    pub collection_id: LayerCollectionId,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct Layer {
    pub id: ProviderLayerId,
    pub name: String,
    pub description: String,
    #[serde(rename = "processingGraph", alias = "workflow")]
    pub processing_graph: ProcessingGraph,
    pub symbology: Option<Symbology>,
    /// properties, for instance, to be rendered in the UI
    #[serde(default)]
    pub properties: Vec<Property>,
    /// metadata used for loading the data
    #[serde(default)]
    pub metadata: HashMap<String, String>,
}

/// The prefix of the metadata keys with which a layer declares a parameter, e.g.,
/// `bind.maxCloudCover` for the parameter `maxCloudCover`.
///
/// The value is a JSON array of the names of the data whose sources take the parameter's value,
/// e.g., ``["_:<provider id>:`dataset/epsg32632_u16_10`"]``.
pub const PARAMETER_DECLARATION_PREFIX: &str = "bind.";

impl Layer {
    /// The data of the sources that take the value of the parameter `name`, as declared by the
    /// metadata entry `bind.{name}` (see [`PARAMETER_DECLARATION_PREFIX`]).
    ///
    /// # Errors
    ///
    /// If the layer does not declare the parameter, or its declaration is not a non-empty JSON
    /// array of data names.
    pub fn parameter_declaration(&self, name: &str) -> Result<Vec<NamedData>, BindError> {
        let key = format!("{PARAMETER_DECLARATION_PREFIX}{name}");
        let declaration = self
            .metadata
            .get(&key)
            .context(UndeclaredParameterSnafu { name })?;

        let data: Vec<NamedData> = serde_json::from_str(declaration).map_err(|error| {
            BindError::InvalidParameterDeclaration {
                key: key.clone(),
                reason: error.to_string(),
            }
        })?;

        snafu::ensure!(
            !data.is_empty(),
            InvalidParameterDeclarationSnafu {
                key,
                reason: "it names no data",
            }
        );

        Ok(data)
    }

    /// The layer with the values of `parameters` (name and value) bound into its processing graph,
    /// see [`bind`]. Every parameter must be declared by the layer
    /// (see [`Self::parameter_declaration`]).
    ///
    /// Without parameters, the layer is returned unchanged.
    ///
    /// # Errors
    ///
    /// If a parameter is not declared, its declaration or value is invalid, or the declaration
    /// names data that is not in the graph.
    pub fn bind_parameters(
        mut self,
        parameters: &[(&str, serde_json::Value)],
    ) -> Result<Self, BindError> {
        if parameters.is_empty() {
            return Ok(self);
        }

        let bindings = parameters
            .iter()
            .map(|(name, value)| {
                Ok(Binding {
                    name: (*name).to_string(),
                    value: value.clone(),
                    data: self.parameter_declaration(name)?,
                })
            })
            .collect::<Result<Vec<_>, BindError>>()?;

        self.processing_graph = bind(self.processing_graph, &bindings)?;

        Ok(self)
    }
}

#[type_tag(value = "layer")]
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq, ToSchema)]
pub struct LayerListing {
    pub id: ProviderLayerId,
    pub name: String,
    pub description: String,
    /// properties, for instance, to be rendered in the UI
    #[serde(default)]
    pub properties: Vec<Property>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
// TODO: validate user input
pub struct AddLayer {
    // #[schema(example = "Example Layer")]
    pub name: String,
    // #[schema(example = "Example layer description")]
    pub description: String,
    #[serde(rename = "processingGraph", alias = "workflow")]
    pub processing_graph: ProcessingGraph,
    pub symbology: Option<Symbology>,
    /// properties, for instance, to be rendered in the UI
    #[serde(default)]
    pub properties: Vec<Property>,
    /// metadata used for loading the data
    #[serde(default)]
    pub metadata: HashMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Validate)]
pub struct UpdateLayer {
    // #[schema(example = "Example Layer")]
    #[validate(length(min = 1))]
    pub name: String,
    // #[schema(example = "Example layer description")]
    pub description: String,
    #[serde(rename = "processingGraph", alias = "workflow")]
    pub processing_graph: ProcessingGraph,
    #[serde(default)]
    pub symbology: Option<Symbology>,
    /// properties, for instance, to be rendered in the UI
    #[serde(default)]
    pub properties: Vec<Property>,
    /// metadata used for loading the data
    #[serde(default)]
    pub metadata: HashMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct LayerDefinition {
    pub id: LayerId,
    pub name: String,
    pub description: String,
    #[serde(rename = "processingGraph", alias = "workflow")]
    pub processing_graph: ProcessingGraph,
    pub symbology: Option<Symbology>,
    /// properties, for instance, to be rendered in the UI
    #[serde(default)]
    pub properties: Vec<Property>,
    /// metadata used for loading the data
    #[serde(default)]
    pub metadata: HashMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LayerCollection {
    pub id: ProviderLayerCollectionId,
    pub name: String,
    pub description: String,
    pub items: Vec<CollectionItem>,
    /// a common label for the collection's entries, if there is any
    // TODO: separate labels for collections and layers?
    pub entry_label: Option<String>,
    pub properties: Vec<Property>,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct Property((String, String));

impl From<(String, String)> for Property {
    fn from(v: (String, String)) -> Self {
        Self(v)
    }
}

impl From<[String; 2]> for Property {
    fn from(v: [String; 2]) -> Self {
        let [v1, v2] = v;
        Self((v1, v2))
    }
}

impl From<Property> for [String; 2] {
    fn from(v: Property) -> Self {
        let (k, v) = v.0;
        [k, v]
    }
}

impl From<&Property> for [String; 2] {
    fn from(v: &Property) -> Self {
        let (ref k, ref v) = v.0;
        [k.clone(), v.clone()]
    }
}

// manual implementation because utoipa doesn't support tuples for now
impl ToSchema for Property {}

impl PartialSchema for Property {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::schema::{ObjectBuilder, SchemaType, Type};
        ArrayBuilder::new()
            .items(ObjectBuilder::new().schema_type(SchemaType::Type(Type::String)))
            .min_items(Some(2))
            .max_items(Some(2))
            .into()
    }
}

mod psql {
    use super::*;
    use postgres_types::{FromSql, ToSql};

    #[derive(Debug, FromSql)]
    #[postgres(name = "PropertyType")]
    pub struct PropertyPsql {
        key: String,
        value: String,
    }

    #[derive(Debug, ToSql)]
    #[postgres(name = "PropertyType")]
    pub struct PropertyRefPsql<'s> {
        key: &'s str,
        value: &'s str,
    }

    impl From<Property> for PropertyPsql {
        fn from(v: Property) -> Self {
            let (key, value) = v.0;
            Self { key, value }
        }
    }

    impl From<PropertyPsql> for Property {
        fn from(v: PropertyPsql) -> Self {
            Self((v.key, v.value))
        }
    }

    impl<'s> From<&'s Property> for PropertyRefPsql<'s> {
        fn from(v: &'s Property) -> Self {
            let (ref key, ref value) = v.0;
            Self { key, value }
        }
    }

    impl<'a> postgres_types::FromSql<'a> for Property {
        fn from_sql(
            ty: &postgres_types::Type,
            raw: &'a [u8],
        ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
            <PropertyPsql as postgres_types::FromSql>::from_sql(ty, raw).map(Into::into)
        }

        fn accepts(ty: &postgres_types::Type) -> bool {
            <PropertyPsql as postgres_types::FromSql>::accepts(ty)
        }
    }

    impl postgres_types::ToSql for Property {
        fn to_sql(
            &self,
            ty: &postgres_types::Type,
            out: &mut bytes::BytesMut,
        ) -> std::result::Result<postgres_types::IsNull, Box<dyn snafu::Error + Sync + Send>>
        where
            Self: Sized,
        {
            let t: PropertyRefPsql = self.into();
            t.to_sql(ty, out)
        }

        fn accepts(ty: &postgres_types::Type) -> bool
        where
            Self: Sized,
        {
            <PropertyRefPsql as postgres_types::ToSql>::accepts(ty)
        }

        fn encode_format(&self, ty: &postgres_types::Type) -> postgres_types::Format {
            let t: PropertyRefPsql = self.into();
            t.encode_format(ty)
        }

        postgres_types::to_sql_checked!();
    }
}

#[type_tag(value = "collection")]
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LayerCollectionListing {
    pub id: ProviderLayerCollectionId,
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub properties: Vec<Property>,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase", untagged)]
#[schema(discriminator = "type")]
pub enum CollectionItem {
    Collection(LayerCollectionListing),
    Layer(LayerListing),
}

impl CollectionItem {
    pub fn name(&self) -> &str {
        match self {
            CollectionItem::Collection(c) => &c.name,
            CollectionItem::Layer(l) => &l.name,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, ToSchema)]
// TODO: validate user input
pub struct AddLayerCollection {
    #[schema(example = "Example Collection")]
    pub name: String,
    #[schema(example = "A description for an example collection")]
    pub description: String,
    #[serde(default)]
    pub properties: Vec<Property>,
}

#[derive(Debug, Serialize, Deserialize, Clone, ToSchema, Validate)]
#[serde(rename_all = "camelCase")]
pub struct UpdateLayerCollection {
    #[schema(example = "Example Collection")]
    #[validate(length(min = 1))]
    pub name: String,
    #[schema(example = "A description for an example collection")]
    pub description: String,
    #[serde(default)]
    pub properties: Vec<Property>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, IntoParams, Validate)]
#[into_params(parameter_in = Query)]
// TODO: validate user input
pub struct LayerCollectionListOptions {
    #[param(example = 0)]
    pub offset: u32,
    #[param(example = 20)]
    #[validate(custom(function = "validate_list_limit"))]
    pub limit: u32,
}

fn validate_list_limit(value: u32) -> Result<(), ValidationError> {
    let limit = get_config_element::<LayerService>()
        .expect("should exist because it is defined in the default config")
        .list_limit;
    if value <= limit {
        return Ok(());
    }

    let mut err = ValidationError::new("limit (too large)");
    err.add_param::<u32>(Cow::Borrowed("max limit"), &limit);
    Err(err)
}

impl Default for LayerCollectionListOptions {
    fn default() -> Self {
        Self {
            offset: 0,
            limit: 20,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct LayerCollectionDefinition {
    pub id: LayerCollectionId,
    pub name: String,
    pub description: String,
    pub collections: Vec<LayerCollectionId>,
    pub layers: Vec<LayerId>,
    #[serde(default)]
    pub properties: Vec<Property>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_reads_layer_definitions_with_the_former_workflow_key() {
        let processing_graph = serde_json::json!({
            "type": "Vector",
            "operator": {
                "type": "MockPointSource",
                "params": { "points": [{ "x": 1.0, "y": 2.0 }] }
            }
        });
        let definition = |key: &str| {
            serde_json::json!({
                "id": "9ee3619e-d0f9-4ced-9c44-3d407c3aed69",
                "name": "Layer",
                "description": "",
                key: processing_graph,
                "symbology": null
            })
        };

        let current: LayerDefinition =
            serde_json::from_value(definition("processingGraph")).unwrap();
        let former: LayerDefinition = serde_json::from_value(definition("workflow")).unwrap();

        assert_eq!(current.processing_graph, former.processing_graph);

        let serialized = serde_json::to_value(&current).unwrap();
        assert!(serialized.get("processingGraph").is_some());
        assert!(serialized.get("workflow").is_none());
    }
}
