use super::error;
use crate::{
    api::model::processing_graphs::{ProcessingGraphParameter, parameters_to_api},
    api::{
        handlers::{
            ogc::{OgcApiResult, error::OgcApiError},
            processing_graphs::processing_graph_metadata,
        },
        model::datatypes::{DataProviderId, LayerId},
    },
    contexts::{ApplicationContext, SessionContext},
    layers::layer::Layer,
    processing_graphs::{
        bind::{Bindings, resolve_layer_graph},
        processing_graph::{ProcessingGraph, ProcessingGraphId},
        registry::ProcessingGraphRegistry,
    },
};
use geoengine_datatypes::{
    error::BoxedResultExt,
    primitives::{AxisAlignedRectangle, SpatialPartition2D},
    spatial_reference::{SpatialReferenceAuthority, SpatialReferenceOption},
};
use geoengine_operators::engine::{
    ExecutionContext, InitializedRasterOperator, ProcessingGraphOperatorPath,
    RasterResultDescriptor, TypedResultDescriptor,
};
use ogcapi_types::common::{Authority, Bbox as OgcBbox, Crs, Datetime as OgcDatetime, Link};
use serde::{Deserialize, de::Error as _};
use snafu::{OptionExt, ResultExt};
use std::{
    num::{NonZeroU16, NonZeroU64},
    str::FromStr,
};
use url::Url;

pub type LinkCreator = dyn Fn(&str, &'static str, &'static str) -> OgcApiResult<Link>;

pub fn link_creator(
    data_connector_id: DataProviderId,
    layer_id: LayerId,
) -> impl Fn(&str, &'static str, &'static str) -> OgcApiResult<Link> {
    move |path: &str, rel: &'static str, mediatype: &'static str| -> OgcApiResult<Link> {
        let base_url = ogc_base_url(data_connector_id, &layer_id)?;

        let href = base_url.join(path).map_err(crate::error::Error::from)?;

        Ok(Link::new(href.to_string(), rel).mediatype(mediatype))
    }
}

/// Like [`link_creator`], but every link repeats `bindings` as `param.*` query parameters,
/// so that a client that follows a link keeps them.
pub fn link_creator_with_bindings(
    data_connector_id: DataProviderId,
    layer_id: LayerId,
    bindings: Bindings,
) -> impl Fn(&str, &'static str, &'static str) -> OgcApiResult<Link> {
    let create_link = link_creator(data_connector_id, layer_id);
    move |path: &str, rel: &'static str, mediatype: &'static str| -> OgcApiResult<Link> {
        create_link(path, rel, mediatype).map(|link| with_bindings(link, &bindings))
    }
}

fn ogc_base_url(data_connector_id: DataProviderId, layer_id: &LayerId) -> OgcApiResult<Url> {
    let web_config = crate::config::get_config_element::<crate::config::Web>()?;
    let base = web_config.api_url()?;

    Ok(base
        .join(&format!("ogc/{data_connector_id}/{layer_id}/"))
        .map_err(crate::error::Error::from)?)
}

pub fn parse_datetime_option<'de, D>(deserializer: D) -> Result<Option<OgcDatetime>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(s) = Option::<String>::deserialize(deserializer)? else {
        return Ok(None);
    };

    OgcDatetime::from_str(&s)
        .map(Some)
        .map_err(D::Error::custom)
}

pub fn parse_bbox_option<'de, D>(deserializer: D) -> Result<Option<OgcBbox>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(s) = Option::<String>::deserialize(deserializer)? else {
        return Ok(None);
    };

    OgcBbox::from_str(&s).map(Some).map_err(D::Error::custom)
}

pub async fn raster_processing_graph_metadata<C: SessionContext>(
    processing_graph: ProcessingGraph,
    execution_context: C::ExecutionContext,
) -> OgcApiResult<RasterResultDescriptor> {
    let result_descriptor =
        processing_graph_metadata::<C>(processing_graph, execution_context).await?;
    match result_descriptor.into() {
        TypedResultDescriptor::Raster(descriptor) => Ok(descriptor),
        TypedResultDescriptor::Vector(_) => Err(OgcApiError::ExpectedRaster {
            found: "vector".to_string(),
        })?,
        TypedResultDescriptor::Plot(_) => Err(OgcApiError::ExpectedRaster {
            found: "plot".to_string(),
        })?,
    }
}

pub fn crs_from_spatial_reference_option(
    spatial_reference_option: SpatialReferenceOption,
) -> OgcApiResult<Crs> {
    let spatial_reference = spatial_reference_option
        .as_option()
        .context(error::MissingSpatialReference)?;

    let authority = match spatial_reference.authority() {
        SpatialReferenceAuthority::Epsg => Authority::EPSG,
        SpatialReferenceAuthority::SrOrg
        | SpatialReferenceAuthority::Iau2000
        | SpatialReferenceAuthority::Esri => {
            return Err(OgcApiError::UnsupportedSpatialReferenceAuthority {
                from: (*spatial_reference.authority()).into(),
            });
        }
    };

    Ok(Crs::new(
        authority,
        0, // it is generally 0 by default, e.g., <https://www.opengis.net/def/crs/EPSG/0/4326>
        spatial_reference.code(),
    ))
}

pub fn to_ogc_bbox(spatial_bounds: SpatialPartition2D) -> OgcBbox {
    let lower_left = spatial_bounds.lower_left();
    let upper_right = spatial_bounds.upper_right();

    OgcBbox::Bbox2D([lower_left.x, lower_left.y, upper_right.x, upper_right.y])
}

pub async fn load_layer<C: ApplicationContext>(
    ctx: &C::SessionContext,
    data_connector_id: DataProviderId,
    layer_id: LayerId,
) -> OgcApiResult<Layer> {
    let data_connector_id = data_connector_id.into();
    let layer_id = layer_id.into();

    crate::layers::dispatch::load_layer(&ctx.db(), data_connector_id, &layer_id)
        .await
        .context(error::LayerNotFound {
            data_connector_id,
            layer_id,
        })
}

/// A layer whose processing graph is bound to the bindings of a request.
#[derive(Debug, Clone)]
pub struct BoundLayer {
    /// The layer with the bound graph, which has no parameters.
    pub layer: Layer,
    /// The stored graph of the layer, with its parameter declarations.
    pub stored_graph: ProcessingGraph,
    /// The bindings that were bound.
    pub bindings: Bindings,
    /// The effective id of the bound graph. It is computed and never stored.
    pub processing_graph_id: ProcessingGraphId,
    /// The id of the layer's stored graph, i.e. the hash of [`Self::stored_graph`].
    /// Reads and quota are reported under it, so that a client can match them to the layer.
    pub stored_processing_graph_id: ProcessingGraphId,
}

impl BoundLayer {
    /// The parameter declarations of the layer's graph in their API form.
    pub fn parameter_declarations(&self) -> OgcApiResult<Vec<ProcessingGraphParameter>> {
        parameters_to_api(&self.stored_graph.parameters).map_err(|source| OgcApiError::Internal {
            source: crate::error::Error::Api { source },
        })
    }

    /// Makes sure that [`Self::stored_processing_graph_id`], which queries report their quota
    /// and reads under, can be loaded from the processing graph registry.
    ///
    /// The stored graph is registered for every provider, also for the layer database and
    /// projects: the id is the hash of the graph as it is loaded now, which may differ from the id
    /// of its row if the serialization of a graph changed since it was stored.
    /// Only the stored graph is registered and never a bound one, so there is at most one row per
    /// layer graph, independent of the bindings. A graph that is known to be registered costs no
    /// database access, see [`crate::processing_graphs::RegisteredProcessingGraphs`].
    pub async fn register_stored_graph<C: SessionContext>(&self, ctx: &C) -> OgcApiResult<()> {
        let id = ctx
            .db()
            .register_processing_graph(self.stored_graph.clone())
            .await?;
        debug_assert_eq!(id, self.stored_processing_graph_id);
        Ok(())
    }
}

/// Loads a layer and binds its graph to `bindings`.
///
/// # Errors
/// Fails if the layer does not exist (404) or the bindings do not fit the declarations of its
/// graph (400).
pub async fn load_bound_layer<C: ApplicationContext>(
    ctx: &C::SessionContext,
    data_connector_id: DataProviderId,
    layer_id: LayerId,
    bindings: Bindings,
) -> OgcApiResult<BoundLayer> {
    let mut layer = load_layer::<C>(ctx, data_connector_id, layer_id).await?;
    let stored_graph = layer.processing_graph.clone();
    let resolved = resolve_layer_graph(layer.processing_graph, &bindings).await?;
    layer.processing_graph = resolved.graph;
    Ok(BoundLayer {
        layer,
        stored_graph,
        bindings,
        processing_graph_id: resolved.id,
        stored_processing_graph_id: resolved.stored_id,
    })
}

/// Appends the bindings as `param.*` query parameters to the `href` of `link`,
/// so that a client that follows the link keeps them.
pub fn with_bindings(mut link: Link, bindings: &Bindings) -> Link {
    if !bindings.is_empty() {
        let separator = if link.href.contains('?') { '&' } else { '?' };
        link.href = format!("{}{separator}{}", link.href, bindings.to_query_string());
    }
    link
}

/// Ensures that the layer exists in the given data connector. Returns an error if it does not exist.
pub async fn ensure_layer_exists<C: ApplicationContext>(
    app_ctx: &C,
    session: C::Session,
    data_connector_id: DataProviderId,
    layer_id: LayerId,
) -> OgcApiResult<()> {
    let ctx = app_ctx.session_context(session);
    let _layer = load_layer::<C>(&ctx, data_connector_id, layer_id).await?;

    Ok(())
}

pub async fn get_initialized_raster_operator<C: SessionContext>(
    layer: &Layer,
    execution_context: &C::ExecutionContext,
) -> OgcApiResult<Box<dyn InitializedRasterOperator>> {
    initialize_raster_graph(&layer.processing_graph, execution_context).await
}

/// Initializes the raster operator of `processing_graph`
pub async fn initialize_raster_graph(
    processing_graph: &ProcessingGraph,
    execution_context: &dyn ExecutionContext,
) -> OgcApiResult<Box<dyn InitializedRasterOperator>> {
    let operator = match &processing_graph.operator {
        geoengine_operators::engine::TypedOperator::Raster(operator) => operator.clone(),
        geoengine_operators::engine::TypedOperator::Vector(_) => {
            return Err(OgcApiError::ExpectedRaster {
                found: "vector".to_string(),
            });
        }
        geoengine_operators::engine::TypedOperator::Plot(_) => {
            return Err(OgcApiError::ExpectedRaster {
                found: "plot".to_string(),
            });
        }
    };

    operator
        .initialize(
            ProcessingGraphOperatorPath::initialize_root(),
            execution_context,
        )
        .await
        .boxed_context(error::InitializingProcessingGraph)
}

pub fn to_non_zero_u16(value: usize) -> NonZeroU16 {
    let value = u16::try_from(value).unwrap_or(u16::MAX);
    NonZeroU16::new(value.max(1)).unwrap_or(NonZeroU16::MIN)
}

pub fn to_non_zero_u64(value: usize) -> NonZeroU64 {
    NonZeroU64::try_from(value as u64).unwrap_or(NonZeroU64::MIN)
}

#[cfg(test)]
mod tests {
    use super::*;
    use geoengine_datatypes::{primitives::Coordinate2D, spatial_reference::SpatialReference};

    #[test]
    fn it_converts_values_to_non_zero_u64() {
        // Normal cases
        assert_eq!(to_non_zero_u64(1), 1u64.try_into().unwrap());
        assert_eq!(to_non_zero_u64(1024), 1024u64.try_into().unwrap());

        // Edge case: zero becomes 1
        let result = to_non_zero_u64(0);
        assert_eq!(result.get(), 1);

        // Large value
        assert_eq!(to_non_zero_u64(1_000_000), 1_000_000u64.try_into().unwrap());

        // Common grid dimensions
        assert_eq!(to_non_zero_u64(2048), 2048u64.try_into().unwrap());
    }

    #[test]
    fn it_converts_values_to_non_zero_u16() {
        // Normal cases
        assert_eq!(to_non_zero_u16(1), 1u16.try_into().unwrap());
        assert_eq!(to_non_zero_u16(512), 512u16.try_into().unwrap());
        assert_eq!(to_non_zero_u16(65535), 65535u16.try_into().unwrap());

        // Edge case: zero becomes 1
        assert_eq!(to_non_zero_u16(0), 1u16.try_into().unwrap());

        // Edge case: overflow wraps to u16::MAX
        let result = to_non_zero_u16(usize::MAX);
        assert!(result.get() > 0);

        // Common tile size
        assert_eq!(to_non_zero_u16(256), 256u16.try_into().unwrap());
    }

    #[test]
    fn it_converts_spatial_partition_to_ogc_bbox() {
        use geoengine_datatypes::primitives::SpatialPartition2D;

        // Normal case: positive coordinates
        // SpatialPartition2D stores coordinates and returns them via lower_left/upper_right
        let partition = SpatialPartition2D::new_unchecked(
            Coordinate2D::new(10.0, 40.0),
            Coordinate2D::new(30.0, 20.0),
        );
        let bbox = to_ogc_bbox(partition);
        // Verify the conversion maps lower_left and upper_right correctly
        let lower_left = partition.lower_left();
        let upper_right = partition.upper_right();
        assert_eq!(
            bbox,
            OgcBbox::Bbox2D([lower_left.x, lower_left.y, upper_right.x, upper_right.y])
        );

        // Verify global extent (covering full world in WGS84-like coordinates)
        let partition = SpatialPartition2D::new_unchecked(
            Coordinate2D::new(-180.0, 90.0),
            Coordinate2D::new(180.0, -90.0),
        );
        let bbox = to_ogc_bbox(partition);
        let lower_left = partition.lower_left();
        let upper_right = partition.upper_right();
        assert_eq!(
            bbox,
            OgcBbox::Bbox2D([lower_left.x, lower_left.y, upper_right.x, upper_right.y])
        );

        // Single point partition
        let partition = SpatialPartition2D::new_unchecked(
            Coordinate2D::new(5.0, 5.0),
            Coordinate2D::new(5.0, 5.0),
        );
        let bbox = to_ogc_bbox(partition);
        let lower_left = partition.lower_left();
        let upper_right = partition.upper_right();
        assert_eq!(
            bbox,
            OgcBbox::Bbox2D([lower_left.x, lower_left.y, upper_right.x, upper_right.y])
        );
    }

    #[test]
    fn it_converts_spatial_reference_option_to_crs() {
        // Valid EPSG spatial reference
        let srs = SpatialReference::epsg_4326();
        let srs_option = SpatialReferenceOption::SpatialReference(srs);
        let result = crs_from_spatial_reference_option(srs_option);
        assert!(result.is_ok());
        let crs = result.unwrap();
        assert_eq!(crs.authority, Authority::EPSG);
        assert_eq!(crs.code, "4326");

        // Missing spatial reference error
        let srs_option = SpatialReferenceOption::Unreferenced;
        let result = crs_from_spatial_reference_option(srs_option);
        assert!(matches!(result, Err(OgcApiError::MissingSpatialReference)));

        // Unsupported SrOrg authority
        let srs = SpatialReference::new(SpatialReferenceAuthority::SrOrg, 1234);
        let srs_option = SpatialReferenceOption::SpatialReference(srs);
        let result = crs_from_spatial_reference_option(srs_option);
        assert!(matches!(
            result,
            Err(OgcApiError::UnsupportedSpatialReferenceAuthority { .. })
        ));

        // Unsupported Iau2000 authority
        let srs = SpatialReference::new(SpatialReferenceAuthority::Iau2000, 5678);
        let srs_option = SpatialReferenceOption::SpatialReference(srs);
        let result = crs_from_spatial_reference_option(srs_option);
        assert!(matches!(
            result,
            Err(OgcApiError::UnsupportedSpatialReferenceAuthority { .. })
        ));
    }

    #[test]
    fn it_parses_datetime_and_bbox_options() {
        use serde_json::json;

        // Test parse_datetime_option with None
        #[derive(Deserialize)]
        struct DatetimeWrapper {
            #[serde(deserialize_with = "parse_datetime_option")]
            datetime: Option<OgcDatetime>,
        }

        let json = json!({ "datetime": null });
        let wrapper: DatetimeWrapper = serde_json::from_value(json).unwrap();
        assert!(wrapper.datetime.is_none());

        // Test with valid datetime string
        let json = json!({ "datetime": "2024-01-15T10:30:00Z" });
        let wrapper: DatetimeWrapper = serde_json::from_value(json).unwrap();
        assert!(wrapper.datetime.is_some());

        // Test parse_bbox_option with None
        #[allow(clippy::items_after_statements, reason = "Structural okay for test")]
        #[derive(Deserialize)]
        struct BboxWrapper {
            #[serde(deserialize_with = "parse_bbox_option")]
            bbox: Option<OgcBbox>,
        }

        let json = json!({ "bbox": null });
        let wrapper: BboxWrapper = serde_json::from_value(json).unwrap();
        assert!(wrapper.bbox.is_none());

        // Test with valid bbox string
        let json = json!({ "bbox": "-180,-90,180,90" });
        let wrapper: BboxWrapper = serde_json::from_value(json).unwrap();
        assert!(wrapper.bbox.is_some());
    }
}
