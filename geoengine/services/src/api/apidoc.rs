use crate::{
    api::{
        handlers::{
            datasets::VolumeFileLayersResponse,
            permissions::{PermissionListing, PermissionRequest, Resource},
            plots::WrappedPlotOutput,
            processing_graphs::{ProvenanceEntry, RasterStreamWebsocketResultType},
            spatial_references::{AxisOrder, SpatialReferenceSpecification},
            tasks::TaskResponse,
            upload::{UploadFileLayersResponse, UploadFilesResponse},
            users::{
                AddRole, ProcessingGraphReadStatus, Quota, UpdateQuota, UsageSummaryGranularity,
            },
            wfs::{CollectionType, GeoJson},
        },
        model::{
            datatypes::{
                AxisLabels, BoundingBox2D, Breakpoint, CacheTtlSeconds, ClassificationMeasurement,
                Colorizer, ContinuousMeasurement, Coordinate2D, DataId, DataProviderId, DatasetId,
                DateTimeParseFormat, ExternalDataId, FeatureDataType, GdalConfigOption,
                GeoTransform, GridBoundingBox2D, GridIdx2D, LayerId, LinearGradient,
                LogarithmicGradient, Measurement, MlModelName, MlTensorShape3D, MultiLineString,
                MultiPoint, MultiPolygon, NoGeometry, Palette, PlotOutputFormat, RasterColorizer,
                RasterDataType, RasterPropertiesEntryType, RasterPropertiesKey,
                RasterToDatasetQueryRectangle, RgbaColor, SpatialGridDefinition,
                SpatialPartition2D, StringPair, TimeGranularity, TimeInstance, TimeInterval,
                TimeStep, VectorDataType,
            },
            operators::{
                CsvHeader, FileNotFoundHandling, FormatSpecifics, GdalDatasetParameters,
                GdalLoadingInfoTemporalSlice, GdalMetaDataList, GdalMetaDataRegular,
                GdalMetaDataStatic, GdalMetadataMapping, GdalMetadataNetCdfCf,
                GdalSourceTimePlaceholder, MlModelMetadata, MockDatasetDataSourceLoadingInfo,
                MockMetaData, OgrMetaData, OgrSourceColumnSpec, OgrSourceDataset,
                OgrSourceDatasetTimeType, OgrSourceDurationSpec, OgrSourceErrorSpec,
                OgrSourceTimeFormat, PlotResultDescriptor, RasterBandDescriptor,
                RasterBandDescriptors, RasterResultDescriptor, SpatialGridDescriptor,
                SpatialGridDescriptorState, TimeReference, TypedGeometry, TypedResultDescriptor,
                UnixTimeStampType, VectorColumnInfo, VectorResultDescriptor,
            },
            processing_graphs::ProcessingGraphId,
            projects::{LayerUpdate, Project, ProjectLayer, ProjectLayerUpdate, UpdateProject},
            quota::ComputationQuota,
            responses::{
                BadRequestQueryResponse, FailedOperator, GeoTiffResponse, IdResponse,
                OperatorAncestor, PayloadTooLargeResponse, PngResponse, ProblemDetails,
                UnauthorizedAdminResponse, UnauthorizedUserResponse,
                UnsupportedMediaTypeForJsonResponse, ZipResponse, datasets::DatasetNameResponse,
                ml_models::MlModelNameResponse,
            },
            services::{
                AddDataset, AddLayer, CopernicusDataspaceDataProviderDefinition, CreateDataset,
                DataPath, DatabaseConnectionConfig, Dataset, DatasetDefinition,
                DatasetLayerListingCollection, DatasetLayerListingProviderDefinition,
                EbvPortalDataProviderDefinition, EdrDataProviderDefinition, EdrVectorSpec,
                GbifDataProviderDefinition, GfbioAbcdDataProviderDefinition,
                GfbioCollectionsDataProviderDefinition, Layer, LayerProviderListing,
                MetaDataDefinition, MetaDataSuggestion, MlModel, NetCdfCfDataProviderDefinition,
                PangaeaDataProviderDefinition, Provenance, Provenances,
                RasterDatasetFromProcessingGraph, SentinelS2L2ACogsProviderDefinition,
                StacApiRetries, StacQueryBuffer, TypedDataProviderDefinition, UpdateDataset,
                UpdateLayer, Volume,
            },
        },
        ogc::{util::OgcBoundingBox, wcs, wfs, wms},
    },
    contexts::SessionId,
    datasets::{
        DatasetName,
        listing::{DatasetListing, OrderBy},
        storage::{AutoCreateDataset, SuggestMetaData},
        upload::{UploadId, VolumeName},
    },
    layers::{
        layer::{
            AddLayerCollection, CollectionItem, LayerCollection, LayerCollectionListing,
            LayerListing, Property, ProviderLayerCollectionId, ProviderLayerId,
            UpdateLayerCollection,
        },
        listing::{
            LayerCollectionId, ProviderCapabilities, SearchCapabilities, SearchType, SearchTypes,
        },
    },
    permissions::{Permission, Role, RoleDescription, RoleId},
    projects::{
        ColorParam, CreateProject, DerivedColor, DerivedNumber, LayerVisibility, LineSymbology,
        NumberParam, OrderBy as ProjectOrderBy, PointSymbology, PolygonSymbology, ProjectId,
        ProjectListing, ProjectUpdateToken, ProjectVersion, ProjectVersionId, RasterSymbology,
        STRectangle, StrokeParam, Symbology, TextSymbology,
    },
    quota::{ComputationId, DataUsage, DataUsageSummary, OperatorQuota},
    tasks::{TaskFilter, TaskId, TaskStatus, TaskStatusWithId},
    users::{
        AuthCodeRequestURL, AuthCodeResponse, UserCredentials, UserId, UserInfo, UserRegistration,
        UserSession,
    },
    util::{apidoc::OpenApiServerInfo, server::ServerInfo},
};
use utoipa::{
    Modify, OpenApi,
    openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme},
};

#[derive(OpenApi)]
#[openapi(
    components(
        responses(
            UnsupportedMediaTypeForJsonResponse,
            PayloadTooLargeResponse,
            IdResponse::<ProcessingGraphId>,
            IdResponse::<UploadId>,
            IdResponse::<LayerId>,
            IdResponse::<LayerCollectionId>,
            IdResponse::<ProjectId>,
            IdResponse::<RoleId>,
            UnauthorizedAdminResponse,
            UnauthorizedUserResponse,
            BadRequestQueryResponse,
            PngResponse,
            GeoTiffResponse,
            ZipResponse,
        ),
        schemas(
            ProblemDetails,
            FailedOperator,
            OperatorAncestor,
            UserSession,
            UserCredentials,
            UserRegistration,
            UserInfo,
            Quota,
            ProcessingGraphReadStatus,
            UpdateQuota,
            ComputationQuota,
            OperatorQuota,
            DataUsage,
            DataUsageSummary,
            UsageSummaryGranularity,
            AuthCodeResponse,
            AuthCodeRequestURL,

            ComputationId,
            DataId,
            DataProviderId,
            DatasetId,
            DatasetName,
            DatasetNameResponse,
            ExternalDataId,
            LayerId,
            ProjectId,
            RoleId,
            SessionId,
            TaskId,
            UploadId,
            UserId,
            ProcessingGraphId,
            ProviderLayerId,
            ProviderLayerCollectionId,
            LayerCollectionId,
            ProjectVersionId,

            TimeInstance,
            TimeInterval,

            Coordinate2D,
            BoundingBox2D,
            SpatialPartition2D,
            SpatialReferenceSpecification,
            AxisOrder,
            Measurement,
            ContinuousMeasurement,
            ClassificationMeasurement,
            STRectangle,

            ProvenanceEntry,
            Provenance,
            Provenances,

            VectorDataType,
            FeatureDataType,
            RasterDataType,

            ServerInfo,

            TypedResultDescriptor,
            PlotResultDescriptor,
            RasterResultDescriptor,
            RasterBandDescriptor,
            RasterBandDescriptors,
            VectorResultDescriptor,
            VectorColumnInfo,
            RasterDatasetFromProcessingGraph,
            RasterToDatasetQueryRectangle,

            TaskFilter,
            TaskStatus,
            TaskStatusWithId,
            TaskResponse,

            Layer,
            LayerListing,
            LayerCollection,
            LayerCollectionListing,
            Property,
            CollectionItem,
            AddLayer,
            AddLayerCollection,
            UpdateLayer,
            UpdateLayerCollection,
            SearchCapabilities,
            ProviderCapabilities,
            SearchTypes,
            SearchType,

            Breakpoint,
            ColorParam,
            Colorizer,
            DerivedColor,
            DerivedNumber,
            LineSymbology,
            NumberParam,
            Palette,
            PointSymbology,
            PolygonSymbology,
            RasterSymbology,
            RasterColorizer,
            RgbaColor,
            StrokeParam,
            Symbology,
            TextSymbology,
            LinearGradient,
            LogarithmicGradient,

            OgcBoundingBox,

            wcs::request::WcsRequest,
            wcs::request::WcsService,
            wcs::request::WcsVersion,
            wcs::request::GetCoverageFormat,

            wms::request::WmsRequest,
            wms::request::WmsService,
            wms::request::WmsVersion,
            wms::request::GetMapExceptionFormat,
            wms::request::WmsResponseFormat,

            wfs::request::WfsRequest,
            wfs::request::WfsService,
            wfs::request::WfsVersion,
            wfs::request::TypeNames,

            GeoJson,
            CollectionType,

            UploadFilesResponse,
            UploadFileLayersResponse,
            VolumeFileLayersResponse,

            CreateDataset,
            UpdateDataset,
            AutoCreateDataset,
            SuggestMetaData,
            OrderBy,
            DatasetListing,
            MetaDataSuggestion,
            MetaDataDefinition,
            MockMetaData,
            GdalMetaDataRegular,
            GdalMetaDataStatic,
            GdalMetadataNetCdfCf,
            GdalMetaDataList,
            GdalDatasetParameters,
            TimeStep,
            GdalSourceTimePlaceholder,
            GdalLoadingInfoTemporalSlice,
            FileNotFoundHandling,
            GdalMetadataMapping,
            TimeGranularity,
            DateTimeParseFormat,
            TimeReference,
            RasterPropertiesKey,
            RasterPropertiesEntryType,
            OgrMetaData,
            StringPair,
            GdalConfigOption,
            AxisLabels,
            MockDatasetDataSourceLoadingInfo,
            OgrSourceDataset,
            OgrSourceColumnSpec,
            TypedGeometry,
            OgrSourceErrorSpec,
            OgrSourceDatasetTimeType,
            OgrSourceDurationSpec,
            OgrSourceTimeFormat,
            NoGeometry,
            MultiPoint,
            MultiLineString,
            MultiPolygon,
            FormatSpecifics,
            CsvHeader,
            UnixTimeStampType,
            Dataset,
            DatasetDefinition,
            AddDataset,
            Volume,
            VolumeName,
            DataPath,

            PlotOutputFormat,
            WrappedPlotOutput,

            CreateProject,
            Project,
            UpdateProject,
            ProjectListing,
            ProjectOrderBy,
            ProjectVersion,
            LayerUpdate,
            ProjectUpdateToken,
            ProjectLayer,
            ProjectLayerUpdate,
            LayerVisibility,
            RasterStreamWebsocketResultType,
            CacheTtlSeconds,

            SpatialGridDefinition,
            SpatialGridDescriptorState,
            SpatialGridDescriptor,
            GridBoundingBox2D,
            GridIdx2D,
            GeoTransform,
            TypedDataProviderDefinition,
            DatasetLayerListingProviderDefinition,
            GbifDataProviderDefinition,
            GfbioAbcdDataProviderDefinition,
            GfbioCollectionsDataProviderDefinition,
            EbvPortalDataProviderDefinition,
            NetCdfCfDataProviderDefinition,
            PangaeaDataProviderDefinition,
            EdrDataProviderDefinition,
            CopernicusDataspaceDataProviderDefinition,
            SentinelS2L2ACogsProviderDefinition,
            DatabaseConnectionConfig,
            EdrVectorSpec,
            StacApiRetries,
            StacQueryBuffer,
            DatasetLayerListingCollection,
            LayerProviderListing,

            PermissionRequest,
            Resource,
            Permission,
            PermissionListing,
            AddRole,
            RoleDescription,
            Role,

            MlModel,
            MlModelName,
            MlModelMetadata,
            MlModelNameResponse,
            MlTensorShape3D,
        ),
    ),
    nest(
        (path = "/processingGraphs", api = crate::api::model::processing_graphs::OperatorsApi),
    ),
    modifiers(
        &SecurityAddon,
        &ApiDocInfo,
        &OpenApiServerInfo,
    ),
    external_docs(url = "https://docs.geoengine.io", description = "Geo Engine Docs")
)]
pub struct ApiDoc;

/// The OpenAPI documents of the API.
pub struct ApiSpecs {
    pub openapi: utoipa::openapi::OpenApi,
    /// EBV is documented separately.
    pub ebv: utoipa::openapi::OpenApi,
}

/// Builds the OpenAPI documents from the routes of the API. This needs a concrete context, but no
/// database: the router is only built, never served.
pub fn api_specs() -> ApiSpecs {
    crate::server::api::<crate::contexts::PostgresContext<tokio_postgres::NoTls>>(
        true,
        &crate::util::route_filter::RouteFilter::all(),
    )
    .specs
}

struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let Some(components) = openapi.components.as_mut() else {
            debug_assert!(openapi.components.as_mut().is_some());
            return;
        };
        components.add_security_scheme(
            "session_token",
            SecurityScheme::Http(
                HttpBuilder::new()
                    .scheme(HttpAuthScheme::Bearer)
                    .bearer_format("UUID")
                    .description(Some("A valid session token can be obtained via the /anonymous or /login endpoints."))
                    .build(),
            ),
        );
    }
}

struct ApiDocInfo;

impl Modify for ApiDocInfo {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        openapi.info.title = "Geo Engine API".to_string();

        openapi.info.contact = Some(
            utoipa::openapi::ContactBuilder::new()
                .name(Some("Geo Engine Developers"))
                .email(Some("dev@geoengine.de"))
                .build(),
        );

        openapi.info.license = Some(
            utoipa::openapi::LicenseBuilder::new()
                .name("Apache-2.0")
                .url(Some(
                    "https://github.com/geo-engine/geoengine/blob/main/LICENSE",
                ))
                .build(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        contexts::PostgresContext,
        ge_context,
        util::{openapi_examples::can_run_examples, tests::send_test_request},
    };
    use tokio_postgres::NoTls;

    #[test]
    fn can_resolve_api() {
        crate::util::openapi_visitors::can_resolve_api(&api_specs().openapi);
    }

    #[test]
    fn it_maps_discriminators_to_existing_schemas() {
        use utoipa::openapi::{RefOr, Schema};

        let schemas = api_specs()
            .openapi
            .components
            .expect("the API should have components")
            .schemas;

        for (name, schema) in &schemas {
            let RefOr::T(Schema::OneOf(one_of)) = schema else {
                continue;
            };
            let Some(discriminator) = &one_of.discriminator else {
                continue;
            };

            for (tag, reference) in &discriminator.mapping {
                let target = reference.strip_prefix("#/components/schemas/");
                assert!(
                    target.is_some_and(|target| schemas.contains_key(target)),
                    "the tag `{tag}` of `{name}` maps to `{reference}`, which is not a schema of the components"
                );
            }
        }
    }

    #[ge_context::test]
    async fn it_can_run_examples(app_ctx: PostgresContext<NoTls>) {
        Box::pin(can_run_examples(
            app_ctx,
            api_specs().openapi,
            send_test_request,
        ))
        .await;
    }
}
