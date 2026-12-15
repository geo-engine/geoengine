use crate::source::gdal_worker_process::process_common::{
    RasterLevelLayout, largest_overview_level,
};
use crate::{
    engine::{
        MockExecutionContext, RasterBandDescriptor, RasterBandDescriptors, RasterResultDescriptor,
        SpatialGridDescriptor, StaticMetaData, TimeDescriptor, VectorColumnInfo,
        VectorResultDescriptor,
    },
    error::Error,
    source::{
        FileNotFoundHandling, GdalDatasetGeoTransform, GdalDatasetParameters, GdalMetaDataRegular,
        GdalSourceTimePlaceholder, OgrSourceColumnSpec, OgrSourceDataset, OgrSourceDatasetTimeType,
        OgrSourceErrorSpec, TimeReference,
    },
    test_data,
    util::Result,
};
use gdal::raster::RasterBand;
use gdal::spatial_ref::SpatialRef;
use gdal::{Dataset, DatasetOptions, DriverManager, errors::GdalError};
use geoengine_datatypes::util::NonZeroFiniteF64;
use geoengine_datatypes::{
    collections::VectorDataType,
    dataset::{DataId, DatasetId, NamedData},
    hashmap,
    primitives::{
        BoundingBox2D, CacheTtlSeconds, ContinuousMeasurement, DateTimeParseFormat,
        FeatureDataType, Measurement, TimeGranularity, TimeInstance, TimeInterval, TimeStep,
        VectorQueryRectangle,
    },
    raster::{BoundedGrid, GeoTransform, GridBoundingBox2D, GridShape2D, RasterDataType},
    spatial_reference::{SpatialReference, SpatialReferenceAuthority},
    util::Identifier,
};
use geoengine_error::ClassifiedError;
use itertools::Itertools;
use snafu::{ResultExt, Snafu};
use std::{
    collections::HashSet,
    convert::TryInto,
    hash::BuildHasher,
    path::{Path, PathBuf},
    str::FromStr,
};
use tracing::warn;

/// Errors of GDAL while opening a dataset or reading its metadata.
#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(context(suffix(false)), visibility(pub), module(gdal_error))]
#[classify(strict)]
pub enum GdalDatasetError {
    #[snafu(display("Cannot open the GDAL dataset '{}'", path.display()))]
    #[classify(internal)]
    OpenDataset { path: PathBuf, source: GdalError },

    #[snafu(display("Cannot read the band {band} of the GDAL dataset"))]
    #[classify(internal)]
    ReadBand { band: usize, source: GdalError },

    #[snafu(display("Cannot read the overview levels of a band of the GDAL dataset"))]
    #[classify(internal)]
    ReadOverviewLevels { source: GdalError },

    #[snafu(display("Cannot read the spatial reference of the GDAL dataset"))]
    #[classify(internal)]
    ReadSpatialReference { source: GdalError },

    #[snafu(display("Cannot read the geo transform of the GDAL dataset"))]
    #[classify(internal)]
    ReadGeoTransform { source: GdalError },

    #[snafu(display("The geo transform {geo_transform:?} of the GDAL dataset is invalid"))]
    #[classify(invalid_input)]
    InvalidGeoTransform {
        geo_transform: gdal::GeoTransform,
        source: typed_floats::InvalidNumber,
    },

    #[snafu(display("Cannot set the GDAL config option '{key}'"))]
    #[classify(internal)]
    SetConfigOption { key: String, source: GdalError },

    #[snafu(display("Cannot read a raster tile from the file '{}'", path.display()))]
    #[classify(internal)]
    ReadTileFromFile { path: PathBuf, source: GdalError },
}

// TODO: move test helper somewhere else?
pub fn create_ndvi_meta_data() -> GdalMetaDataRegular {
    create_ndvi_meta_data_with_cache_ttl(CacheTtlSeconds::new(0))
}

pub fn create_ndvi_meta_data_cropped_to_valid_webmercator_bounds() -> GdalMetaDataRegular {
    create_ndvi_meta_data_with_cache_ttl(CacheTtlSeconds::new(0))
}

#[allow(clippy::missing_panics_doc)]
pub fn create_ndvi_meta_data_with_cache_ttl(cache_ttl: CacheTtlSeconds) -> GdalMetaDataRegular {
    let no_data_value = Some(0.); // TODO: is it really 0?
    let time_bounds = TimeInterval::new_unchecked(
        TimeInstance::from_str("2014-01-01T00:00:00.000Z")
            .expect("it should only be used in tests"),
        TimeInstance::from_str("2014-07-01T00:00:00.000Z")
            .expect("it should only be used in tests"),
    );
    let time_step = TimeStep {
        granularity: TimeGranularity::Months,
        step: 1,
    };

    GdalMetaDataRegular {
        data_time: time_bounds,
        step: time_step,
        time_placeholders: hashmap! {
            "%_START_TIME_%".to_string() => GdalSourceTimePlaceholder {
                format: DateTimeParseFormat::custom("%Y-%m-%d".to_string()),
                reference: TimeReference::Start,
            },
        },
        params: GdalDatasetParameters {
            file_path: test_data!("raster/modis_ndvi/MOD13A2_M_NDVI_%_START_TIME_%.TIFF").into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (-180., 90.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width: 3600,
            height: 1800,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        },
        result_descriptor: create_ndvi_result_descriptor(true),
        cache_ttl: Some(cache_ttl),
    }
}

#[allow(clippy::missing_panics_doc)]
pub fn create_ndvi_result_descriptor(as_regular_timeseries: bool) -> RasterResultDescriptor {
    let time_bounds = TimeInterval::new_unchecked(
        TimeInstance::from_str("2014-01-01T00:00:00.000Z")
            .expect("it should only be used in tests"),
        TimeInstance::from_str("2014-07-01T00:00:00.000Z")
            .expect("it should only be used in tests"),
    );
    let time_step = TimeStep {
        granularity: TimeGranularity::Months,
        step: 1,
    };
    RasterResultDescriptor {
        data_type: RasterDataType::U8,
        spatial_reference: SpatialReference::epsg_4326().into(),
        time: if as_regular_timeseries {
            TimeDescriptor::new_regular_with_epoch(Some(time_bounds), time_step)
        } else {
            TimeDescriptor::new_irregular(Some(time_bounds))
        },
        spatial_grid: SpatialGridDescriptor::source_from_parts(
            GeoTransform::new_unchecked((-180., 90.).into(), 0.1, -0.1),
            GridBoundingBox2D::new([0, 0], [1799, 3599]).expect("should only be used in tests"),
        ),
        bands: vec![RasterBandDescriptor {
            name: "ndvi".to_string(),
            measurement: Measurement::Continuous(ContinuousMeasurement {
                measurement: "vegetation".to_string(),
                unit: None,
            }),
        }]
        .try_into()
        .expect("it should only be used in tests"),
    }
}

#[allow(clippy::missing_panics_doc)]
pub fn create_ndvi_meta_data_cropped_to_valid_webmercator_bounds_with_cache_ttl(
    cache_ttl: CacheTtlSeconds,
) -> GdalMetaDataRegular {
    let no_data_value = Some(0.); // TODO: is it really 0?
    let time_bounds = TimeInterval::new_unchecked(
        TimeInstance::from_str("2014-01-01T00:00:00.000Z").expect("should only be used in tests"),
        TimeInstance::from_str("2014-07-01T00:00:00.000Z").expect("should only be used in tests"),
    );
    let time_step = TimeStep {
        granularity: TimeGranularity::Months,
        step: 1,
    };
    GdalMetaDataRegular {
        data_time: time_bounds,
        step: time_step,
        time_placeholders: hashmap! {
            "%_START_TIME_%".to_string() => GdalSourceTimePlaceholder {
                format: DateTimeParseFormat::custom("%Y-%m-%d".to_string()),
                reference: TimeReference::Start,
            },
        },
        params: GdalDatasetParameters {
            file_path: test_data!("raster/modis_ndvi/MOD13A2_M_NDVI_%_START_TIME_%.TIFF").into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (-180., 85.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width: 3600,
            height: 1700,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        },
        result_descriptor: RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                GeoTransform::new_unchecked((0., 0.).into(), 0.1, -0.1),
                GridBoundingBox2D::new([-850, -1800], [-845, -1799])
                    .expect("should only be used in tests"),
            ),
            time: TimeDescriptor::new_regular_with_epoch(Some(time_bounds), time_step),
            bands: vec![RasterBandDescriptor {
                name: "ndvi".to_string(),
                measurement: Measurement::Continuous(ContinuousMeasurement {
                    measurement: "vegetation".to_string(),
                    unit: None,
                }),
            }]
            .try_into()
            .expect("it should only be used in tests"),
        },
        cache_ttl: Some(cache_ttl),
    }
}

// TODO: move test helper somewhere else?
pub fn add_ndvi_dataset(ctx: &mut MockExecutionContext) -> NamedData {
    let id: DataId = DatasetId::new().into();
    let name = NamedData::with_system_name("ndvi");
    ctx.add_meta_data(id, name.clone(), Box::new(create_ndvi_meta_data()));
    name
}

pub fn add_ndvi_dataset_cropped_to_valid_webmercator_bounds(
    ctx: &mut MockExecutionContext,
) -> NamedData {
    let id: DataId = DatasetId::new().into();
    let name = NamedData::with_system_name("ndvi_crop_y_85");
    ctx.add_meta_data(id, name.clone(), Box::new(create_ndvi_meta_data()));
    name
}

#[allow(clippy::missing_panics_doc)]
pub fn create_ndvi_downscaled_3x_meta_data_with_cache_ttl(
    cache_ttl: CacheTtlSeconds,
) -> GdalMetaDataRegular {
    let no_data_value = Some(0.);
    let time_bounds = TimeInterval::new_unchecked(
        TimeInstance::from_str("2014-01-01T00:00:00.000Z").expect("should only be used in tests"),
        TimeInstance::from_str("2014-07-01T00:00:00.000Z").expect("should only be used in tests"),
    );
    let time_step = TimeStep {
        granularity: TimeGranularity::Months,
        step: 1,
    };
    GdalMetaDataRegular {
        data_time: TimeInterval::new_unchecked(
            TimeInstance::from_str("2014-01-01T00:00:00.000Z")
                .expect("it should only be used in tests"),
            TimeInstance::from_str("2014-01-01T00:00:00.000Z")
                .expect("it should only be used in tests"),
        ),
        step: TimeStep {
            granularity: TimeGranularity::Months,
            step: 1,
        },
        time_placeholders: hashmap! {
            "%_START_TIME_%".to_string() => GdalSourceTimePlaceholder {
                format: DateTimeParseFormat::custom("%Y-%m-%d".to_string()),
                reference: TimeReference::Start,
            },
        },
        params: GdalDatasetParameters {
            file_path: test_data!(
                "raster/modis_ndvi/downscaled_3x/MOD13A2_M_NDVI_%_START_TIME_%.TIFF"
            )
            .into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (-180., 90.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.3),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.3),
            },
            width: 1200,
            height: 600,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        },
        result_descriptor: RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_regular_with_epoch(Some(time_bounds), time_step),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                GeoTransform::new_unchecked((-180., 90.).into(), 0.3, -0.3),
                GridBoundingBox2D::new([0, 0], [599, 1199]).expect("should only be used in tests"),
            ),
            bands: vec![RasterBandDescriptor {
                name: "ndvi".to_string(),
                measurement: Measurement::Continuous(ContinuousMeasurement {
                    measurement: "vegetation".to_string(),
                    unit: None,
                }),
            }]
            .try_into()
            .expect("it should only be used in tests"),
        },
        cache_ttl: Some(cache_ttl),
    }
}

pub fn add_ndvi_downscaled_3x_dataset(ctx: &mut MockExecutionContext) -> NamedData {
    let id: DataId = DatasetId::new().into();
    let name = NamedData::with_system_name("ndvi_downscaled_3x");
    ctx.add_meta_data(
        id,
        name.clone(),
        Box::new(create_ndvi_downscaled_3x_meta_data_with_cache_ttl(
            CacheTtlSeconds::new(0),
        )),
    );
    name
}

#[allow(clippy::missing_panics_doc)]
pub fn create_ports_meta_data()
-> StaticMetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle> {
    StaticMetaData {
        loading_info: OgrSourceDataset {
            file_name: test_data!("vector/data/ne_10m_ports/ne_10m_ports.shp").into(),
            layer_name: "ne_10m_ports".to_string(),
            data_type: Some(VectorDataType::MultiPoint),
            time: OgrSourceDatasetTimeType::None,
            columns: Some(OgrSourceColumnSpec {
                format_specifics: None,
                x: String::new(),
                y: None,
                int: vec!["natlscale".to_string()],
                float: vec!["scalerank".to_string()],
                text: vec![
                    "featurecla".to_string(),
                    "name".to_string(),
                    "website".to_string(),
                ],
                bool: vec![],
                datetime: vec![],
                rename: None,
            }),
            force_ogr_time_filter: false,
            force_ogr_spatial_filter: false,
            on_error: OgrSourceErrorSpec::Ignore,
            sql_query: None,
            attribute_query: None,
            default_geometry: None,
            cache_ttl: None,
        },
        result_descriptor: VectorResultDescriptor {
            data_type: VectorDataType::MultiPoint,
            spatial_reference: SpatialReference::epsg_4326().into(),
            columns: [
                (
                    "natlscale".to_string(),
                    VectorColumnInfo {
                        data_type: FeatureDataType::Int,
                        measurement: Measurement::Unitless,
                    },
                ),
                (
                    "scalerank".to_string(),
                    VectorColumnInfo {
                        data_type: FeatureDataType::Int,
                        measurement: Measurement::Unitless,
                    },
                ),
                (
                    "featurecla".to_string(),
                    VectorColumnInfo {
                        data_type: FeatureDataType::Int,
                        measurement: Measurement::Unitless,
                    },
                ),
                (
                    "name".to_string(),
                    VectorColumnInfo {
                        data_type: FeatureDataType::Int,
                        measurement: Measurement::Unitless,
                    },
                ),
                (
                    "website".to_string(),
                    VectorColumnInfo {
                        data_type: FeatureDataType::Int,
                        measurement: Measurement::Unitless,
                    },
                ),
            ]
            .into_iter()
            .collect(),
            time: Some(TimeInterval::default()),
            bbox: Some(BoundingBox2D::new_unchecked(
                (-171.75795, -54.809_444).into(),
                (179.309_364, 78.226_111).into(),
            )),
        },
        phantom: std::marker::PhantomData,
    }
}

pub fn add_ports_dataset(ctx: &mut MockExecutionContext) -> NamedData {
    let id: DataId = DatasetId::new().into();
    let name = NamedData::with_system_name("ne_10m_ports");
    ctx.add_meta_data(id, name.clone(), Box::new(create_ports_meta_data()));
    name
}

/// Opens a Gdal Dataset with the given `path`.
/// Other crates should use this method for Gdal Dataset access as a workaround to avoid strange errors.
pub fn gdal_open_dataset(path: &Path) -> Result<Dataset> {
    gdal_open_dataset_ex(path, DatasetOptions::default())
}

/// Opens a Gdal Dataset with the given `path` and `dataset_options`.
/// Other crates should use this method for Gdal Dataset access as a workaround to avoid strange errors.
pub fn gdal_open_dataset_ex(path: &Path, dataset_options: DatasetOptions) -> Result<Dataset> {
    let dataset =
        gdal_open_ex_gdal_error(path, dataset_options).context(gdal_error::OpenDataset { path })?;
    Ok(dataset)
}

pub fn gdal_open_ex_gdal_error(
    path: &Path,
    dataset_options: DatasetOptions,
) -> Result<Dataset, GdalError> {
    let dataset_options = {
        let mut dataset_options = dataset_options;
        dataset_options.open_flags |= gdal::GdalOpenFlags::GDAL_OF_VERBOSE_ERROR;
        dataset_options
    };

    Dataset::open_ex(path, dataset_options)
}

/// Create a `RasterResultDescriptor` for the given `band` and `dataset`. If the raster data type is
/// unknown, the default is F64 unless it is otherwise specified by `default_data_type`. If the data
/// type is a complex floating point type, an error is returned
pub fn raster_descriptor_from_dataset(
    dataset: &Dataset,
    band: usize,
) -> Result<RasterResultDescriptor> {
    let rasterband = &dataset
        .rasterband(band)
        .context(gdal_error::ReadBand { band })?;

    let spatial_ref: SpatialReference = dataset
        .spatial_ref()
        .context(gdal_error::ReadSpatialReference)?
        .try_into()?;

    let data_type = RasterDataType::from_gdal_data_type(rasterband.band_type())
        .map_err(|_| Error::GdalRasterDataTypeNotSupported)?;

    let data_geo_transfrom = GeoTransform::try_from(read_geo_transform(dataset)?)?;
    let data_shape = GridShape2D::new([dataset.raster_size().1, dataset.raster_size().0]);

    Ok(RasterResultDescriptor {
        data_type,
        spatial_reference: spatial_ref.into(),
        time: TimeDescriptor::new_irregular(None), // TODO: can we parse the time info from the dataset?
        spatial_grid: SpatialGridDescriptor::source_from_parts(
            data_geo_transfrom,
            data_shape.bounding_box(),
        )
        .with_max_overview_level(Some(max_overview_level(rasterband)?)),
        bands: RasterBandDescriptors::new(vec![RasterBandDescriptor::new(
            "band".into(), // TODO: derive better name?
            measurement_from_rasterband(dataset, band)?,
        )])?,
    })
}

// a version of `raster_descriptor_from_dataset` that does not read the sref from the dataset but takes it as an argument
pub fn raster_descriptor_from_dataset_and_sref(
    dataset: &Dataset,
    band: usize,
    spatial_ref: SpatialReference,
) -> Result<RasterResultDescriptor> {
    let rasterband = &dataset
        .rasterband(band)
        .context(gdal_error::ReadBand { band })?;

    let data_type = RasterDataType::from_gdal_data_type(rasterband.band_type())
        .map_err(|_| Error::GdalRasterDataTypeNotSupported)?;

    let data_geo_transfrom = GeoTransform::try_from(read_geo_transform(dataset)?)?;
    let data_shape = GridShape2D::new([dataset.raster_size().1, dataset.raster_size().0]);

    Ok(RasterResultDescriptor {
        data_type,
        spatial_reference: spatial_ref.into(),
        time: TimeDescriptor::new_irregular(None), // TODO: can we parse the time info from the dataset?
        spatial_grid: SpatialGridDescriptor::source_from_parts(
            data_geo_transfrom,
            data_shape.bounding_box(),
        )
        .with_max_overview_level(Some(max_overview_level(rasterband)?)),
        bands: RasterBandDescriptors::new(vec![RasterBandDescriptor::new(
            "band".into(), // TODO derive better name?
            measurement_from_rasterband(dataset, band)?,
        )])?,
    })
}

fn read_geo_transform(dataset: &Dataset) -> Result<gdal::GeoTransform, GdalDatasetError> {
    dataset
        .geo_transform()
        .context(gdal_error::ReadGeoTransform)
}

/// The geo transform of `dataset` as parameters of the GDAL source.
///
/// # Errors
/// Returns an error if GDAL cannot read the geo transform or if its pixel sizes are zero or not
/// finite.
pub fn dataset_geo_transform(
    dataset: &Dataset,
) -> Result<GdalDatasetGeoTransform, GdalDatasetError> {
    let geo_transform = read_geo_transform(dataset)?;
    geo_transform
        .try_into()
        .context(gdal_error::InvalidGeoTransform { geo_transform })
}

/// EPSG code of WGS 84, which geographic CRSs on the WGS 84 ellipsoid are identified as.
const EPSG_WGS84: u32 = 4326;
const WGS84_SEMI_MAJOR: f64 = 6_378_137.0;
const WGS84_SEMI_MINOR: f64 = 6_356_752.314_245_179;
/// Tolerance in meters for comparing ellipsoid axes.
const ELLIPSOID_AXIS_TOLERANCE: f64 = 1e-3;

/// The CRS of a file: its declared authority and code, else the EPSG code GDAL identifies, else
/// EPSG:4326 for a geographic CRS on the WGS 84 ellipsoid.
///
/// `NetCDF` files often declare a CF `latitude_longitude` grid mapping with the WGS 84 ellipsoid
/// but no datum name, which GDAL reports as an unnamed CRS without an authority.
///
/// # Errors
/// Returns the error of the authority lookup if the CRS cannot be identified.
pub fn identify_spatial_reference(
    spatial_ref: SpatialRef,
) -> std::result::Result<SpatialReference, geoengine_datatypes::error::Error> {
    let error = match SpatialReference::try_from(spatial_ref.clone()) {
        Ok(spatial_reference) => return Ok(spatial_reference),
        Err(error) => error,
    };
    epsg_of_unnamed_spatial_ref(spatial_ref)
        .map(|code| SpatialReference::new(SpatialReferenceAuthority::Epsg, code))
        .ok_or(error)
}

fn epsg_of_unnamed_spatial_ref(mut spatial_ref: SpatialRef) -> Option<u32> {
    if spatial_ref.auto_identify_epsg().is_ok()
        && let Some(code) = epsg_authority_code(&spatial_ref)
    {
        return Some(code);
    }
    is_geographic_wgs84(&spatial_ref).then_some(EPSG_WGS84)
}

fn epsg_authority_code(spatial_ref: &SpatialRef) -> Option<u32> {
    let authority = spatial_ref.auth_name()?;
    if !authority.eq_ignore_ascii_case("EPSG") {
        return None;
    }
    u32::try_from(spatial_ref.auth_code().ok()?).ok()
}

fn is_geographic_wgs84(spatial_ref: &SpatialRef) -> bool {
    spatial_ref.is_geographic()
        && spatial_ref
            .semi_major()
            .is_ok_and(|axis| (axis - WGS84_SEMI_MAJOR).abs() < ELLIPSOID_AXIS_TOLERANCE)
        && spatial_ref
            .semi_minor()
            .is_ok_and(|axis| (axis - WGS84_SEMI_MINOR).abs() < ELLIPSOID_AXIS_TOLERANCE)
}

/// The size and block size of the full resolution and then of each overview of a band.
pub fn band_levels(band: &RasterBand) -> std::result::Result<Vec<RasterLevelLayout>, GdalError> {
    let layout = |band: &RasterBand| {
        let (size_x, size_y) = band.size();
        let (block_size_x, block_size_y) = band.block_size();
        RasterLevelLayout {
            size_x,
            size_y,
            block_size_x,
            block_size_y,
        }
    };
    let overview_count = usize::try_from(band.overview_count()?).unwrap_or(0);
    let mut levels = Vec::with_capacity(overview_count + 1);
    levels.push(layout(band));
    for overview in 0..overview_count {
        levels.push(layout(&band.overview(overview)?));
    }
    Ok(levels)
}

/// See [`largest_overview_level`].
pub fn max_overview_level(band: &RasterBand) -> Result<std::num::NonZeroU32> {
    let levels = band_levels(band).context(gdal_error::ReadOverviewLevels)?;
    Ok(largest_overview_level(&levels))
}

pub fn measurement_from_rasterband(dataset: &Dataset, band: usize) -> Result<Measurement> {
    let unit = dataset
        .rasterband(band)
        .context(gdal_error::ReadBand { band })?
        .unit();

    if unit.trim().is_empty() || unit == "no unit" {
        return Ok(Measurement::Unitless);
    }

    // TODO: how to check if the measurement is contiuous vs. classification?

    Ok(Measurement::continuous(String::new(), Some(unit)))
}

/// Create `GdalDatasetParameters` from the infos in the given `dataset` and its `band`.
/// `path` is the location of the actual data, `band_out` allows optionally specifying a different
/// band in the resulting parameters, otherwise `band` is used.
pub fn gdal_parameters_from_dataset(
    dataset: &Dataset,
    band: usize,
    path: &Path,
    band_out: Option<usize>,
    open_options: Option<Vec<String>>,
) -> Result<GdalDatasetParameters> {
    let rasterband = &dataset
        .rasterband(band)
        .context(gdal_error::ReadBand { band })?;

    Ok(GdalDatasetParameters {
        file_path: PathBuf::from(path),
        rasterband_channel: band_out.unwrap_or(band),
        geo_transform: dataset_geo_transform(dataset)?,
        file_not_found_handling: FileNotFoundHandling::Error,
        no_data_value: rasterband.no_data_value(),
        properties_mapping: None,
        width: rasterband.x_size(),
        height: rasterband.y_size(),
        gdal_open_options: open_options,
        gdal_config_options: None,
        allow_alphaband_as_mask: true,
        retry: None,
    })
}

/// This method registers all GDAL drivers from the `drivers` list.
/// It also de-registers all other drivers.
///
/// It makes sure to call `GDALAllRegister` at least once.
/// Unfortunately, calling this method does not prevent registering other drivers afterwards.
///
pub fn register_gdal_drivers_from_list<S: BuildHasher>(mut drivers: HashSet<String, S>) {
    // this calls `GDALAllRegister` internally
    let number_of_drivers = DriverManager::count();
    let mut start_index = 0;

    for _ in 0..number_of_drivers {
        let Ok(driver) = DriverManager::get_driver(start_index) else {
            // in the unlikely case that we cannot fetch a driver, we will just skip it
            continue;
        };

        // do not unregister the drivers we want to keep
        if drivers.remove(&driver.short_name()) {
            // driver was found in list --> keep it
            start_index += 1;
        } else {
            // driver was not found in list --> unregister the driver
            DriverManager::deregister_driver(&driver);
        }
    }

    if !drivers.is_empty() {
        let mut drivers: Vec<String> = drivers.into_iter().collect();
        drivers.sort();
        let remaining_drivers = drivers.into_iter().join(", ");
        warn!("Could not register drivers: {remaining_drivers}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_identifies_an_unnamed_geographic_wgs84_crs_as_4326() {
        // a CF `latitude_longitude` grid mapping with the WGS 84 ellipsoid, as GDAL reads it
        // from Sentinel-3 SYN NetCDF files
        let spatial_ref = SpatialRef::from_proj4("+proj=longlat +a=6378137 +rf=298.257223563")
            .expect("PROJ string should be valid");
        assert_eq!(
            identify_spatial_reference(spatial_ref).ok(),
            Some(SpatialReference::epsg_4326())
        );

        let utm = SpatialRef::from_epsg(32632).expect("EPSG:32632 should exist");
        assert_eq!(
            identify_spatial_reference(utm).ok(),
            Some(SpatialReference::new(
                SpatialReferenceAuthority::Epsg,
                32632
            ))
        );

        let sphere = SpatialRef::from_proj4("+proj=longlat +R=6371000")
            .expect("PROJ string should be valid");
        assert!(identify_spatial_reference(sphere).is_err());
    }

    #[test]
    fn it_names_the_dataset_it_cannot_open() {
        geoengine_datatypes::util::gdal::hide_gdal_errors();

        let error = gdal_open_dataset(Path::new("/does/not/exist.tif")).unwrap_err();

        // the message of GDAL depends on its version, so only the levels of our own are compared
        let report = geoengine_error::ErrorReport::new(&error);
        assert_eq!(report.messages().len(), 2, "{report}");
        assert_eq!(
            report.messages()[0],
            "Cannot open the GDAL dataset '/does/not/exist.tif'"
        );
    }
}
