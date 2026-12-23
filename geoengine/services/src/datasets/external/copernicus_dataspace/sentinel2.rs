use geoengine_error::classified_error;
use std::path::PathBuf;

use crate::{
    datasets::external::copernicus_dataspace::stac::{
        StacQueryRectangle, load_stac_items, resolve_datetime_duplicates,
    },
    util::sentinel_2_utm_zones::UtmZone,
};
use gdal::{DatasetOptions, GdalOpenFlags};
use geoengine_datatypes::{
    primitives::{
        AxisAlignedRectangle, CacheTtlSeconds, DateTime, RasterQueryRectangle, TimeInstance,
        TimeInterval,
    },
    raster::{GeoTransform, SpatialGridDefinition},
    spatial_reference::{SpatialReference, SpatialReferenceAuthority},
};
use geoengine_operators::{
    engine::{
        MetaData, RasterBandDescriptor, RasterResultDescriptor, SpatialGridDescriptor,
        TimeDescriptor,
    },
    source::{
        GdalDatasetParameters, GdalLoadingInfo, GdalLoadingInfoTemporalSlice,
        GdalLoadingInfoTemporalSliceIterator,
    },
    util::{
        TemporaryGdalThreadLocalConfigOptions,
        gdal::{gdal_open_dataset_ex, gdal_parameters_from_dataset},
    },
};

use async_trait::async_trait;
use snafu::ResultExt;
use url::Url;

use super::{
    ids::{Sentinel2Band, Sentinel2ProductBand},
    stac::{CopernicusStacError, StacItemExt},
};

const CACHE_TTL_SECS: u32 = 60 * 60 * 24 * 30; // 30 days
const FALLBACK_CACHE_TTL_SECS: u32 = 60 * 60 * 24; // 1 day, time to cache tiles that have no known successor
const FALLBACK_TIME_SLICE_DURATION_MILLIS: i64 = 100; // validity of tiles that have no known successor

#[classified_error]
pub enum CopernicusSentinel2Error {
    #[error(wrapping)]
    CannotRetrieveStacItems { source: CopernicusStacError },
    #[error(internal)]
    CannotParseStacUrl { source: url::ParseError },
    #[error(wrapping)]
    CannotResolveDateTimeDuplicates { source: CopernicusStacError },
    #[error(label)]
    Stac { source: CopernicusStacError },
    #[error(external, embedding)]
    InvalidTimeInterval {
        source: geoengine_datatypes::error::Error,
    },
    #[error(external, caused_by)]
    CouldNotOpenDataset {
        source: geoengine_operators::error::Error,
    },
    #[error(external, caused_by)]
    CouldNotGenerateGdalParameters {
        source: geoengine_operators::error::Error,
    },
    #[error(internal)]
    Join { source: tokio::task::JoinError },
    #[error(wrapping)]
    MissingAssetProductUrl { source: CopernicusStacError },
}

#[derive(Debug, Clone)]
pub struct Sentinel2Metadata {
    pub stac_url: String, // TODO: use url crate
    pub s3_url: String,
    pub s3_use_https: bool,
    pub s3_access_key: String,
    pub s3_secret_key: String,
    pub product_band: Sentinel2ProductBand,
    pub zone: UtmZone,
    pub gdal_config: Vec<(String, String)>,
}

impl Sentinel2Metadata {
    async fn crate_loading_info(
        &self,
        query: StacQueryRectangle, // TODO: here the name is misleading :(
    ) -> Result<GdalLoadingInfo, CopernicusSentinel2Error> {
        let query_time = query.time_interval();
        let mut stac_items = load_stac_items(
            Url::parse(&self.stac_url).context(CannotParseStacUrl)?,
            "SENTINEL-2",
            query,
            self.zone.spatial_reference(),
            self.product_band.product_type(),
        )
        .await
        .context(CannotRetrieveStacItems)?;

        resolve_datetime_duplicates(&mut stac_items).context(CannotResolveDateTimeDuplicates)?;

        // TODO: query right before and after query to determine temporal bounds
        //       and make sure that there is one stac item before and after the query time

        let mut parts = vec![];

        for (idx, item) in stac_items.iter().enumerate() {
            let time_start: TimeInstance = item.datetime().context(Stac)?.into();

            let next = stac_items.get(idx + 1);

            let (time_end, cache_ttl): (TimeInstance, u32) = if let Some(next) = next {
                (next.datetime().context(Stac)?.into(), CACHE_TTL_SECS)
            } else {
                // if no successor is known, set data to be valid forever but only cache this for a limited amount of time
                (
                    time_start + FALLBACK_TIME_SLICE_DURATION_MILLIS,
                    FALLBACK_CACHE_TTL_SECS,
                )
            };

            let part = GdalLoadingInfoTemporalSlice {
                time: TimeInterval::new(time_start, time_end).context(InvalidTimeInterval)?,
                params: Some(self.create_gdal_params(item).await?),
                cache_ttl: Some(CacheTtlSeconds::new(cache_ttl)),
            };

            parts.push(part);
        }

        // the search only covers the query, so the stream is bounded by the query and the items found
        let known_time_before = parts.first().map_or(query_time.start(), |p| {
            p.time.start().min(query_time.start())
        });
        let known_time_after = parts
            .last()
            .map_or(query_time.end(), |p| p.time.end().max(query_time.end()));
        // an instant query without items still needs a time slice that is no instant
        let known_time_after =
            known_time_after.max(known_time_before + FALLBACK_TIME_SLICE_DURATION_MILLIS);

        Ok(GdalLoadingInfo::new(
            GdalLoadingInfoTemporalSliceIterator::Static {
                parts: parts.into_iter(),
            },
            known_time_before,
            known_time_after,
        ))
    }

    fn config_options(&self) -> Vec<(String, String)> {
        [
            ("AWS_ACCESS_KEY_ID".to_string(), self.s3_access_key.clone()),
            (
                "AWS_SECRET_ACCESS_KEY".to_string(),
                self.s3_secret_key.clone(),
            ),
            ("AWS_S3_ENDPOINT".to_string(), self.s3_url.clone()),
            (
                "GDAL_DISABLE_READDIR_ON_OPEN".to_string(),
                "EMPTY_DIR".to_string(),
            ),
            (
                "AWS_HTTPS".to_string(),
                if self.s3_use_https {
                    "YES".to_string()
                } else {
                    "NO".to_string()
                },
            ),
            // disable virtual hosting i.e. the bucket name is not used as subdomain and the bucket is at the root of the specified s3 bucket url
            // this makes it easier to test with mock http server
            ("AWS_VIRTUAL_HOSTING".to_string(), "FALSE".to_string()),
            // limit the number of threads because we are setting the config on the thread level
            // and other threads used by the JP2OpenJPEG driver do not have the credentials etc.
            // TODO: set credentials in a more robust way like the file path
            ("GDAL_NUM_THREADS".to_string(), "1".to_string()),
            // Settings to avoid running into 429 rate limiting errors
            // TODO: we need a global limit for all requests to the same host
            ("GDAL_HTTP_MAX_CONNECTIONS".to_string(), "1".to_string()),
            ("GDAL_HTTP_RETRY_CODES".to_string(), "429".to_string()),
            ("GDAL_HTTP_RETRY_DELAY".to_string(), "5".to_string()), // TODO: make configurable?
            // TODO: use our own retry mechanism in `load_tile_data_async` instead?
            ("GDAL_HTTP_MAX_RETRY".to_string(), "2".to_string()), //  TODO: make configurable?
            // Prevent opening non-existing aux files
            ("GDAL_PAM_ENABLED".to_string(), "NO".to_string()),
            // Debugging option
            // TODO: make configurable?
            // ("CPL_CURL_VERBOSE".to_string(), "YES".to_string()),
            // ("CPL_DEBUG".to_string(), "ON".to_string()),
        ]
        .into_iter()
        .chain(self.gdal_config.iter().cloned())
        .collect()
    }

    // TODO: reuse most of the logic for all copernicus products
    async fn create_gdal_params(
        &self,
        item: &stac::Item,
    ) -> Result<GdalDatasetParameters, CopernicusSentinel2Error> {
        let asset_url = item
            .s3_assert_product_url()
            .context(MissingAssetProductUrl)?;

        let file_path = PathBuf::from(&format!(
            "{}:/vsis3{}/{}:{}m:EPSG_{}",
            self.product_band.driver_name(),
            asset_url,
            self.product_band.main_file_name(),
            self.product_band.resolution_meters(),
            self.zone.epsg_code()
        ));

        let config_options = self.config_options();

        let config_options_clone = config_options.clone();
        let file_path_clone = file_path.clone();
        let channel = self.product_band.channel_in_subdataset();

        let mut gdal_params = crate::util::spawn_blocking(move || {
            // set config options for the current thread and revert them on drop
            let _config_options_holder =
                TemporaryGdalThreadLocalConfigOptions::new(&config_options_clone);

            let dataset_options = DatasetOptions {
                open_flags: GdalOpenFlags::GDAL_OF_READONLY
                    | GdalOpenFlags::GDAL_OF_RASTER
                    | GdalOpenFlags::GDAL_OF_VERBOSE_ERROR,
                allowed_drivers: None,
                open_options: None,
                sibling_files: None,
            };

            let dataset = gdal_open_dataset_ex(&file_path_clone, dataset_options)
                .context(CouldNotOpenDataset)?;

            gdal_parameters_from_dataset(&dataset, channel, &file_path, None, None)
                .context(CouldNotGenerateGdalParameters)
        })
        .await
        .context(Join)??;

        // drop(config_options);
        gdal_params.gdal_config_options = Some(config_options);

        Ok(gdal_params)
    }
}

#[async_trait]
impl MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle> for Sentinel2Metadata {
    async fn loading_info(
        &self,
        query: RasterQueryRectangle,
    ) -> geoengine_operators::util::Result<GdalLoadingInfo> {
        let utm_extent = self.zone.native_extent();
        let px_size = self.product_band.resolution_meters() as f64;
        // the band resolutions are positive constants
        let geo_transform = GeoTransform::new_unchecked(utm_extent.upper_left(), px_size, -px_size);
        let grid_bounds = geo_transform.spatial_to_grid_bounds(&utm_extent);
        let spatial_grid = SpatialGridDefinition::new(geo_transform, grid_bounds);

        let spatial_bounds = spatial_grid
            .geo_transform
            .grid_to_spatial_bounds(&query.spatial_bounds());

        let spatial_bounds_query =
            StacQueryRectangle::new(spatial_bounds.as_bbox(), query.time_interval(), ());

        self.crate_loading_info(spatial_bounds_query)
            .await
            .map_err(|e| geoengine_operators::error::Error::LoadingInfo {
                source: geoengine_error::ClassifiedBox::boxed(e),
            })
    }

    async fn result_descriptor(&self) -> geoengine_operators::util::Result<RasterResultDescriptor> {
        let utm_extent = self.zone.native_extent();
        let px_size = self.product_band.resolution_meters() as f64;
        // the band resolutions are positive constants
        let geo_transform = GeoTransform::new_unchecked(utm_extent.upper_left(), px_size, -px_size);
        let grid_bounds = geo_transform.spatial_to_grid_bounds(&utm_extent);
        let spatial_grid = SpatialGridDefinition::new(geo_transform, grid_bounds);

        let spatial_grid_desc = SpatialGridDescriptor::new_source(spatial_grid);

        Ok(RasterResultDescriptor {
            data_type: self.product_band.data_type(),
            spatial_reference: SpatialReference::new(
                SpatialReferenceAuthority::Epsg,
                self.zone.epsg_code(),
            )
            .into(),
            // Data is available from the time of the first image until now
            // first image:
            // $ s3cmd -c .s3cfg ls s3://eodata/Sentinel-2/MSI/L1C/2015/07/04/
            // DIR  s3://eodata/Sentinel-2/MSI/L1C/2015/07/04/S2A_MSIL1C_20150704T101006_N0204_R022_T32SKB_20150704T101337.SAFE/
            time: TimeDescriptor::new_irregular(Some(TimeInterval::new_unchecked(
                DateTime::new_utc(2015, 7, 4, 10, 10, 6),
                DateTime::now(),
            ))),
            spatial_grid: spatial_grid_desc,
            bands: vec![RasterBandDescriptor::new_unitless(
                self.product_band.band_name(),
            )]
            .try_into()?, // TODO: add measurement unit
        })
    }

    fn box_clone(
        &self,
    ) -> Box<dyn MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>> {
        Box::new(self.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        datasets::external::copernicus_dataspace::ids::L2ABand,
        util::sentinel_2_utm_zones::UtmZoneDirection,
    };
    use geoengine_datatypes::util::NonZeroFiniteF64;
    use geoengine_datatypes::{
        primitives::{Coordinate2D, DateTime, SpatialPartition2D},
        test_data,
    };
    use geoengine_operators::source::{FileNotFoundHandling, GdalDatasetGeoTransform};
    use httptest::{
        Expectation, Server, all_of,
        matchers::{contains, request, url_decoded},
        responders::status_code,
    };
    use std::env;

    fn add_partial_responses(
        server: &Server,
        path: &'static str,
        chunks: &[(usize, usize)],
        total_length: usize,
        mut body: Vec<u8>,
    ) {
        for (start, end) in chunks {
            let length = end - start + 1;
            server.expect(
                Expectation::matching(all_of![
                    request::method("GET"),
                    request::path(path),
                    request::headers(contains((
                        "range".to_string(),
                        format!("bytes={start}-{end}")
                    )))
                ])
                .respond_with(
                    status_code(206)
                        .append_header("content-type", "binary/octet-stream")
                        .append_header("content-length", format!("{length}"))
                        .append_header(
                            "content-range",
                            format!("bytes {start}-{end}/{total_length}"),
                        )
                        .body(body.drain(..length).collect::<Vec<u8>>()),
                ),
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    #[serial_test::serial]
    #[allow(clippy::too_many_lines)]
    async fn it_creates_loading_info() {
        let mock_server = httptest::Server::run();

        // STAC request
        let stac_body = tokio::fs::read(test_data!(
            "copernicus_dataspace/stac_responses/stac_response_1.json"
        ))
        .await
        .unwrap();

        mock_server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path("/stac/collections/SENTINEL-2/items"),
                // The bbox is compared with fewer digits than the reprojection
                // computes on purpose: the extents of Sentinel-2 zones are only
                // meaningful at ~meter precision anyway (10 m pixels), so the
                // previous ~14 digits were far finer than the data itself. The
                // prefix match also keeps the expectation stable regardless of
                // the coordinate projector, which may differ in the last digits.
                request::query(url_decoded(contains((
                    "bbox",
                    "8.75162,50.79897,8.76587,50.80800",
                )))),
                request::query(url_decoded(contains((
                    "datetime",
                    "2020-07-01T12:00:00+00:00/2020-07-03T12:00:00+00:00",
                )))),
                request::query(url_decoded(contains(("limit", "1000")))),
                request::query(url_decoded(contains(("page", "1")))),
                request::query(url_decoded(contains(("sortby", "+datetime"))))
            ])
            .respond_with(
                status_code(200)
                    .append_header("Content-Type", "application/json")
                    .body(stac_body),
            ),
        );

        // top level dataset request
        let mtd_xml_body = tokio::fs::read(test_data!(
            "copernicus_dataspace/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/MTD_MSIL2A.xml"
        ))
        .await
        .unwrap();

        add_partial_responses(
            &mock_server,
            "/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/MTD_MSIL2A.xml",
            &[(0, 16383), (16384, 54842)],
            mtd_xml_body.len(),
            mtd_xml_body,
        );

        // granule request
        let granule_mtd_xml_body = tokio::fs::read(test_data!(
            "copernicus_dataspace/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/MTD_TL.xml"
        ))
        .await
        .unwrap();

        add_partial_responses(
            &mock_server,
            "/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/MTD_TL.xml",
            &[(0, 16383)],
            granule_mtd_xml_body.len(),
            granule_mtd_xml_body,
        );

        // JPG2

        // B04
        let b04_jp2_head_body = tokio::fs::read(test_data!(
                "copernicus_dataspace/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/IMG_DATA/R10m/T32UMB_20200703T103031_B04_10m.jp2.head"
            ))
            .await.unwrap();

        add_partial_responses(
            &mock_server,
            "/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/IMG_DATA/R10m/T32UMB_20200703T103031_B04_10m.jp2",
            &[(0, 16383)],
            129_257_917,
            b04_jp2_head_body,
        );

        // B03
        let b03_jp2_head_body = tokio::fs::read(test_data!(
                "copernicus_dataspace/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/IMG_DATA/R10m/T32UMB_20200703T103031_B03_10m.jp2.head"
            ))
            .await
            .unwrap();

        add_partial_responses(
            &mock_server,
            "/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/IMG_DATA/R10m/T32UMB_20200703T103031_B03_10m.jp2",
            &[(0, 16383)],
            130_541_105,
            b03_jp2_head_body,
        );

        // B02
        let b02_jp2_head_body = tokio::fs::read(test_data!(
                 "copernicus_dataspace/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/IMG_DATA/R10m/T32UMB_20200703T103031_B02_10m.jp2.head"
             ))
             .await
             .unwrap();

        for path in [
            "/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/IMG_DATA/R10m/T32UMB_20200703T103031_AOT_10m.jp2",
            "/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/IMG_DATA/R10m/T32UMB_20200703T103031_WVP_10m.jp2",
        ] {
            mock_server.expect(
                Expectation::matching(all_of![
                    request::method("GET"),
                    request::path(path),
                    request::headers(contains(("range", "bytes=0-16383"))),
                ])
                .times(0..=1)
                .respond_with(
                    status_code(206)
                        .append_header("content-type", "binary/octet-stream")
                        .append_header("content-length", "16384")
                        .append_header("content-range", "bytes 0-16383/132214802")
                        .body(b02_jp2_head_body.clone()),
                ),
            );
        }

        add_partial_responses(
            &mock_server,
            "/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/IMG_DATA/R10m/T32UMB_20200703T103031_B02_10m.jp2",
            &[(0, 16383)],
            132_214_802,
            b02_jp2_head_body,
        );

        // B08
        let b08_jp2_head_body = tokio::fs::read(test_data!(
                "copernicus_dataspace/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/IMG_DATA/R10m/T32UMB_20200703T103031_B08_10m.jp2.head"
            ))
            .await
            .unwrap();

        add_partial_responses(
            &mock_server,
            "/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/GRANULE/L2A_T32UMB_A026274_20200703T103027/IMG_DATA/R10m/T32UMB_20200703T103031_B08_10m.jp2",
            &[(0, 16383)],
            134_142_350,
            b08_jp2_head_body,
        );

        // TODO: add responses for dataset

        let metadata = Sentinel2Metadata {
            stac_url: mock_server.url_str("/stac"),
            s3_url: format!("{}", mock_server.addr()),
            s3_use_https: false,
            s3_access_key: "ACCESS_KEY".to_string(),
            s3_secret_key: "SECRET_KEY".to_string(),
            product_band: Sentinel2ProductBand::L2A(L2ABand::B04),
            zone: UtmZone {
                zone: 32,
                direction: UtmZoneDirection::North,
            },
            gdal_config: vec![],
        };

        // time=2020-07-01T12%3A00%3A00.000Z/2020-07-03T12%3A00%3A00.000Z&EXCEPTIONS=application%2Fjson&WIDTH=256&HEIGHT=256&CRS=EPSG%3A32632&BBOX=482500%2C5627500%2C483500%2C5628500
        let loading_info = metadata
            .crate_loading_info(StacQueryRectangle::new(
                SpatialPartition2D::new_unchecked(
                    (482_500., 5_627_500.).into(),
                    (483_500., 5_628_500.).into(),
                )
                .as_bbox(),
                TimeInterval::new_unchecked(
                    DateTime::parse_from_rfc3339("2020-07-01T12:00:00.000Z").unwrap(),
                    DateTime::parse_from_rfc3339("2020-07-03T12:00:00.000Z").unwrap(),
                ),
                (),
            ))
            .await
            .unwrap();

        let expected = GdalLoadingInfoTemporalSlice {
            time: TimeInterval::new_unchecked(1_593_772_231_024, 1_593_772_231_124),
            params: Some(
                GdalDatasetParameters {
                    file_path: "SENTINEL2_L2A:/vsis3/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/03/S2A_MSIL2A_20200703T103031_N0500_R108_T32UMB_20230321T201840.SAFE/MTD_MSIL2A.xml:10m:EPSG_32632".into(),
                    rasterband_channel: 3,
                    geo_transform: GdalDatasetGeoTransform {
                        origin_coordinate: Coordinate2D {
                            x: 399_960.0,
                            y: 5_700_000.0,
                        },
                        x_pixel_size: NonZeroFiniteF64::new_unchecked(10.0),
                        y_pixel_size: NonZeroFiniteF64::new_unchecked(-10.0),
                    },
                    width: 10980,
                    height: 10980,
                    file_not_found_handling: FileNotFoundHandling::Error,
                    no_data_value: None,
                    properties_mapping: None,
                    gdal_open_options: None,
                    gdal_config_options: Some(vec![
                            (
                                "AWS_ACCESS_KEY_ID".to_string(),
                                "ACCESS_KEY".to_string(),
                            ),
                            (
                                "AWS_SECRET_ACCESS_KEY".to_string(),
                                "SECRET_KEY".to_string(),
                            ),
                            (
                                "AWS_S3_ENDPOINT".to_string(),
                                format!("{}", mock_server.addr()),
                            ),
                            (
                                "GDAL_DISABLE_READDIR_ON_OPEN".to_string(),
                                "EMPTY_DIR".to_string(),
                            ),
                            (
                                "AWS_HTTPS".to_string(),
                                "NO".to_string(),
                            ),
                            (
                                "AWS_VIRTUAL_HOSTING".to_string(),
                                "FALSE".to_string(),
                            ),
                            (
                                "GDAL_NUM_THREADS".to_string(),
                                "1".to_string(),
                            ),
                            (
                                "GDAL_HTTP_MAX_CONNECTIONS".to_string(),
                                "1".to_string(),
                            ),
                            (
                                "GDAL_HTTP_RETRY_CODES".to_string(),
                                "429".to_string(),
                            ),
                            (
                                "GDAL_HTTP_RETRY_DELAY".to_string(),
                                "5".to_string(),
                            ),
                            (
                                "GDAL_HTTP_MAX_RETRY".to_string(),
                                "2".to_string(),
                            ),
                            (
                                "GDAL_PAM_ENABLED".to_string(),
                                "NO".to_string(),
                            ),
                        ],
                    ),
                    allow_alphaband_as_mask: true,
                    retry: None,
                },
            ),
            cache_ttl: Some(CacheTtlSeconds::new(
                86400,
            )),
        };

        let mut iter = loading_info.info;
        assert_eq!(iter.next().unwrap().unwrap(), expected);
        assert!(iter.next().is_none());
    }

    /// Records the `bbox` parameter of every STAC search and answers with an error
    struct RecordingStac(std::sync::Arc<std::sync::Mutex<Vec<[f64; 4]>>>);

    impl httptest::responders::Responder for RecordingStac {
        fn respond<'a>(
            &mut self,
            request: &'a httptest::http::Request<httptest::bytes::Bytes>,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = httptest::http::Response<httptest::bytes::Bytes>>
                    + Send
                    + 'a,
            >,
        > {
            let query = request.uri().query().unwrap_or_default();
            let (_, bbox) = url::form_urlencoded::parse(query.as_bytes())
                .find(|(key, _)| key == "bbox")
                .expect("the search should have a bbox");
            let bbox: Vec<f64> = bbox.split(',').map(|n| n.parse().unwrap()).collect();
            self.0.lock().unwrap().push(bbox.try_into().unwrap());
            let response = httptest::http::Response::builder()
                .status(500)
                .body(httptest::bytes::Bytes::new())
                .expect("the headers are valid");
            Box::pin(async move { response })
        }
    }

    /// At an overview level, the GDAL source queries the pixels of its tiling grid, whose pixels
    /// are larger and whose origin is not the zone's (at level 4, 199 980 / 40 = 4999.5 pixels).
    /// The search still covers the queried area, not a shifted one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    #[serial_test::serial]
    async fn it_searches_the_area_of_a_query_at_overview_levels() {
        use geoengine_datatypes::dataset::{DataId, DatasetId, NamedData};
        use geoengine_datatypes::operations::reproject::ReprojectClipped;
        use geoengine_datatypes::primitives::BandSelection;
        use geoengine_datatypes::spatial_reference::{
            CoordinateProjection, DefaultCoordinateProjector,
        };
        use geoengine_datatypes::util::Identifier;
        use geoengine_datatypes::util::test::TestDefault;
        use geoengine_operators::engine::{
            MockExecutionContext, ProcessingGraphOperatorPath, RasterOperator,
        };
        use geoengine_operators::source::{GdalSource, GdalSourceParameters};

        let mock_server = httptest::Server::run();
        let recorded = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        mock_server.expect(
            Expectation::matching(request::path("/stac/collections/SENTINEL-2/items"))
                .times(..)
                .respond_with(RecordingStac(recorded.clone())),
        );
        let metadata = Sentinel2Metadata {
            stac_url: mock_server.url_str("/stac"),
            s3_url: format!("{}", mock_server.addr()),
            s3_use_https: false,
            s3_access_key: "ACCESS_KEY".to_string(),
            s3_secret_key: "SECRET_KEY".to_string(),
            product_band: Sentinel2ProductBand::L2A(L2ABand::B04),
            zone: UtmZone {
                zone: 32,
                direction: UtmZoneDirection::North,
            },
            gdal_config: vec![],
        };
        let projector = DefaultCoordinateProjector::from_known_srs(
            metadata.zone.spatial_reference(),
            SpatialReference::epsg_4326(),
        )
        .unwrap();
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = NamedData::with_system_name("sentinel2_b04");
        exe_ctx.add_meta_data(
            DataId::from(DatasetId::new()),
            name.clone(),
            Box::new(metadata),
        );

        for overview_level in [None, Some(1), Some(2), Some(4)] {
            let initialized = GdalSource {
                params: GdalSourceParameters {
                    data: name.clone(),
                    overview_level: overview_level.and_then(std::num::NonZeroU32::new),
                },
            }
            .typed()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();
            let produced = initialized
                .result_descriptor()
                .tiling_grid_definition()
                .tiling_geo_transform();
            let pixels = produced.spatial_to_grid_bounds(&SpatialPartition2D::new_unchecked(
                (482_500., 5_628_500.).into(),
                (483_500., 5_627_500.).into(),
            ));
            let area = produced.grid_to_spatial_bounds(&pixels);

            recorded.lock().unwrap().clear();
            // the failed search fails the query
            let processor = initialized.query_processor().unwrap().get_u16().unwrap();
            assert!(
                processor
                    .raster_query(
                        RasterQueryRectangle::new(
                            pixels,
                            TimeInterval::new_unchecked(
                                DateTime::parse_from_rfc3339("2020-07-01T12:00:00.000Z").unwrap(),
                                DateTime::parse_from_rfc3339("2020-07-03T12:00:00.000Z").unwrap(),
                            ),
                            BandSelection::first(),
                        ),
                        &query_ctx,
                    )
                    .await
                    .is_err()
            );

            // the area, grown to the native pixels of 10 m, and rounded outward to the 5 decimals of the bbox
            let native_pixel = 10.;
            let wgs84 = |grow: f64| {
                SpatialPartition2D::new_unchecked(
                    (area.upper_left().x - grow, area.upper_left().y + grow).into(),
                    (area.lower_right().x + grow, area.lower_right().y - grow).into(),
                )
                .as_bbox()
                .reproject_clipped(
                    &projector,
                    &geoengine_datatypes::spatial_reference::MixedCrsMetadataProvider::default(),
                )
                .unwrap()
                .unwrap()
            };
            let (outer, inner) = (wgs84(native_pixel), wgs84(0.));
            let digits = 1e-5;
            let recorded = recorded.lock().unwrap().clone();
            assert_eq!(recorded.len(), 1, "level {overview_level:?}: {recorded:?}");
            let [min_x, min_y, max_x, max_y] = recorded[0];
            assert!(
                outer.lower_left().x - digits <= min_x
                    && min_x <= inner.lower_left().x
                    && outer.lower_left().y - digits <= min_y
                    && min_y <= inner.lower_left().y
                    && inner.upper_right().x <= max_x
                    && max_x <= outer.upper_right().x + digits
                    && inner.upper_right().y <= max_y
                    && max_y <= outer.upper_right().y + digits,
                "level {overview_level:?}: searched {:?}, area between {inner:?} and {outer:?}",
                recorded[0]
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    #[serial_test::serial]
    async fn it_queries_an_empty_search_as_no_data() {
        use futures::StreamExt;
        use geoengine_datatypes::dataset::{DataId, DatasetId, NamedData};
        use geoengine_datatypes::primitives::BandSelection;
        use geoengine_datatypes::util::Identifier;
        use geoengine_datatypes::util::test::TestDefault;
        use geoengine_operators::engine::{
            MockExecutionContext, ProcessingGraphOperatorPath, RasterOperator,
        };
        use geoengine_operators::source::{GdalSource, GdalSourceParameters};

        let mock_server = httptest::Server::run();
        mock_server.expect(
            Expectation::matching(request::path("/stac/collections/SENTINEL-2/items"))
                .respond_with(
                    status_code(200)
                        .append_header("Content-Type", "application/json")
                        .body(r#"{"type":"FeatureCollection","features":[]}"#),
                ),
        );
        let metadata = Sentinel2Metadata {
            stac_url: mock_server.url_str("/stac"),
            s3_url: format!("{}", mock_server.addr()),
            s3_use_https: false,
            s3_access_key: "ACCESS_KEY".to_string(),
            s3_secret_key: "SECRET_KEY".to_string(),
            product_band: Sentinel2ProductBand::L2A(L2ABand::B04),
            zone: UtmZone {
                zone: 32,
                direction: UtmZoneDirection::North,
            },
            gdal_config: vec![],
        };
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = NamedData::with_system_name("sentinel2_b04");
        exe_ctx.add_meta_data(
            DataId::from(DatasetId::new()),
            name.clone(),
            Box::new(metadata),
        );

        let initialized = GdalSource {
            params: GdalSourceParameters {
                data: name,
                overview_level: None,
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap();
        // pixels inside the zone
        let pixels = initialized
            .result_descriptor()
            .tiling_grid_definition()
            .tiling_geo_transform()
            .spatial_to_grid_bounds(&SpatialPartition2D::new_unchecked(
                (482_500., 5_628_500.).into(),
                (483_500., 5_627_500.).into(),
            ));
        let processor = initialized.query_processor().unwrap().get_u16().unwrap();

        let time = TimeInterval::new_unchecked(
            DateTime::parse_from_rfc3339("2020-07-01T12:00:00.000Z").unwrap(),
            DateTime::parse_from_rfc3339("2020-07-03T12:00:00.000Z").unwrap(),
        );
        let tiles = processor
            .raster_query(
                RasterQueryRectangle::new(pixels, time, BandSelection::first()),
                &query_ctx,
            )
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;

        assert!(!tiles.is_empty());
        for tile in tiles {
            let tile = tile.unwrap();
            assert!(tile.is_empty());
            assert_eq!(tile.time, time);
        }
    }
}
