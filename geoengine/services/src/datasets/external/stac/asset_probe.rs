//! Reads the grid, data type, no-data value and CRS of a STAC asset from its file header.
//!
//! STAC catalogs often omit the projection and raster metadata of `NetCDF` assets
//! (no `proj:transform`, `proj:shape` or `data_type`, and `proj:code: null`), while GDAL reads
//! all of it from the file. The provider and the discovery use this probe to complete such
//! assets.
//!
//! The header is read by the native reader if it reads the file, else by the `gdalsource-process`
//! workers (`GdalRequest::Header`), like every other GDAL read, and kept in the header cache of
//! its `RasterIo`.

use geoengine_error::classified_error;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;

use geoengine_datatypes::primitives::{CacheHint, CacheTtlSeconds, Coordinate2D};
use geoengine_datatypes::raster::{GeoTransform, RasterDataType};
use geoengine_datatypes::spatial_reference::SpatialReference;
use geoengine_datatypes::util::NonZeroFiniteF64;
use geoengine_operators::source::gdal_read::{LevelReaders, file_id};
use geoengine_operators::source::gdal_worker_process::{
    GdalPoolDispatcher, GdalPoolReader, GdalProcessPool, RasterInfo, ReadStatusListener,
};
use geoengine_operators::source::level_reader::LevelReadError;
use geoengine_operators::source::native_read::USE_TILE_AS_BLOCK;
use geoengine_operators::source::{
    FileNotFoundHandling, GdalDatasetGeoTransform, GdalDatasetParameters, RasterIo,
};
use snafu::{OptionExt, ResultExt};

use super::StacProviderS3Config;
use super::common;

/// The grid and band metadata of the first band of an asset file.
#[derive(Debug, Clone, PartialEq)]
pub struct AssetProbe {
    /// The geo transform exactly as GDAL reports it, so tiles match what the GDAL source reads.
    pub geo_transform: GeoTransform,
    pub width: NonZeroUsize,
    pub height: NonZeroUsize,
    pub data_type: RasterDataType,
    pub no_data_value: Option<f64>,
    /// `None` if the file declares no CRS.
    pub spatial_reference: Option<SpatialReference>,
}

#[classified_error(module = error)]
pub enum AssetProbeError {
    #[error(
        external,
        internal_message,
        caused_by,
        "Could not read the header of {}: {source}",
        path.display()
    )]
    Read {
        path: PathBuf,
        source: LevelReadError,
    },
    #[error(external, internal_message, "{} does not exist", path.display())]
    Missing { path: PathBuf },
    #[error(external, internal_message, "{} has no geo transform", path.display())]
    NoGeoTransform { path: PathBuf },
    #[error(
        external,
        internal_message,
        caused_by,
        "{} has an invalid geo transform: {source}",
        path.display()
    )]
    GeoTransform {
        path: PathBuf,
        source: geoengine_datatypes::error::Error,
    },
    #[error(external, internal_message, "{} has no raster band", path.display())]
    NoBand { path: PathBuf },
    #[error(external, internal_message, "{} has a raster without pixels", path.display())]
    NoPixels { path: PathBuf },
}

impl AssetProbeError {
    /// Whether the header could not be read because the environment does not allow the
    /// `userfaultfd` syscall, which the GDAL netCDF driver needs for remote files.
    #[cfg(test)]
    pub fn is_userfaultfd_unavailable(&self) -> bool {
        use geoengine_operators::source::gdal_worker_process::GdalProcessPoolError;
        use geoengine_operators::source::gdal_worker_process::process_common::{
            IpcProcessError, IpcProcessGdalErrorKind,
        };
        matches!(
            self,
            Self::Read {
                source: LevelReadError::Workers {
                    source: GdalProcessPoolError::IpcProcessError {
                        source: IpcProcessError::GdalError {
                            kind: IpcProcessGdalErrorKind::UserfaultfdUnavailable,
                            ..
                        }
                    }
                },
                ..
            }
        )
    }
}

/// Reads asset headers with the native reader where it can, else through the GDAL worker pool.
#[derive(Debug, Clone)]
pub struct AssetProber {
    pool: Arc<GdalProcessPool>,
    /// the native reader and the cache of probed headers, shared with the tiles of the server's
    /// queries if it is the server's
    io: RasterIo,
}

impl AssetProber {
    pub fn new(pool: Arc<GdalProcessPool>) -> Self {
        Self {
            pool,
            io: RasterIo::default(),
        }
    }

    /// Reads the headers the native reader of `raster_io` reads with it, and only the others
    /// with the GDAL workers, and caches probed headers in its header cache. Without it the
    /// prober has a cache of its own and no native reader.
    #[must_use]
    pub fn with_raster_io(mut self, raster_io: &RasterIo) -> Self {
        self.io = raster_io.clone();
        self
    }

    /// The cache of the probed headers.
    #[cfg(test)]
    pub(super) fn headers(&self) -> &geoengine_operators::source::level_reader::HeaderCache {
        &self.io.headers
    }

    /// Reads the header of the asset at `file_path` (`http(s)://`, `s3://` or a local path) with
    /// the S3 credentials of the provider. Rate limits of the read are reported to `listener`,
    /// e.g. the one of the query that needs the asset.
    ///
    /// The header stays in the header cache for `cache_ttl`. Without a TTL, the file is
    /// read again on every call, like the search results that are not cached either.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or its first band has no supported data type
    /// or no valid geo transform.
    pub async fn probe(
        &self,
        file_path: PathBuf,
        s3_config: Option<&StacProviderS3Config>,
        cache_ttl: Option<CacheTtlSeconds>,
        listener: Arc<dyn ReadStatusListener>,
    ) -> Result<AssetProbe, AssetProbeError> {
        let params = header_params(file_path.clone(), s3_config);
        let reader = GdalPoolReader::from(
            GdalPoolDispatcher::new(self.pool.clone()).with_read_status_listener(listener.clone()),
        );
        // the placeholder grid is the same for every probe of the file, so the parameters
        // identify the file and its options
        let cache_key = file_id(&params);

        let info = match self.io.headers.get(&cache_key) {
            Some(header) => header.info,
            None => {
                let readers = LevelReaders::new(reader.clone(), self.io.native.clone(), listener);
                let header = readers
                    .raster_info_with_georeference(&params)
                    .await
                    .context(error::Read { path: &file_path })?
                    .context(error::Missing { path: &file_path })?;
                let info = header.info.clone();
                if let Some(ttl) = cache_ttl {
                    self.io
                        .headers
                        .put(cache_key, header, CacheHint::seconds(ttl.seconds()));
                }
                info
            }
        };

        asset_probe_from_raster_info(&info, file_path)
    }

    /// Caches the probed header of the file that `tile_params` read also under the key of
    /// `tile_params`, which the block reader looks it up by, so the first tile of the file does
    /// not read its header again.
    ///
    /// Only if the header is cached for `cache_ttl` and describes what `tile_params` read: band
    /// 1 of the file, opened with the same options as the probe.
    pub fn cache_header_for_tile(
        &self,
        tile_params: &GdalDatasetParameters,
        s3_config: Option<&StacProviderS3Config>,
        cache_ttl: Option<CacheTtlSeconds>,
    ) {
        let Some(ttl) = cache_ttl else {
            return;
        };
        let probe_params = header_params(tile_params.file_path.clone(), s3_config);
        if tile_params.rasterband_channel != probe_params.rasterband_channel
            || tile_params.gdal_open_options != probe_params.gdal_open_options
            || tile_params.gdal_config_options != probe_params.gdal_config_options
        {
            return;
        }
        // with who read it, who then reads the tile's file; not over the workers' header that a
        // refusal of the native reader cached for the tile
        let tile_key = file_id(tile_params);
        if self.io.headers.gdal_header(&tile_key).is_some() {
            return;
        }
        if let Some(header) = self.io.headers.get(&file_id(&probe_params)) {
            self.io
                .headers
                .put(tile_key, header, CacheHint::seconds(ttl.seconds()));
        }
    }
}

/// Parameters that read only the header of band 1 of `file_path`. The worker does not use the
/// grid of a header read, so it is a placeholder.
fn header_params(
    file_path: PathBuf,
    s3_config: Option<&StacProviderS3Config>,
) -> GdalDatasetParameters {
    let unit = NonZeroFiniteF64::new_unchecked(1.);
    let gdal_config_options =
        common::gdal_config_options_for_file_path(&file_path, s3_config, None);
    // as the provider opens JPEG 2000, so the native reader reads it and tiles share the header
    let gdal_open_options = file_path
        .extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("jp2"))
        .then(|| vec![USE_TILE_AS_BLOCK.to_string()]);
    GdalDatasetParameters {
        file_path,
        rasterband_channel: 1,
        geo_transform: GdalDatasetGeoTransform {
            origin_coordinate: Coordinate2D::new(0., 0.),
            x_pixel_size: unit,
            y_pixel_size: -unit,
        },
        width: 1,
        height: 1,
        file_not_found_handling: FileNotFoundHandling::Error,
        no_data_value: None,
        properties_mapping: None,
        gdal_open_options,
        gdal_config_options,
        allow_alphaband_as_mask: false,
        retry: None,
    }
}

fn asset_probe_from_raster_info(
    info: &RasterInfo,
    path: PathBuf,
) -> Result<AssetProbe, AssetProbeError> {
    let full_resolution = info.levels.first().context(error::NoBand { path: &path })?;
    let width =
        NonZeroUsize::new(full_resolution.size_x).context(error::NoPixels { path: &path })?;
    let height =
        NonZeroUsize::new(full_resolution.size_y).context(error::NoPixels { path: &path })?;
    let geo_transform = info
        .geo_transform
        .context(error::NoGeoTransform { path: &path })?;
    let geo_transform = GeoTransform::new(
        geo_transform.origin_coordinate,
        geo_transform.x_pixel_size.get(),
        geo_transform.y_pixel_size.get(),
    )
    .context(error::GeoTransform { path })?;

    Ok(AssetProbe {
        geo_transform,
        width,
        height,
        data_type: info.data_type,
        no_data_value: info.no_data_value,
        spatial_reference: info.spatial_reference.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::tests::gdal_process_pool_with_workers;
    use float_cmp::assert_approx_eq;
    use geoengine_operators::source::gdal_worker_process::noop_read_status_listener;
    use geoengine_operators::source::gdal_worker_process::process_common::{
        IpcProcessError, IpcProcessGdalErrorKind,
    };

    /// A COG and JPEG 2000 files with a `GMLJP2` or `GeoJP2` box are probed natively, without
    /// workers, as the workers probe them, also in a reference system that lists northing first.
    #[tokio::test]
    async fn it_probes_cogs_and_jpeg_2000_without_workers_where_it_reads_the_georeference() {
        use crate::config::{NativeRasterReader, get_config_element};
        use crate::util::tests::gdal_process_pool_without_workers;
        use geoengine_operators::source::native_read::NativeFormat;

        let directory = tempfile::tempdir().unwrap();
        let write_jp2 = |name: &str, epsg: u32, boxes: [&str; 2]| {
            let jp2 = directory.path().join(name);
            let mut dataset = gdal::DriverManager::get_driver_by_name("MEM")
                .unwrap()
                .create_with_band_type::<u16, _>("", 256, 256, 1)
                .unwrap();
            dataset
                .set_geo_transform(&[399_960., 10., 0., 5_900_040., 0., -10.])
                .unwrap();
            dataset
                .set_spatial_ref(&gdal::spatial_ref::SpatialRef::from_epsg(epsg).unwrap())
                .unwrap();
            let options = gdal::raster::RasterCreationOptions::from_iter([
                boxes[0].to_string(),
                boxes[1].to_string(),
                "BLOCKXSIZE=128".to_string(),
                "BLOCKYSIZE=128".to_string(),
                // the 5/3 wavelet, as j2k-native refuses the 9/7 one
                "REVERSIBLE=YES".to_string(),
                "QUALITY=100".to_string(),
            ]);
            let driver = gdal::DriverManager::get_driver_by_name("JP2OpenJPEG").unwrap();
            dataset.create_copy(&driver, &jp2, &options).unwrap();
            jp2
        };
        let mut settings = get_config_element::<NativeRasterReader>().unwrap();
        settings.formats = vec![NativeFormat::Tif, NativeFormat::Jp2];
        settings.local_files = true;
        let native = settings.reader(&Default::default());

        let gml = ["GMLJP2=YES", "GeoJP2=NO"];
        for (file_path, epsg) in [
            (
                crate::test_data!("raster/cloud_optimized_geotiff_from_stream_compressed.tiff")
                    .to_path_buf(),
                4326,
            ),
            (write_jp2("utm.jp2", 32632, gml), 32632),
            (write_jp2("laea.jp2", 3035, gml), 3035),
            (
                write_jp2("geojp2.jp2", 3035, ["GMLJP2=NO", "GeoJP2=YES"]),
                3035,
            ),
        ] {
            let probe = |prober: AssetProber| {
                let file_path = file_path.clone();
                async move {
                    let ttl = Some(CacheTtlSeconds::new(60));
                    let probe = prober
                        .probe(file_path.clone(), None, ttl, noop_read_status_listener())
                        .await
                        .unwrap();
                    let key = file_id(&header_params(file_path, None));
                    let cached = prober.headers().get(&key).unwrap();
                    (probe, cached.reader.is_native())
                }
            };
            let pool = gdal_process_pool_without_workers();
            let (natively, read_natively) = probe(AssetProber::new(pool).with_raster_io(
                &geoengine_operators::source::RasterIo {
                    native: native.clone(),
                    ..Default::default()
                },
            ))
            .await;
            // the header is cached with who read it, who then reads the file's tiles
            assert!(read_natively, "{}", file_path.display());
            let (with_gdal, _) = probe(AssetProber::new(gdal_process_pool_with_workers(1))).await;

            assert_eq!(natively, with_gdal, "{}", file_path.display());
            assert_eq!(
                natively.spatial_reference,
                Some(SpatialReference::new(
                    geoengine_datatypes::spatial_reference::SpatialReferenceAuthority::Epsg,
                    epsg
                ))
            );
        }
    }

    /// A JPEG 2000 file whose georeference only GDAL reads is probed with the georeference as the
    /// workers read it, and its tiles stay with the native reader. A file without any
    /// georeference costs one header read of the workers and fails as before.
    #[tokio::test]
    async fn it_probes_jpeg_2000_with_the_georeference_of_the_workers_where_it_reads_none() {
        use crate::config::{NativeRasterReader, get_config_element};
        use geoengine_operators::source::native_read::NativeFormat;

        let directory = tempfile::tempdir().unwrap();
        // the 5/3 wavelet, as j2k-native refuses the 9/7 one
        let write = |name: &str, codec: &str| {
            let path = directory.path().join(name);
            let dataset = gdal::DriverManager::get_driver_by_name("MEM")
                .unwrap()
                .create_with_band_type::<u8, _>("", 20, 20, 1)
                .unwrap();
            let options = gdal::raster::RasterCreationOptions::from_iter(
                [codec, "REVERSIBLE=YES", "QUALITY=100"].map(str::to_string),
            );
            let driver = gdal::DriverManager::get_driver_by_name("JP2OpenJPEG").unwrap();
            dataset.create_copy(&driver, &path, &options).unwrap();
            path
        };
        let without_georeference = write("plain.jp2", "CODEC=JP2");
        // GDAL reads its GMLJP2 box, the native reader does not; its codestream (20 by 20 bytes,
        // as the file's header says) of the 9/7 wavelet is replaced by one of the 5/3 wavelet
        let mut file = std::fs::read(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
            "../raster-reader/test_data/gdal_autotest/files/gdrivers/data/jpeg2000/\
             gmljp2_epsg3035_easting_northing.jp2",
        ))
        .unwrap();
        // A comment of the alternate offset vector order in place of one of the same length,
        // which the native reader refuses. GDAL follows it only where it swaps the axes, which it
        // does not for these, named easting and northing.
        let comment = b"first axis easting: urn:ogc:def:axis-name:EPSG::3035";
        let alt_order = b"GDAL_JP2K_ALT_OFFSETVECTOR_ORDER=TRUE";
        let at = file
            .windows(comment.len())
            .position(|w| w == comment)
            .unwrap();
        file[at..at + comment.len()].fill(b' ');
        file[at..at + alt_order.len()].copy_from_slice(alt_order);
        let codestream = std::fs::read(write("plain.j2k", "CODEC=J2K")).unwrap();
        let jp2c = file.windows(4).position(|w| w == b"jp2c").unwrap() - 4;
        file.truncate(jp2c);
        file.extend(u32::try_from(8 + codestream.len()).unwrap().to_be_bytes());
        file.extend(b"jp2c");
        file.extend(codestream);
        let only_gdal = directory.path().join("gmljp2.jp2");
        std::fs::write(&only_gdal, file).unwrap();
        let mut settings = get_config_element::<NativeRasterReader>().unwrap();
        settings.formats = vec![NativeFormat::Jp2];
        settings.local_files = true;
        let ttl = Some(CacheTtlSeconds::new(60));
        let with_native = |pool| {
            AssetProber::new(pool).with_raster_io(&geoengine_operators::source::RasterIo {
                native: settings.reader(&Default::default()),
                ..Default::default()
            })
        };

        let pool = gdal_process_pool_with_workers(1);
        let prober = with_native(pool.clone());
        let probe = prober
            .probe(only_gdal.clone(), None, ttl, noop_read_status_listener())
            .await
            .unwrap();
        let with_gdal = AssetProber::new(gdal_process_pool_with_workers(1))
            .probe(only_gdal.clone(), None, ttl, noop_read_status_listener())
            .await
            .unwrap();
        assert_eq!(probe, with_gdal);
        assert_eq!(
            probe.spatial_reference,
            Some(SpatialReference::new(
                geoengine_datatypes::spatial_reference::SpatialReferenceAuthority::Epsg,
                3035
            ))
        );
        let cached = prober
            .headers()
            .get(&file_id(&header_params(only_gdal, None)))
            .unwrap();
        assert!(cached.reader.is_native(), "the tiles are read natively");
        assert_eq!(pool.request_stats().headers, 1);

        let pool = gdal_process_pool_with_workers(1);
        let probe = with_native(pool.clone())
            .probe(without_georeference, None, ttl, noop_read_status_listener())
            .await;
        assert!(
            matches!(probe, Err(AssetProbeError::NoGeoTransform { .. })),
            "{probe:?}"
        );
        assert_eq!(pool.request_stats().headers, 1);
    }

    #[tokio::test]
    async fn it_probes_a_netcdf_asset() {
        let pool = gdal_process_pool_with_workers(1);
        let prober = AssetProber::new(pool.clone());
        let file_path = crate::test_data!("raster/netcdf_stac/s3_syn_v10_ndvi.nc").to_path_buf();

        let probe = prober
            .probe(
                file_path.clone(),
                None,
                Some(CacheTtlSeconds::new(60)),
                noop_read_status_listener(),
            )
            .await
            .unwrap();

        assert_eq!(probe.data_type, RasterDataType::U8);
        assert_eq!(probe.spatial_reference, Some(SpatialReference::epsg_4326()));
        assert_eq!(probe.no_data_value, Some(255.));
        assert_eq!((probe.width.get(), probe.height.get()), (16, 8));
        // GDAL derives the pixel size from the coordinate vectors, rounded to 15 digits
        assert_approx_eq!(
            f64,
            probe.geo_transform.x_pixel_size().get(),
            0.008_928_571_428_571,
            epsilon = 1e-15
        );
        assert_approx_eq!(
            f64,
            probe.geo_transform.y_pixel_size().get(),
            -0.008_928_571_428_571,
            epsilon = 1e-15
        );
        assert_approx_eq!(
            f64,
            probe.geo_transform.origin_coordinate().x,
            -10.995_535_714_285_715,
            epsilon = 1e-12
        );
        assert_approx_eq!(
            f64,
            probe.geo_transform.origin_coordinate().y,
            75.004_464_285_714_29,
            epsilon = 1e-12
        );

        // the second probe comes from the header cache
        let cached = prober
            .probe(
                file_path,
                None,
                Some(CacheTtlSeconds::new(60)),
                noop_read_status_listener(),
            )
            .await
            .unwrap();
        assert_eq!(cached, probe);
        assert_eq!(pool.request_stats().headers, 1);
    }

    /// The probed header is not copied over the workers' header that a refusal of the native
    /// reader cached for the tile, which the tile would else refuse once more.
    #[tokio::test]
    async fn it_does_not_copy_the_probed_header_over_the_workers_header_of_a_tile() {
        use crate::util::tests::gdal_process_pool_without_workers;
        use geoengine_operators::source::level_reader::{HeaderReader, ReadHeader};

        let prober = AssetProber::new(gdal_process_pool_without_workers());
        let header = |no_data_value| ReadHeader {
            info: RasterInfo {
                data_type: RasterDataType::U8,
                spatial_reference:
                    geoengine_datatypes::spatial_reference::SpatialReferenceOption::Unreferenced,
                geo_transform: None,
                no_data_value: Some(no_data_value),
                levels: vec![],
            },
            reader: HeaderReader::Gdal,
        };
        let probe_params = header_params("/a.tif".into(), None);
        let mut tile_params = probe_params.clone();
        tile_params.no_data_value = Some(9.);
        let ttl = Some(CacheTtlSeconds::new(60));
        let hint = CacheHint::seconds(60);
        prober
            .headers()
            .put(file_id(&probe_params), header(1.), hint);

        prober.cache_header_for_tile(&tile_params, None, ttl);
        let cached = |prober: &AssetProber| {
            let header = prober.headers().get(&file_id(&tile_params)).unwrap();
            header.info.no_data_value
        };
        assert_eq!(cached(&prober), Some(1.));

        prober
            .headers()
            .put(file_id(&tile_params), header(2.), hint);
        prober.cache_header_for_tile(&tile_params, None, ttl);
        assert_eq!(cached(&prober), Some(2.));
    }

    #[tokio::test]
    async fn it_reads_the_header_again_without_a_cache_ttl() {
        let pool = gdal_process_pool_with_workers(1);
        let prober = AssetProber::new(pool.clone());
        let file_path = crate::test_data!("raster/netcdf_stac/s3_syn_v10_ndvi.nc").to_path_buf();

        prober
            .probe(file_path.clone(), None, None, noop_read_status_listener())
            .await
            .unwrap();
        prober
            .probe(file_path, None, None, noop_read_status_listener())
            .await
            .unwrap();

        assert_eq!(pool.request_stats().headers, 2);
    }

    /// Records the rate limits that a [`ReadStatusListener`] hears of.
    #[derive(Default)]
    struct RecordingListener(std::sync::Mutex<Vec<u16>>);

    impl ReadStatusListener for RecordingListener {
        fn read_throttled(
            &self,
            _read: geoengine_operators::source::gdal_worker_process::ReadId,
            throttle: geoengine_operators::source::gdal_worker_process::ObservedThrottle,
            _first: bool,
        ) {
            self.0.lock().unwrap().push(throttle.event.http_status);
        }

        fn throttled_read_ended(
            &self,
            _read: geoengine_operators::source::gdal_worker_process::ReadId,
        ) {
        }
    }

    #[tokio::test]
    async fn it_reports_the_rate_limits_of_a_probe_to_the_listener() {
        use geoengine_operators::source::gdal_worker_process::WorkerConfig;
        use httptest::{Expectation, Server, cycle, matchers::request, responders::status_code};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("asset.tif");
        {
            let driver = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
            let mut dataset = driver
                .create_with_band_type::<u8, _>(&path, 1, 1, 1)
                .unwrap();
            dataset
                .set_geo_transform(&[0., 1., 0., 0., 0., -1.])
                .unwrap();
            dataset.flush_cache().unwrap();
        }
        let bytes = std::fs::read(path).unwrap();
        let server = Server::run();
        let ok_head = || status_code(200).insert_header("Content-Length", bytes.len().to_string());
        server.expect(
            Expectation::matching(request::method_path("HEAD", "/asset.tif"))
                .times(1..)
                .respond_with(cycle![
                    status_code(429),
                    ok_head(),
                    ok_head(),
                    ok_head(),
                    ok_head(),
                    ok_head(),
                ]),
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/asset.tif"))
                .times(0..)
                .respond_with(status_code(200).body(bytes.clone())),
        );
        // GDAL retries the request, as with `GDAL_HTTP_MAX_RETRY` of `Settings-default.toml`
        let prober = AssetProber::new(GdalProcessPool::new(
            1,
            1,
            1,
            WorkerConfig {
                gdal_config_options: Some(vec![
                    ("GDAL_HTTP_MAX_RETRY".into(), "3".into()),
                    ("GDAL_HTTP_RETRY_DELAY".into(), "0.01".into()),
                ]),
                ..WorkerConfig::default()
            },
        ));
        let listener = Arc::new(RecordingListener::default());

        let probe = prober
            .probe(
                PathBuf::from(server.url_str("/asset.tif")),
                None,
                None,
                listener.clone(),
            )
            .await;

        assert!(
            probe.is_ok(),
            "the probe waits for the rate limit: {probe:?}"
        );
        assert_eq!(listener.0.lock().unwrap().first(), Some(&429));
    }

    #[test]
    fn it_recognizes_a_missing_userfaultfd() {
        let error = AssetProbeError::Read {
            path: PathBuf::from("https://example.com/NDVI.nc"),
            source: geoengine_operators::source::gdal_worker_process::GdalProcessPoolError::IpcProcessError {
                source: IpcProcessError::GdalError {
                    kind: IpcProcessGdalErrorKind::UserfaultfdUnavailable,
                    details: "requires Linux userfaultfd".to_string(),
                },
            }
            .into(),
        };
        assert!(error.is_userfaultfd_unavailable());
        assert!(format!("{error:?}").contains("seccomp"));
    }
}
