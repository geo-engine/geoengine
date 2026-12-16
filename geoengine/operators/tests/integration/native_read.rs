//! The tracing of the native raster reader. Here and not among the unit tests: tracing caches per
//! call site whether a span is enabled, for the whole process, and in the unit test binary other
//! tests reach the reader's call sites without a subscriber.

use geoengine_datatypes::raster::GridBoundingBox2D;
use geoengine_datatypes::test_data;
use geoengine_datatypes::util::NonZeroFiniteF64;
use geoengine_operators::source::gdal_worker_process::{
    FileNotFoundHandling, GdalDatasetGeoTransform, GdalDatasetParameters,
};
use geoengine_operators::source::native_read::{
    ByteSourceConfig, Fetch, HeaderLimits, Jp2Decoder, Jp2Decoding, NativeFormat,
    NativeRasterReader, NativeReaderConfig, PacePer, RasterStoreConfig, Retries,
};
use geoengine_raster_reader::test_server::RangeServer;
use std::num::{NonZeroU16, NonZeroUsize};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What the tracing subscriber of a test wrote.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("no writer should panic while it holds the lock")
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn config() -> NativeReaderConfig {
    const MIB: u64 = 1024 * 1024;
    NativeReaderConfig {
        formats: vec![NativeFormat::Tif],
        store: RasterStoreConfig {
            bytes: ByteSourceConfig {
                chunk_size: 64 * 1024,
                merge_gap: 64 * 1024,
                max_request_size: 16 * MIB,
                cache_size: 100 * MIB,
                connections_per_host: NonZeroUsize::new(8).expect("8 should not be zero"),
                pace_per: PacePer::Credentials,
                max_bytes_in_flight: 256 * MIB,
                max_bytes_per_read: 256 * MIB,
                version_check: Duration::from_secs(60),
                idle_host: Duration::from_secs(3600),
                retries: Retries {
                    max: 3,
                    timeout: Duration::from_secs(30),
                    rate_limit_timeout: Duration::from_secs(10),
                    rate_limit_pause: Duration::from_millis(50),
                },
            },
            cog: Fetch {
                open_bytes: 64 * 1024,
                miss_bytes: 64 * 1024,
            },
            jp2: Fetch {
                open_bytes: 64 * 1024,
                miss_bytes: 64 * 1024,
            },
            limits: HeaderLimits {
                max_block_pixels: 4096 * 4096,
                max_decoded_bytes_per_read: 512 * MIB,
                max_header_values: 1024 * 1024,
            },
            header_cache_bytes: 64 << 20,
            decode_threads: 0,
            jp2_decoded_tiles_bytes: 64 << 20,
            cog_decoded_blocks_bytes: 64 << 20,
        },
        jp2_decoding: Jp2Decoding {
            decoder: Jp2Decoder::OpenJpeg,
            threads: NonZeroU16::MIN,
            trusted_hosts: Vec::new(),
        },
        fallback_ttl: Duration::from_secs(60),
        remembered_files: 4096,
        local_files: false,
        retry: geoengine_operators::source::gdal_worker_process::WorkerRetryConfig::default()
            .backoff(),
    }
}

/// The parameters of a remote file of 600 by 600 pixels.
fn remote(url: &str) -> GdalDatasetParameters {
    GdalDatasetParameters {
        file_path: url.into(),
        rasterband_channel: 1,
        geo_transform: GdalDatasetGeoTransform {
            origin_coordinate: (-10., 80.).into(),
            x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
            y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
        },
        width: 600,
        height: 600,
        file_not_found_handling: FileNotFoundHandling::NoData,
        no_data_value: None,
        properties_mapping: None,
        gdal_open_options: None,
        // without it, GDAL looks for files next to a remote file, and the reader leaves it to GDAL
        gdal_config_options: Some(vec![(
            "GDAL_DISABLE_READDIR_ON_OPEN".to_string(),
            "EMPTY_DIR".to_string(),
        )]),
        allow_alphaband_as_mask: true,
        retry: None,
    }
}

/// A native read is a span with what it cost, and its requests and decodes are spans below it,
/// so a trace of a query shows where the time of a read went.
#[tokio::test]
async fn it_reports_reads_requests_and_decodes_as_spans() {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::CLOSE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let server = RangeServer::start(test_data!("raster").into(), Duration::ZERO);
    let params = remote(&server.url("cloud_optimized_geotiff_from_stream_compressed.tiff"));
    let reader = NativeRasterReader::new(&config());
    let target = reader.target(&params).unwrap();
    let header = reader.raster_info(&target, &params).await.unwrap();
    let header = header.unwrap();
    let window = GridBoundingBox2D::new([0, 0], [255, 255]).unwrap();
    let read = reader
        .read_level::<u8>(&target, &params, NonZeroUsize::MIN, window)
        .await
        .unwrap();
    assert!(read.is_some() && !header.levels.is_empty());

    let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    // the lines that close a span, as (the span's name, the line)
    let closed: Vec<(&str, &str)> = log
        .lines()
        .filter(|line| line.contains("close time.busy"))
        .filter_map(|line| {
            let spans = line.split(": geoengine_").next()?;
            let innermost = spans.rsplit("}:").next()?.split('{').next()?;
            Some((innermost.rsplit(' ').next()?, line))
        })
        .collect();
    let count = |span: &str| closed.iter().filter(|(name, _)| *name == span).count();
    assert_eq!(count("native_raster_read_header"), 1, "{log}");
    // The read's span is checked by its event, which prints the span's fields. Its own close
    // line is missing here: the decode span closes on a blocking thread, where this test's
    // thread-local subscriber is not the default, and tracing releases the parent there. A
    // server has one global subscriber.
    let read = log
        .lines()
        .find(|line| line.contains("native read"))
        .unwrap();
    let fields = read.split("}: native_raster_read: ").next().unwrap();
    for field in [
        "native_raster_read{",
        "band=1",
        "level=0",
        "blocks=1",
        "requests=1",
    ] {
        assert!(fields.contains(field), "{field} in {fields}");
    }
    for field in [
        "bytes=",
        "joined_requests=",
        "joined_bytes=",
        "cached_chunks=",
        "shared_chunks=",
    ] {
        assert!(fields.contains(field), "{field} in {fields}");
    }
    assert!(count("raster_reader_request") >= 2, "{log}");
    assert!(count("raster_reader_decode") >= 1, "{log}");
    for (name, line) in &closed {
        if name.starts_with("raster_reader_") {
            assert!(
                line.contains("native_raster_read"),
                "a child of a read: {line}"
            );
            assert!(line.contains("wait_ms="), "{line}");
        }
    }
}
