use gdal::raster::GdalType;
use geoengine_datatypes::raster::Pixel;
use geoengine_operators::source::gdal_worker_process::{
    GdalDatasetParameters,
    process_common::{
        GdalHeaderKind, GdalIpcBytePayload, GdalIpcMdBytePayload, GdalReadAdvise, GdalReadKind,
        GdalRequest, HandedBackRead, IpcChannelMessagePayload, IpcChannelResult, IpcProcessError,
        WorkerRequest, WorkerResponse,
    },
    process_impl::{GdalDatasetHolder, GdalHandling, WorkerRetryConfig, setup_client},
    process_runtime::{Token, exit_with_error, run_helper_process},
    throttle::set_throttle_reporter,
};
use geoengine_operators::util::retry::{RetryOutcome, RetryProgress};
use ipc_channel::ipc::IpcSender;
use num::FromPrimitive;
use std::num::NonZeroUsize;

fn main() {
    run_helper_process("gdalsource-process", |token, config| {
        run(token, config.retry);
    });
}

fn handle_request(
    IpcChannelMessagePayload {
        dataset_params,
        read_id: _,
        request,
    }: IpcChannelMessagePayload,
    retry: Option<RetryProgress>,
    dataset_cache: &mut GdalDatasetHolder,
    sender: &IpcSender<WorkerResponse>,
) -> Result<(), IpcProcessError> {
    match request {
        GdalRequest::Read {
            read_advise,
            data_type,
            level_factor,
            kind,
        } => raster_type_dispatch(
            &dataset_params,
            read_advise,
            data_type,
            level_factor,
            kind,
            retry,
            dataset_cache,
            sender,
        ),
        GdalRequest::Header(GdalHeaderKind::Raster) => {
            let outcome =
                GdalHandling::load_raster_info_resumable(dataset_cache, &dataset_params, retry);
            send_outcome(
                map_done(outcome, |info| Ok(IpcChannelResult::RasterInfo(info))),
                sender,
            )
        }
        GdalRequest::Header(GdalHeaderKind::MdArray { group, array_name }) => {
            let outcome = GdalHandling::load_md_array_info_resumable(
                dataset_cache,
                &dataset_params,
                group.as_deref(),
                &array_name,
                retry,
            );
            send_outcome(
                map_done(outcome, |info| Ok(IpcChannelResult::MdArrayInfo(info))),
                sender,
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn raster_type_dispatch(
    dataset_params: &GdalDatasetParameters,
    read_advise: GdalReadAdvise,
    data_type: geoengine_datatypes::raster::RasterDataType,
    level_factor: Option<NonZeroUsize>,
    kind: GdalReadKind,
    retry: Option<RetryProgress>,
    dataset_cache: &mut GdalDatasetHolder,
    sender: &IpcSender<WorkerResponse>,
) -> Result<(), IpcProcessError> {
    use geoengine_datatypes::raster::RasterDataType as T;
    macro_rules! dispatch {
        ($t:ty) => {
            read_and_send::<$t>(
                dataset_params,
                read_advise,
                level_factor,
                kind,
                retry,
                dataset_cache,
                sender,
            )
        };
    }
    match data_type {
        T::U8 => dispatch!(u8),
        T::U16 => dispatch!(u16),
        T::U32 => dispatch!(u32),
        T::U64 => dispatch!(u64),
        T::I8 => dispatch!(i8),
        T::I16 => dispatch!(i16),
        T::I32 => dispatch!(i32),
        T::I64 => dispatch!(i64),
        T::F32 => dispatch!(f32),
        T::F64 => dispatch!(f64),
    }
}

fn run(token: Token, retry: WorkerRetryConfig) {
    let (sender, receiver) = match setup_client::<WorkerRequest, WorkerResponse>(token) {
        Ok(pair) => pair,
        Err(err) => exit_with_error(err),
    };

    // GDAL reports rate limits from any of its threads while a read runs, before its result
    let throttle_sender = sender.clone();
    set_throttle_reporter(move |event| {
        if let Err(err) = throttle_sender.send(WorkerResponse::Throttled(event)) {
            tracing::debug!("Failed to report a rate limited request: {err:?}");
        }
    });

    let mut dataset_cache = GdalDatasetHolder::new(retry);

    // Loop runs indefinitely, reusing the process and its GDAL dataset cache
    while let Ok(message) = receiver.recv() {
        let (payload, retry) = match message {
            WorkerRequest::Read { message, retry } => (message.0, retry),
            WorkerRequest::ClearCaches => {
                dataset_cache.clear_caches();
                if sender.send(WorkerResponse::CachesCleared).is_err() {
                    break;
                }
                continue;
            }
        };

        let _span = tracing::debug_span!(
            "gdal_worker_read_tile",
            read_id = payload.read_id.as_deref().unwrap_or(""),
            dataset = %payload.dataset_params.file_path.display(),
            band = payload.dataset_params.rasterband_channel,
        )
        .entered();

        // If helper returns an error, it means the underlying IPC channel is completely broken
        if let Err(err) = handle_request(payload, retry, &mut dataset_cache, &sender) {
            tracing::error!("Fatal IPC channel error: {err:?}. Exiting worker thread.");
            break;
        }
    }
}

fn read_and_send<T: GdalType + Pixel + FromPrimitive>(
    dataset_params: &GdalDatasetParameters,
    read_advise: GdalReadAdvise,
    level_factor: Option<NonZeroUsize>,
    kind: GdalReadKind,
    retry: Option<RetryProgress>,
    dataset_cache: &mut GdalDatasetHolder,
    sender: &IpcSender<WorkerResponse>,
) -> Result<(), IpcProcessError> {
    let outcome = match kind {
        GdalReadKind::Raster => map_done(
            GdalHandling::load_tile_data_resumable::<T>(
                dataset_cache,
                dataset_params,
                read_advise,
                level_factor,
                retry,
            ),
            |payload| {
                GdalIpcBytePayload::try_from(payload)
                    .map(IpcChannelResult::Raster)
                    .map_err(Into::into)
            },
        ),
        // MD arrays have no levels
        GdalReadKind::MdArray { .. } if level_factor.is_some() => {
            RetryOutcome::Done(Err(IpcProcessError::IpcOther {
                msg: "an MD array read cannot read an overview level".to_string(),
            }))
        }
        GdalReadKind::MdArray {
            group,
            array_name,
            z_index,
            axis_mapping,
        } => map_done(
            GdalHandling::load_md_tile_data_resumable::<T>(
                dataset_cache,
                dataset_params,
                read_advise,
                group.as_deref(),
                &array_name,
                z_index,
                &axis_mapping,
                retry,
            ),
            |payload| {
                GdalIpcMdBytePayload::try_from(payload)
                    .map(IpcChannelResult::MdSlice)
                    .map_err(Into::into)
            },
        ),
    };
    send_outcome(outcome, sender)
}

/// Maps the value of a finished read, keeping a deferred retry.
fn map_done<T, U>(
    outcome: RetryOutcome<T, IpcProcessError>,
    f: impl FnOnce(T) -> Result<U, IpcProcessError>,
) -> RetryOutcome<U, IpcProcessError> {
    match outcome {
        RetryOutcome::Done(result) => RetryOutcome::Done(result.and_then(f)),
        RetryOutcome::Deferred {
            error,
            progress,
            delay,
        } => RetryOutcome::Deferred {
            error,
            progress,
            delay,
        },
    }
}

/// Sends the result of a read back to the server, or that the server is to retry the rate
/// limited read.
fn send_outcome(
    outcome: RetryOutcome<IpcChannelResult, IpcProcessError>,
    sender: &IpcSender<WorkerResponse>,
) -> Result<(), IpcProcessError> {
    let response = match outcome {
        RetryOutcome::Done(result) => WorkerResponse::ReadResult(result),
        RetryOutcome::Deferred {
            error,
            progress,
            delay,
        } => match error.throttle_event(delay) {
            Some(event) => WorkerResponse::HandedBack(HandedBackRead { event, progress }),
            // only rate limited attempts are deferred
            None => WorkerResponse::ReadResult(Err(error)),
        },
    };
    // Propagate channel send errors directly up out of the handler
    if let WorkerResponse::ReadResult(Err(err)) = &response {
        // This is the only place the real cause survives. The parent wraps it into
        // `GdalProcessPoolError`, whose `Display` is just the variant name, so the error that
        // reaches the client says nothing about *why* the read failed - and the caller's span
        // (`gdal_worker_read_tile`) carries the read id, dataset and band this happened on.
        if err.is_file_not_found() {
            // expected for time series with missing files, which the parent may read as no data
            tracing::debug!(error = ?err, "gdal worker read failed");
        } else {
            tracing::error!(error = ?err, "gdal worker read failed");
        }
    }
    sender.send(response)?;

    Ok(())
}
