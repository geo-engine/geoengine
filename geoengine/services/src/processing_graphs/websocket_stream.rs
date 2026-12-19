use crate::{contexts::SessionContext, error::Result};
use axum::extract::ws::{CloseFrame, Message, WebSocket, close_code};
use futures::stream::SplitSink;
use futures::{FutureExt, SinkExt, StreamExt, TryFutureExt, TryStreamExt, stream::BoxStream};
use geoengine_datatypes::{
    collections::FeatureCollectionIpc,
    primitives::{RasterQueryRectangle, VectorQueryRectangle},
    raster::arrow_conversion::raster_tile_2d_to_arrow_ipc_file,
};
use geoengine_operators::{
    call_on_generic_raster_processor, call_on_generic_vector_processor,
    engine::{
        InitializedRasterOperator, ProcessingGraphOperatorPath, QueryAbortTrigger, QueryContext,
        QueryProcessorExt, TypedVectorOperator,
    },
    util::{QUERY_TASK_CHANNEL_CAPACITY, spawn_stream},
};
use tokio::{
    sync::mpsc::{Receiver, Sender, error::TrySendError},
    task::JoinHandle,
};

use crate::util::middleware::RequestId;
use crate::util::problem::{Problem, PublicMessage, ReportableId, log_request_error};

type ByteStream = BoxStream<'static, StreamResult>;
type StreamResult = Result<Vec<u8>>;

pub struct WebsocketStreamTask {
    _handle: JoinHandle<()>,
    compute_sender: Sender<()>,
    tile_receiver: Receiver<Option<Result<Vec<u8>>>>,
    abort_handle: QueryAbortTrigger,
}

impl WebsocketStreamTask {
    pub fn new_raster_initialized<C: QueryContext + 'static>(
        initialized_operator: &dyn InitializedRasterOperator,
        query_rectangle: RasterQueryRectangle,
        mut query_ctx: C,
    ) -> Result<Self> {
        let spatial_reference = initialized_operator.result_descriptor().spatial_reference;

        let query_processor = initialized_operator.query_processor()?;

        let abort_handle = query_ctx.abort_trigger()?;

        let runtime = query_ctx.processing_runtime();

        // the query and the IPC encoding run in the task; this side only forwards bytes
        let byte_stream = call_on_generic_raster_processor!(query_processor, p => {
            let tile_stream = p.query_into_owned_boxed_stream(query_rectangle, Box::new(query_ctx));

            spawn_stream(&runtime, QUERY_TASK_CHANNEL_CAPACITY, async move {
                Ok(tile_stream.await?.and_then(
                    move |tile| crate::util::spawn_blocking(
                        move || raster_tile_2d_to_arrow_ipc_file(tile, spatial_reference).map_err(Into::into)
                    ).err_into().map(| r | r.and_then(std::convert::identity))
                ).boxed())
            })
        });

        // TODO: think about buffering the stream?

        Ok(Self::new_from_byte_stream(
            byte_stream.map_err(Into::into).boxed(),
            abort_handle,
        ))
    }

    pub async fn new_vector<C: SessionContext>(
        vector_operator: TypedVectorOperator,
        query_rectangle: VectorQueryRectangle,
        execution_ctx: C::ExecutionContext,
        mut query_ctx: C::QueryContext,
    ) -> Result<Self> {
        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized_operator = vector_operator
            .initialize(processing_graph_operator_path_root, &execution_ctx)
            .await?;

        let spatial_reference = initialized_operator.result_descriptor().spatial_reference;

        let query_processor = initialized_operator.query_processor()?;

        let abort_handle = query_ctx.abort_trigger()?;

        let runtime = query_ctx.processing_runtime();

        // the query and the IPC encoding run in the task; this side only forwards bytes
        let byte_stream = call_on_generic_vector_processor!(query_processor, p => {
            let batch_stream = p.query_into_owned_boxed_stream(query_rectangle, Box::new(query_ctx));

            spawn_stream(&runtime, QUERY_TASK_CHANNEL_CAPACITY, async move {
                Ok(batch_stream.await?.and_then(
                    move |batch| crate::util::spawn_blocking(
                        move || batch.to_arrow_ipc_file_bytes(spatial_reference).map_err(Into::into)
                    ).err_into().map(| r | r.and_then(std::convert::identity))
                ).boxed())
            })
        });

        // TODO: think about buffering the stream?

        Ok(Self::new_from_byte_stream(
            byte_stream.map_err(Into::into).boxed(),
            abort_handle,
        ))
    }

    fn new_from_byte_stream(mut byte_stream: ByteStream, abort_handle: QueryAbortTrigger) -> Self {
        let (compute_sender, mut compute_msgs) = tokio::sync::mpsc::channel(1);
        let (tile_sender, tile_msgs) = tokio::sync::mpsc::channel(1);

        let handle = crate::util::spawn(async move {
            while compute_msgs.recv().await.is_some() {
                let tile = byte_stream.next().await;
                tile_sender.send(tile).await.unwrap_or_else(|e| {
                    tracing::error!("Failed to send tile: {}", e);
                });
            }
        });

        Self {
            _handle: handle,
            compute_sender,
            tile_receiver: tile_msgs,
            abort_handle,
        }
    }

    pub fn abort_processing(self) {
        self.abort_handle.abort();
    }

    pub fn compute_next_tile(&mut self) {
        match self.compute_sender.try_send(()) {
            Ok(()) | Err(TrySendError::Full(())) => { /* ok or drop message */ }
            Err(TrySendError::Closed(())) => {
                debug_assert!(
                    false, // must not happen
                    "Compute sender is closed, cannot send next tile request"
                );
            }
        }
    }

    pub async fn receive_tile(&mut self) -> Option<Result<Vec<u8>>> {
        self.tile_receiver.recv().await?
    }
}

/// The maximum length of the reason of a close frame in bytes: a control frame has at most 125
/// bytes of payload, two of which are the close code (RFC 6455, section 5.5).
const MAX_CLOSE_REASON_BYTES: usize = 123;

/// The marker of a close reason that was cut to [`MAX_CLOSE_REASON_BYTES`].
const CUT_CLOSE_REASON_MARKER: &str = "…";

/// Streams the results of `stream_task` to `socket`: one result for each `NEXT` message, until the
/// stream ends, the client closes the connection or it vanishes.
///
/// `request_id` is the id of the request that opened the WebSocket.
pub async fn stream_to_websocket(
    socket: WebSocket,
    mut stream_task: WebsocketStreamTask,
    request_id: RequestId,
) {
    let (mut sender, mut receiver) = socket.split();

    loop {
        let next = tokio::select! {
            msg = receiver.next() => match msg {
                None | Some(Err(_)) => None,
                Some(Ok(msg)) => handle_websocket_message(msg, &mut stream_task),
            },
            tile = stream_task.receive_tile() => {
                send_websocket_message(tile, &mut sender, request_id).await
            }
        };

        if next.is_none() {
            break;
        }
    }

    stream_task.abort_processing();
    let _ = sender.close().await;
}

/// Returns `None` if the client closed the connection. axum answers pings itself.
fn handle_websocket_message(msg: Message, stream_task: &mut WebsocketStreamTask) -> Option<()> {
    match msg {
        Message::Text(text) if text.as_str() == "NEXT" => stream_task.compute_next_tile(),
        Message::Close(_) => return None,
        _ => { /* ignore other messages */ }
    }

    Some(())
}

/// Sends the result of a stream to the websocket.
///
/// Returns `Some` if the result was sent, `None` if the stream ended or failed: the WebSocket is
/// the boundary of the request that opened it, so an error is logged here, with the id of that
/// request, and the close reason tells the client what went wrong with the same visibility as an
/// error response ([`close_reason_of_error`]).
///
/// A result goes out as one frame. Clients that limit frames to 16 MiB fail on larger tiles, e.g.
/// 2048×2048 `f64`.
async fn send_websocket_message(
    tile: Option<StreamResult>,
    sender: &mut SplitSink<WebSocket, Message>,
    request_id: RequestId,
) -> Option<()> {
    match tile {
        Some(Ok(bytes)) => {
            sender.send(Message::Binary(bytes.into())).await.ok()?;
            Some(())
        }
        Some(Err(e)) => {
            // on error, send the error and close the connection
            let _ = sender
                .send(Message::Close(Some(close_reason_of_error(&e, request_id))))
                .await;
            None
        }
        None => {
            // stream ended
            let _ = sender
                .send(Message::Close(Some(CloseFrame {
                    code: close_code::NORMAL,
                    reason: "".into(),
                })))
                .await;
            None
        }
    }
}

/// The close reason of a stream that failed with `error`, after logging the error.
///
/// Its description is the public part of the problem of the error ([`Problem::public_message`]),
/// cut to the length that a close frame allows.
/// A close frame has no other place for the request id, so the description starts with it if the
/// user is asked to report it, and cutting never removes it ([`cut_close_reason`]).
fn close_reason_of_error(error: &crate::error::Error, request_id: RequestId) -> CloseFrame {
    let problem = Problem::from_error(error);
    log_request_error(&problem, request_id.uuid());

    CloseFrame {
        code: close_code::ERROR,
        reason: cut_close_reason(
            &problem.public_message_parts(ReportableId::RequestIdInMessage(request_id.uuid())),
        )
        .into(),
    }
}

/// Renders `message` in at most [`MAX_CLOSE_REASON_BYTES`] bytes.
///
/// If it is too long, its text (detail and causes) is cut and the request id at its start and the
/// failed operator at its end are kept.
/// Only if they alone leave no room for the text, the text is left out and the ancestors of the
/// operator are left out from the left, e.g. `… → Expression → GdalSource`, so that the name of
/// the failed operator is kept.
fn cut_close_reason(message: &PublicMessage) -> String {
    let reason = message.to_string();
    if reason.len() <= MAX_CLOSE_REASON_BYTES {
        return reason;
    }

    let prefix = message.prefix();
    let suffix = message.suffix();
    if let Some(text_bytes) = MAX_CLOSE_REASON_BYTES.checked_sub(prefix.len() + suffix.len())
        && text_bytes > CUT_CLOSE_REASON_MARKER.len()
    {
        return format!("{prefix}{}{suffix}", cut_at_end(&message.text, text_bytes));
    }

    let without_text = format!("{prefix}{CUT_CLOSE_REASON_MARKER}");
    if let Some(operator) = &message.failed_operator {
        let fitting = (0..=operator.ancestors.len())
            .map(|skipped_ancestors| {
                format!(
                    "{without_text}{}",
                    operator.message_suffix(skipped_ancestors)
                )
            })
            .find(|reason| reason.len() <= MAX_CLOSE_REASON_BYTES);
        if let Some(reason) = fitting {
            return reason;
        }
    }

    cut_at_end(&format!("{without_text}{suffix}"), MAX_CLOSE_REASON_BYTES)
}

/// Cuts `text` at a character boundary to at most `max_bytes` bytes, marking the cut with
/// [`CUT_CLOSE_REASON_MARKER`].
fn cut_at_end(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut end = max_bytes.saturating_sub(CUT_CLOSE_REASON_MARKER.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{CUT_CLOSE_REASON_MARKER}", &text[..end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::problem::ProblemOperator;
    use geoengine_operators::engine::{
        BreadcrumbLevel, OperatorContext, OperatorInput, OperatorPhase,
    };
    use uuid::Uuid;

    /// The path of `GdalSource` at `[0]` below `Expression`, as `initialize` builds it.
    fn gdal_source_below_expression() -> ProcessingGraphOperatorPath {
        ProcessingGraphOperatorPath::initialize_root()
            .with_operator("Expression", vec![OperatorInput::new("GdalSource", 0)])
            .clone_and_append(0)
            .with_operator("GdalSource", vec![])
    }

    /// The path of `GdalSource` at `[0, …, 0]` below `depth` levels of `Expression`.
    fn gdal_source_below_expressions(depth: usize) -> ProcessingGraphOperatorPath {
        (0..depth)
            .fold(ProcessingGraphOperatorPath::initialize_root(), |path, _| {
                path.with_operator("Expression", vec![OperatorInput::new("Expression", 0)])
                    .clone_and_append(0)
            })
            .with_operator("GdalSource", vec![])
    }

    #[test]
    fn it_closes_with_the_public_message_of_the_error_and_its_operator() {
        let error = crate::error::Error::Operator {
            source: geoengine_operators::error::Error::InvalidBandCount {
                expected: 1,
                found: 2,
            }
            .in_operator(|| OperatorContext {
                operator: "GdalSource",
                path: gdal_source_below_expression(),
                phase: OperatorPhase::Query,
            }),
        };

        let reason = close_reason_of_error(&error, RequestId::new());

        assert_eq!(reason.code, close_code::ERROR);
        assert_eq!(
            reason.reason.as_str(),
            "Invalid band count. Expected 1, found 2 (operator Expression → GdalSource)"
        );
    }

    #[test]
    fn it_hides_the_message_of_an_internal_error_in_the_close_reason_but_names_the_request_id() {
        let error = crate::error::Error::Operator {
            source: geoengine_operators::error::Error::NotYetImplemented.in_operator(|| {
                OperatorContext {
                    operator: "GdalSource",
                    path: gdal_source_below_expression(),
                    phase: OperatorPhase::Query,
                }
            }),
        };
        let request_id = RequestId::new();

        let reason = close_reason_of_error(&error, request_id);

        let description = reason.reason.to_string();
        assert_eq!(
            description,
            format!(
                "Request id {request_id}: Internal error. Report this id. \
                 (operator Expression → GdalSource)"
            )
        );
        assert!(
            description.len() <= MAX_CLOSE_REASON_BYTES,
            "the close reason fits entirely: {} bytes",
            description.len()
        );
    }

    #[test]
    fn it_never_cuts_the_request_id_out_of_the_close_reason() {
        let error = crate::error::Error::Operator {
            source: geoengine_operators::error::Error::NotYetImplemented.in_operator(|| {
                OperatorContext {
                    operator: "GdalSource",
                    path: gdal_source_below_expressions(8),
                    phase: OperatorPhase::Query,
                }
            }),
        };
        let request_id = RequestId::new();

        let description = close_reason_of_error(&error, request_id).reason.to_string();

        assert!(
            description.len() <= MAX_CLOSE_REASON_BYTES,
            "{} bytes",
            description.len()
        );
        assert!(
            description.starts_with(&format!("Request id {request_id}: ")),
            "{description}"
        );
        assert!(
            description.ends_with(" → Expression → GdalSource)"),
            "{description}"
        );
        assert!(
            description.contains(&format!(": {CUT_CLOSE_REASON_MARKER} (operator ")),
            "the text is cut first: {description}"
        );
    }

    fn level(name: &'static str, input_number: Option<usize>) -> BreadcrumbLevel {
        BreadcrumbLevel { name, input_number }
    }

    /// `GdalSource` (input 2) below `ancestors`.
    fn operator(ancestors: Vec<BreadcrumbLevel>) -> ProblemOperator {
        ProblemOperator {
            level: level("GdalSource", Some(2)),
            path: vec![0; ancestors.len()],
            ancestors,
        }
    }

    fn message(
        request_id: Option<Uuid>,
        text: &str,
        failed_operator: Option<ProblemOperator>,
    ) -> PublicMessage {
        PublicMessage {
            request_id,
            text: text.to_string(),
            failed_operator,
        }
    }

    #[test]
    fn it_cuts_a_long_close_reason_at_a_character_boundary() {
        assert_eq!(cut_close_reason(&message(None, "short", None)), "short");

        let exact = "a".repeat(MAX_CLOSE_REASON_BYTES);
        assert_eq!(cut_close_reason(&message(None, &exact, None)), exact);

        let cut = cut_close_reason(&message(None, &"ä".repeat(MAX_CLOSE_REASON_BYTES), None));
        assert!(cut.len() <= MAX_CLOSE_REASON_BYTES, "{} bytes", cut.len());
        assert!(cut.ends_with(CUT_CLOSE_REASON_MARKER));
        assert_eq!(
            cut.trim_end_matches(CUT_CLOSE_REASON_MARKER),
            "ä".repeat((MAX_CLOSE_REASON_BYTES - CUT_CLOSE_REASON_MARKER.len()) / 2)
        );
    }

    #[test]
    fn it_cuts_the_text_of_a_long_close_reason_but_keeps_the_request_id_and_the_operator() {
        let request_id = Uuid::new_v4();
        let prefix = format!("Request id {request_id}: ");
        let suffix = " (operator RasterStacker → GdalSource (input 2))";

        for request_id in [None, Some(request_id)] {
            let cut = cut_close_reason(&message(
                request_id,
                &"ä".repeat(MAX_CLOSE_REASON_BYTES),
                Some(operator(vec![level("RasterStacker", None)])),
            ));

            assert!(cut.len() <= MAX_CLOSE_REASON_BYTES, "{} bytes", cut.len());
            assert!(
                cut.ends_with(&format!("ä{CUT_CLOSE_REASON_MARKER}{suffix}")),
                "{cut}"
            );
            assert_eq!(cut.starts_with(&prefix), request_id.is_some(), "{cut}");
        }
    }

    #[test]
    fn it_leaves_out_ancestors_from_the_left_but_keeps_the_name_if_there_is_no_room_for_the_text() {
        let request_id = Uuid::new_v4();
        let ancestors = vec![
            level("RasterTypeConversion", None),
            level("RasterVectorJoin", None),
            level("Expression", Some(3)),
            level("RasterStacker", None),
        ];

        let cut = cut_close_reason(&message(
            Some(request_id),
            "Internal error. Report this id.",
            Some(operator(ancestors)),
        ));

        assert!(cut.len() <= MAX_CLOSE_REASON_BYTES, "{} bytes", cut.len());
        assert_eq!(
            cut,
            format!(
                "Request id {request_id}: {CUT_CLOSE_REASON_MARKER} \
                 (operator … → RasterStacker → GdalSource (input 2))"
            )
        );
    }

    #[test]
    fn it_cuts_the_name_only_if_it_alone_does_not_fit() {
        let request_id = Uuid::new_v4();
        let failed_operator = ProblemOperator {
            level: level("N".repeat(MAX_CLOSE_REASON_BYTES).leak(), None),
            path: vec![0],
            ancestors: vec![level("Expression", None)],
        };

        let cut = cut_close_reason(&message(
            Some(request_id),
            "Internal error. Report this id.",
            Some(failed_operator),
        ));

        assert!(cut.len() <= MAX_CLOSE_REASON_BYTES, "{} bytes", cut.len());
        assert!(
            cut.starts_with(&format!(
                "Request id {request_id}: {CUT_CLOSE_REASON_MARKER} (operator Expression → NNN"
            )),
            "{cut}"
        );
        assert!(cut.ends_with(CUT_CLOSE_REASON_MARKER), "{cut}");
    }
}
