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

/// Streams the results of `stream_task` to `socket`: one result for each `NEXT` message, until the
/// stream ends, the client closes the connection or it vanishes.
pub async fn stream_to_websocket(socket: WebSocket, mut stream_task: WebsocketStreamTask) {
    let (mut sender, mut receiver) = socket.split();

    loop {
        let next = tokio::select! {
            msg = receiver.next() => match msg {
                None | Some(Err(_)) => None,
                Some(Ok(msg)) => handle_websocket_message(msg, &mut stream_task),
            },
            tile = stream_task.receive_tile() => send_websocket_message(tile, &mut sender).await,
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
/// Returns `Some` if the result was sent, `None` if the stream ended or failed.
///
/// A result goes out as one frame, however large it is: axum cannot send continuation frames, as
/// actix did for results over 16 MiB. Results stay far below that, since a raster tile has at most
/// one band of the tiling specification (2 MiB for 512×512 `f64` pixels) and vector chunks
/// follow `[query_context] chunk_byte_size`. Clients that limit frames to 16 MiB, like the default
/// of tungstenite, would fail on larger ones.
async fn send_websocket_message(
    tile: Option<StreamResult>,
    sender: &mut SplitSink<WebSocket, Message>,
) -> Option<()> {
    match tile {
        Some(Ok(bytes)) => {
            sender.send(Message::Binary(bytes.into())).await.ok()?;
            Some(())
        }
        Some(Err(e)) => {
            // on error, send the error and close the connection
            let _ = sender
                .send(Message::Close(Some(CloseFrame {
                    code: close_code::ERROR,
                    reason: e.to_string().into(),
                })))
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
