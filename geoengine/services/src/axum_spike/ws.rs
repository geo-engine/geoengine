//! `raster_stream_websocket` of `crate::api::handlers::processing_graphs` on axum.

use super::AppState;
use super::extractors::{Path, Query};
use crate::api::handlers::processing_graphs::{
    RasterStreamWebsocketQuery, RasterStreamWebsocketResultType,
};
use crate::api::model::processing_graphs::ProcessingGraphId;
use crate::contexts::ApplicationContext;
use crate::error::Result;
use crate::processing_graphs::WebsocketStreamTask;
use crate::processing_graphs::processing_graph::ProcessingGraphId as ServicesProcessingGraphId;
use crate::queries::run_query;
use crate::queries::stream::raster_stream;
use crate::util::server::{SocketFd, socket_closed};
use axum::Router;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade, close_code};
use axum::extract::{Extension, FromRequestParts, State};
use axum::response::Response;
use axum::routing::get;
use futures::{SinkExt, StreamExt};

pub(crate) fn init_ws_routes<C>() -> Router<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    Router::new().route(
        "/processingGraphs/{id}/rasterStream",
        get(raster_stream_websocket::<C>),
    )
}

/// Query a processing graph raster result as a stream of tiles via a websocket connection.
#[utoipa::path(
    tag = "Processing Graphs",
    get,
    path = "/processingGraphs/{id}/rasterStream",
    responses(
        (
            status = 101,
            description = "Upgrade to websocket connection",
            example = json!({
                "connection": "upgrade",
                "upgrade": "websocket",
                "sec-websocket-accept": "c31quXa8jR1ISUyecRy0pTdNLXk",
                "date": "Mon, 13 Feb 2023 12:10:15 GMT",
            })
        )
    ),
    params(
        ("id" = ProcessingGraphId, description = "Processing graph id"),
        RasterStreamWebsocketQuery,
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn raster_stream_websocket<C: ApplicationContext>(
    State(state): State<AppState<C>>,
    session: C::Session,
    Path(id): Path<ProcessingGraphId>,
    Query(query): Query<RasterStreamWebsocketQuery>,
    socket_fd: Option<Extension<SocketFd>>,
    upgrade: WebSocketUpgrade,
) -> Result<Response> {
    let ctx = state.app_ctx.session_context(session);
    let processing_graph_id: ServicesProcessingGraphId = id.into();

    // this is the only result type for now
    debug_assert!(matches!(
        query.result_type,
        RasterStreamWebsocketResultType::Arrow
    ));

    let stream_task = run_query(
        &ctx,
        socket_closed(socket_fd.as_ref().map(|Extension(fd)| fd), None),
        raster_stream(
            ctx.clone(),
            processing_graph_id,
            query.spatial_bounds,
            query.time_interval.into(),
            query.attributes.try_into()?,
        ),
    )
    .await?;

    // unlike `actix_web::rt::spawn`, `on_upgrade` requires a `Send` future
    Ok(upgrade.on_upgrade(move |socket| stream_tiles(socket, stream_task)))
}

/// The loop of the actix handler: forward a tile for each `NEXT` message.
async fn stream_tiles(socket: WebSocket, mut stream_task: WebsocketStreamTask) {
    let (mut sender, mut receiver) = socket.split();

    loop {
        let next = tokio::select! {
            msg = receiver.next() => match msg {
                // unlike the actix loop, a vanished client ends the stream as well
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

/// `crate::processing_graphs::handle_websocket_message`. axum answers pings itself.
fn handle_websocket_message(msg: Message, stream_task: &mut WebsocketStreamTask) -> Option<()> {
    match msg {
        Message::Text(text) if text.as_str() == "NEXT" => stream_task.compute_next_tile(),
        Message::Close(_) => return None,
        _ => { /* ignore other messages */ }
    }

    Some(())
}

/// `crate::processing_graphs::send_websocket_message`.
///
/// axum cannot send fragmented messages, so large tiles go out as one frame instead of 16 MB
/// continuation frames. Clients receive the same message either way.
async fn send_websocket_message(
    tile: Option<Result<Vec<u8>>>,
    sender: &mut futures::stream::SplitSink<WebSocket, Message>,
) -> Option<()> {
    match tile {
        Some(Ok(bytes)) => {
            sender.send(Message::Binary(bytes.into())).await.ok()?;
            Some(())
        }
        Some(Err(e)) => {
            let _ = sender
                .send(Message::Close(Some(CloseFrame {
                    code: close_code::ERROR,
                    reason: e.to_string().into(),
                })))
                .await;
            None
        }
        None => {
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

/// The paths of this module, to compare them with the actix `ApiDoc`.
#[derive(utoipa::OpenApi)]
#[openapi(paths(raster_stream_websocket))]
pub struct WsApiDoc;
