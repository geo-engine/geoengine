use geoengine_inference_worker::{Config, State, create_environment, serve};

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // spans are logged when they end, with the time they took
    tracing_subscriber::fmt()
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::CLOSE)
        .init();

    let config = Config::from_env().map_err(std::io::Error::other)?;
    let address = std::env::var("BIND_ADDRESS").unwrap_or_else(|_| "127.0.0.1:8000".to_string());
    let environment = create_environment(config.intra_threads).map_err(std::io::Error::other)?;

    let (server, addresses) = serve(State::new(config, environment), &address)?;
    tracing::info!(?addresses, "inference worker listens");
    server.await
}
