use clap::{Parser, Subcommand};
use geoengine_services::cli::{
    CheckSuccessfulStartup, ExpressionToolchainFile, Heartbeat, OpenAPIGenerate, RoutesOverview,
    StacHarvester, StacImport, TileImport, check_heartbeat, check_successful_startup,
    output_openapi_json, output_routes_overview, output_toolchain_file, stac_harvester,
    stac_import, tile_import,
};

/// CLI for Geo Engine Utilities
#[derive(Debug, Parser)]
#[command(version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Checks the program's `STDERR` for successful startup
    CheckSuccessfulStartup(CheckSuccessfulStartup),

    /// Checks if the Geo Engine server is alive
    Heartbeat(Heartbeat),

    /// Outputs OpenAPI JSON
    #[command(name = "openapi")]
    OpenAPI(OpenAPIGenerate),

    /// Outputs an overview of all API routes: method, path and operation, aligned in columns
    Routes(RoutesOverview),

    // Harvests STAC collections using a dataset mapping
    StacHarvest(StacHarvester),

    // Imports a STAC catalog as a dataset
    StacImport(StacImport),

    // Imports a tiled dataset
    TileImport(TileImport),

    /// Generates an rustup toolchain file for compiling expressions
    /// and outputs it to STDOUT
    ExpressionToolchainFile(ExpressionToolchainFile),
}

impl Commands {
    async fn execute(self) -> Result<(), anyhow::Error> {
        match self {
            Commands::CheckSuccessfulStartup(params) => check_successful_startup(params).await,
            Commands::Heartbeat(params) => check_heartbeat(params).await,
            Commands::OpenAPI(params) => output_openapi_json(params).await,
            Commands::Routes(params) => output_routes_overview(params).await,
            Commands::StacHarvest(params) => stac_harvester(params).await,
            Commands::StacImport(params) => stac_import(params).await,
            Commands::TileImport(params) => tile_import(params).await,
            Commands::ExpressionToolchainFile(params) => output_toolchain_file(params).await,
        }
    }
}

#[tokio::main]
#[expect(clippy::print_stderr, reason = "the CLI reports its errors on stderr")]
async fn main() {
    let cli = Cli::parse();

    if let Err(err) = cli.command.execute().await {
        eprintln!("Error: {err:#}");
        std::process::exit(1);
    }
}
