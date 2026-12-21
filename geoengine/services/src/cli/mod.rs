mod check_successful_startup;
mod expression_toolchain_file;
mod heartbeat;
mod openapi;
mod routes;
mod stac_harvester;
mod stac_import;
#[cfg(test)]
mod test_util;
mod tile_import;

pub use check_successful_startup::{CheckSuccessfulStartup, check_successful_startup};
pub use expression_toolchain_file::{ExpressionToolchainFile, output_toolchain_file};
pub use heartbeat::{Heartbeat, check_heartbeat};
pub use openapi::{OpenAPIGenerate, output_openapi_json};
pub use routes::{RoutesOverview, output_routes_overview};
pub use stac_harvester::{StacHarvester, stac_harvester};
pub use stac_import::{StacImport, stac_import};
pub use tile_import::{TileImport, tile_import};

use crate::api::model::datatypes::TileSize;

/// Parses the `--tile-size` of the import tools, `ROWSxCOLUMNS` (e.g. `1024x1024`), within the
/// bounds of the API.
fn parse_tile_size(value: &str) -> Result<TileSize, String> {
    let (rows, columns) = value
        .split_once('x')
        .ok_or_else(|| format!("tile size `{value}` is not ROWSxCOLUMNS, e.g. 1024x1024"))?;
    let axis = |axis: &str| axis.trim().parse::<usize>().map_err(|e| e.to_string());
    TileSize::try_from([axis(rows)?, axis(columns)?])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_parses_tile_sizes_within_the_bounds_of_the_api() {
        assert_eq!(
            <[usize; 2]>::from(parse_tile_size("1024x2048").unwrap()),
            [1024, 2048]
        );
        for invalid in ["1024", "1024,1024", "axb", "32x1024", "1024x8192"] {
            assert!(parse_tile_size(invalid).is_err(), "{invalid}");
        }
    }
}
