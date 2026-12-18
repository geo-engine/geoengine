mod approx_projection;
mod raster_subquery_adapter;
mod raster_subquery_reprojection;

pub use raster_subquery_adapter::{
    FoldTileAccu, FoldTileAccuMut, RasterSubQueryAdapter, SubQueryTileAggregator,
    source_box_mapping, subquery_footprints,
};

pub use approx_projection::ApproxProjection;
pub(crate) use raster_subquery_reprojection::with_projector;
pub use raster_subquery_reprojection::{
    TileReprojectionSubQuery, TileReprojectionSubqueryGridInfo, fold_by_coordinate_lookup_future,
    reproject_tile_bounds,
};
