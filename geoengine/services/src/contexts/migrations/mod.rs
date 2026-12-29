use crate::contexts::migrations::migration_0026_gdal_tiles::Migration0026GdalTiles;
pub use crate::contexts::migrations::{
    current_schema::CurrentSchemaMigration,
    migration_0016_merge_providers::Migration0016MergeProviders,
    migration_0017_ml_model_tensor_shape::Migration0017MlModelTensorShape,
    migration_0018_wildlive_connector::Migration0018WildliveConnector,
    migration_0019_ml_model_no_data::Migration0019MlModelNoData,
    migration_0020_provider_permissions::Migration0020ProviderPermissions,
    migration_0021_default_permissions_for_existing_providers::Migration0021DefaultPermissionsForExistingProviders,
    migration_0022_permission_queries::Migration0022PermissionQueries,
    migration_0023_wildlive_oidc::Migration0023WildliveOidc,
    migration_0024_raster_result_desc::Migration0024RasterResultDesc,
    migration_0025_time_descriptor::Migration0025TimeDescriptor,
    migration_0027_tile_z_index::Migration0027TileZIndex,
    migration_0028_stac_provider::Migration0028StacProvider,
    migration_0029_wildlive_optional_fields::Migration0029WildliveOptionalFields,
    migration_0030_stac_provider_band_name::Migration0030StacProviderBandName,
    migration_0031_stac_provider_authentication::Migration0031StacProviderAuthentication,
    migration_0032_stac_provider_cache_ttl::Migration0032StacProviderCacheTtl,
    migration_0033_gdal_multiband_cache_ttl::Migration0033GdalMultibandCacheTtl,
    migration_0034_plots_single_raster_source::Migration0034PlotsSingleRasterSource,
    migration_0035_stac_grid::Migration0035StacGrid,
    migration_0036_remove_aruna_provider::Migration0036RemoveArunaProvider,
    migration_0037_rename_workflows_to_processing_graphs::Migration0037RenameWorkflowsToProcessingGraphs,
    migration_0038_stac_max_concurrent_cell_searches::Migration0038StacMaxConcurrentCellSearches,
    migration_0039_max_overview_level::Migration0039MaxOverviewLevel,
    migration_0040_stac_coarser_assets::Migration0040StacCoarserAssets,
    migration_0041_non_zero_max_overview_level::Migration0041NonZeroMaxOverviewLevel,
    migration_0042_stac_netcdf_assets::Migration0042StacNetcdfAssets,
    migration_0043_project_layer_ids::Migration0043ProjectLayerIds,
    migration_0044_stac_datetime_frequency_aggregation::Migration0044StacDatetimeFrequencyAggregation,
    migration_0045_stac_time_bounds::Migration0045StacTimeBounds,
    migration_0046_wildlive_cache_auth_scope::Migration0046WildliveCacheAuthScope,
    migration_0047_ml_model_classes_and_dim_order::Migration0047MlModelClassesAndDimOrder,
    migration_0048_gdal_tile_size::Migration0048GdalTileSize,
    migration_0049_ml_model_resolution_independent::Migration0049MlModelResolutionIndependent,
    migration_0050_ml_model_detection::Migration0050MlModelDetection,
};
pub use database_migration::{
    DatabaseVersion, Migration, MigrationResult, initialize_database, migrate_database,
};

mod current_schema;
mod database_migration;
mod migration_0016_merge_providers;
mod migration_0017_ml_model_tensor_shape;
mod migration_0018_wildlive_connector;
mod migration_0019_ml_model_no_data;
mod migration_0020_provider_permissions;
mod migration_0021_default_permissions_for_existing_providers;
mod migration_0022_permission_queries;
mod migration_0023_wildlive_oidc;
mod migration_0024_raster_result_desc;
mod migration_0025_time_descriptor;
mod migration_0026_gdal_tiles;
mod migration_0027_tile_z_index;
mod migration_0028_stac_provider;
mod migration_0029_wildlive_optional_fields;
mod migration_0030_stac_provider_band_name;
mod migration_0031_stac_provider_authentication;
mod migration_0032_stac_provider_cache_ttl;
mod migration_0033_gdal_multiband_cache_ttl;
mod migration_0034_plots_single_raster_source;
mod migration_0035_stac_grid;
mod migration_0036_remove_aruna_provider;
mod migration_0037_rename_workflows_to_processing_graphs;
mod migration_0038_stac_max_concurrent_cell_searches;
mod migration_0039_max_overview_level;
mod migration_0040_stac_coarser_assets;
mod migration_0041_non_zero_max_overview_level;
mod migration_0042_stac_netcdf_assets;
mod migration_0043_project_layer_ids;
mod migration_0044_stac_datetime_frequency_aggregation;
mod migration_0045_stac_time_bounds;
mod migration_0046_wildlive_cache_auth_scope;
mod migration_0047_ml_model_classes_and_dim_order;
mod migration_0048_gdal_tile_size;
mod migration_0049_ml_model_resolution_independent;
mod migration_0050_ml_model_detection;

#[cfg(test)]
mod schema_info;

#[cfg(test)]
pub(crate) use schema_info::{AssertSchemaEqPopulationConfig, assert_migration_schema_eq};

/// All migrations that are available. The migrations are applied in the order they are defined here, starting from the current version of the database.
///
/// NEW MIGRATIONS HAVE TO BE REGISTERED HERE!
///
pub fn all_migrations() -> Vec<Box<dyn Migration>> {
    vec![
        // Upon migration `0015_log_quota`, we did a major refactoring and removed the deprecated pro migrations.
        // Hence, we added a snapshot of the database schema at version 0015_log_quota.
        // This is the state of the database schema at commit `071ba4e636a709f05ecb18b6f01bd19f313b0c94`.
        // Furthermore, we deleted all prior migrations, so migrating from an earlier version is not possible.
        //
        // If you have a database version prior to `0015_log_quota`, you will need to migrate to `0015_log_quota` first.
        // Use commit `071ba4e636a709f05ecb18b6f01bd19f313b0c94` as a reference.
        // Then, you can migrate to the latest version.
        Box::new(Migration0016MergeProviders),
        Box::new(Migration0017MlModelTensorShape),
        Box::new(Migration0018WildliveConnector),
        Box::new(Migration0019MlModelNoData),
        Box::new(Migration0020ProviderPermissions),
        Box::new(Migration0021DefaultPermissionsForExistingProviders),
        Box::new(Migration0022PermissionQueries),
        Box::new(Migration0023WildliveOidc),
        Box::new(Migration0024RasterResultDesc),
        Box::new(Migration0025TimeDescriptor),
        Box::new(Migration0026GdalTiles),
        Box::new(Migration0027TileZIndex),
        Box::new(Migration0028StacProvider),
        Box::new(Migration0029WildliveOptionalFields),
        Box::new(Migration0030StacProviderBandName),
        Box::new(Migration0031StacProviderAuthentication),
        Box::new(Migration0032StacProviderCacheTtl),
        Box::new(Migration0033GdalMultibandCacheTtl),
        Box::new(Migration0034PlotsSingleRasterSource),
        Box::new(Migration0035StacGrid),
        Box::new(Migration0036RemoveArunaProvider),
        Box::new(Migration0037RenameWorkflowsToProcessingGraphs),
        Box::new(Migration0038StacMaxConcurrentCellSearches),
        Box::new(Migration0039MaxOverviewLevel),
        Box::new(Migration0040StacCoarserAssets),
        Box::new(Migration0041NonZeroMaxOverviewLevel),
        Box::new(Migration0042StacNetcdfAssets),
        Box::new(Migration0043ProjectLayerIds),
        Box::new(Migration0044StacDatetimeFrequencyAggregation),
        Box::new(Migration0045StacTimeBounds),
        Box::new(Migration0046WildliveCacheAuthScope),
        Box::new(Migration0047MlModelClassesAndDimOrder),
        Box::new(Migration0048GdalTileSize),
        Box::new(Migration0049MlModelResolutionIndependent),
        Box::new(Migration0050MlModelDetection),
    ]
}

#[cfg(test)]
/// Returns an iterator over all migrations that are in the range from `from` to `to`, inclusive.
///
/// # Panics
/// - If the `from` version is not found in the migrations.
/// - If the `to` version is not found in the migrations.
/// - If the `from` version is after the `to` version.
///
fn migrations_by_range(from: &str, to: &str) -> Vec<Box<dyn Migration>> {
    let migrations = all_migrations();
    let from_index = migrations
        .iter()
        .position(|m| m.version() == from)
        .expect("Migration with the given 'from' version not found");
    let to_index = migrations
        .iter()
        .position(|m| m.version() == to)
        .expect("Migration with the given 'to' version not found");
    assert!(
        from_index <= to_index,
        "The 'from' version must not be after the 'to' version"
    );
    migrations
        .into_iter()
        .skip(from_index)
        .take(to_index - from_index + 1)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[serial_test::serial]
    async fn migrations_lead_to_ground_truth_schema() {
        assert_migration_schema_eq(
            &all_migrations(),
            include_str!("current_schema.sql"),
            AssertSchemaEqPopulationConfig {
                has_parameters: false,
                ..Default::default()
            },
        )
        .await;
    }

    #[test]
    fn versions_follow_schema() {
        for migration in all_migrations() {
            let version = migration.version();
            let (version_number, _version_name) = version.split_once('_').unwrap();
            assert_eq!(
                version_number.len(),
                4,
                "Version number {version_number} has to be 4 digits"
            );
            assert!(
                version_number.chars().all(char::is_numeric),
                "Version number {version_number} has to be numeric"
            );
        }
    }
}
