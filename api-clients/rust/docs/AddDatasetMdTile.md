# AddDatasetMdTile

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**spatial_partition** | [**models::SpatialPartition2D**](SpatialPartition2D.md) | the raw footprint, in the file's own longitudes (0..360 is not shifted) | 
**band** | **i32** |  | 
**z_index** | **i64** | orders the files of `band` that hold the same time step, e.g. overlapping spatial pieces: where they overlap, the one with the higher `z_index` wins | 
**array_name** | **String** |  | 
**array_group** | Option<**String**> | \"/\"-separated path to the MD group below the root group; `None` = root group | [optional]
**time_steps** | [**Vec<models::TimeInterval>**](TimeInterval.md) | One interval per z slice, in slice order. | 
**params** | [**models::GdalDatasetParameters**](GdalDatasetParameters.md) |  | 

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


