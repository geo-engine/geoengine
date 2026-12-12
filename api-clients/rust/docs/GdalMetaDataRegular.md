# GdalMetaDataRegular

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**r#type** | **Type** |  (enum: GdalMetaDataRegular) | 
**result_descriptor** | [**models::RasterResultDescriptor**](RasterResultDescriptor.md) |  | 
**params** | [**models::GdalDatasetParameters**](GdalDatasetParameters.md) |  | 
**time_placeholders** | [**std::collections::HashMap<String, models::GdalSourceTimePlaceholder>**](GdalSourceTimePlaceholder.md) |  | 
**data_time** | [**models::TimeInterval**](TimeInterval.md) |  | 
**step** | [**models::TimeStep**](TimeStep.md) |  | 
**cache_ttl** | Option<**i32**> |  | [optional]
**tile_size** | Option<**Vec<i32>**> | The dataset's tile size. If absent, the configured default tile size is used. Tiles start at the pixel edge nearest to (0, 0), not at a file's corner, so a tile size equal to the file size does not give one tile per file. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


