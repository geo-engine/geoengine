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
**tile_size** | Option<**Vec<i32>**> | The dataset's tile size. If absent, the configured default tile size is used. Tiles start at `tileOrigin`, by default not at a file's corner, so a tile size equal to the file size gives one tile per file only with the file's corner as `tileOrigin`. | [optional]
**tile_origin** | Option<[**models::Coordinate2D**](Coordinate2D.md)> | Where tile (0, 0) is anchored, a pixel edge of the dataset's grid, e.g. the upper left corner of its file: then the tiles start at the file's blocks on every overview level, and match them where the tile size is that level's block size. Coarser levels snap it to their nearest pixel edge. The dataset may grow past it. If absent, the tiles start at the pixel edge nearest to (0, 0). | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


