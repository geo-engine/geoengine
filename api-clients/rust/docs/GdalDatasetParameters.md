# GdalDatasetParameters

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**file_path** | **String** |  | 
**rasterband_channel** | **i32** |  | 
**geo_transform** | [**models::GeoTransform**](GeoTransform.md) |  | 
**width** | **i32** |  | 
**height** | **i32** |  | 
**file_not_found_handling** | [**models::FileNotFoundHandling**](FileNotFoundHandling.md) |  | 
**no_data_value** | Option<**f64**> |  | [optional]
**properties_mapping** | Option<[**Vec<models::GdalMetadataMapping>**](GdalMetadataMapping.md)> |  | [optional]
**gdal_open_options** | Option<**Vec<String>**> |  | [optional]
**gdal_config_options** | Option<[**Vec<Vec<String>>**](Vec.md)> |  | [optional]
**allow_alphaband_as_mask** | Option<**bool**> |  | [optional]
**tile_size** | Option<**Vec<i32>**> | Optional tile size override. If absent, the configured default tile size is used. Tiles start at the pixel edge nearest to (0, 0), not at the file's corner, so a tile size equal to the file size does not give one tile per file. Tiles added to a multi-band dataset (`POST /dataset/{dataset}/tiles`) reject it. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


