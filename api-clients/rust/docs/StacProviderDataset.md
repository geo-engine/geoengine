# StacProviderDataset

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**name** | **String** |  | 
**description** | **String** |  | 
**data_type** | [**models::RasterDataType**](RasterDataType.md) |  | 
**resolution** | [**models::SpatialResolution**](SpatialResolution.md) |  | 
**projection** | **String** |  | 
**spatial_grid** | [**models::SpatialGridDescriptor**](SpatialGridDescriptor.md) |  | 
**bands** | [**Vec<models::StacProviderDatasetBand>**](StacProviderDatasetBand.md) |  | 
**tile_size** | Option<**Vec<i32>**> | The size of the tiles the dataset is read in. If absent, the configured default tile size is used. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


