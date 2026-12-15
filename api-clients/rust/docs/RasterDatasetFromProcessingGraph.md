# RasterDatasetFromProcessingGraph

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**name** | Option<**String**> |  | [optional]
**display_name** | **String** |  | 
**description** | Option<**String**> |  | [optional]
**query** | [**models::RasterToDatasetQueryRectangle**](RasterToDatasetQueryRectangle.md) |  | 
**as_cog** | Option<**bool**> |  | [optional][default to true]
**bindings** | Option<[**std::collections::HashMap<String, models::ProcessingGraphParameterValue>**](ProcessingGraphParameterValue.md)> | Values for the parameters of the processing graph. The dataset is computed from the graph with these values; unbound parameters keep their defaults. The bound graph is registered, because the dataset refers to it permanently. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


