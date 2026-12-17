# Layer

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**id** | [**models::ProviderLayerId**](ProviderLayerId.md) |  | 
**name** | **String** |  | 
**description** | **String** |  | 
**processing_graph** | [**models::ProcessingGraph**](ProcessingGraph.md) |  | 
**symbology** | Option<[**models::Symbology**](Symbology.md)> |  | [optional]
**properties** | Option<[**Vec<Vec<String>>**](Vec.md)> | properties, for instance, to be rendered in the UI | [optional]
**metadata** | Option<**std::collections::HashMap<String, String>**> | metadata used for loading the data  The key `bind.{name}` declares the layer parameter `name`, e.g. `bind.maxCloudCover`. Its value is a JSON array of the names of the data whose sources take the parameter's value. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


