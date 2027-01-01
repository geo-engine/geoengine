# GdalMdMetaData

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**r#type** | **Type** |  (enum: GdalMdMetaData) | 
**result_descriptor** | [**models::RasterResultDescriptor**](RasterResultDescriptor.md) |  | 
**variables** | [**Vec<models::MdVariable>**](MdVariable.md) | The variables of the dataset; the index of a variable is its output band. | 
**presentation** | [**models::MdPresentation**](MdPresentation.md) | How the stored longitudes are presented to queries. | 
**cache_ttl** | Option<**i32**> | Dataset-level TTL fallback used when no tile-level TTL is provided. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


