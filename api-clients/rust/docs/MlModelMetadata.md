# MlModelMetadata

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**input_type** | [**models::RasterDataType**](RasterDataType.md) |  | 
**output_type** | [**models::RasterDataType**](RasterDataType.md) |  | 
**input_shape** | [**models::MlTensorShape3D**](MlTensorShape3D.md) |  | 
**output_shape** | [**models::MlTensorShape3D**](MlTensorShape3D.md) |  | 
**input_no_data_handling** | [**models::MlModelInputNoDataHandling**](MlModelInputNoDataHandling.md) |  | 
**output_no_data_handling** | [**models::MlModelOutputNoDataHandling**](MlModelOutputNoDataHandling.md) |  | 
**output_measurement** | Option<[**models::Measurement**](Measurement.md)> | The measurement of the output band, e.g. the class names of a classification. Defaults to unitless. | [optional]
**input_dim_order** | Option<[**models::MlModelInputDimOrder**](MlModelInputDimOrder.md)> | The order of the model's tensor dimensions. Defaults to the bands last. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


