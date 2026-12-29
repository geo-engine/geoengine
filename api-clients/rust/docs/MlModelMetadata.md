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
**output_measurement** | [**models::Measurement**](Measurement.md) | The measurement of the output band, e.g. the class names of a classification | 
**input_dim_order** | [**models::MlModelInputDimOrder**](MlModelInputDimOrder.md) | The order of the model's tensor dimensions | 
**resolution_independent** | Option<**bool**> | The model also gives meaningful results on coarser pixels than its training data, so it may run on overview levels. Otherwise, a zoomed-out map runs it on the full resolution. | [optional]
**detection** | Option<[**models::MlModelDetection**](MlModelDetection.md)> | How the outputs of a detection model are read into boxes, for `OnnxObjectDetection`. A model with it is no raster model: `outputShape` and `outputType` are not used, and `Onnx` rejects it. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


