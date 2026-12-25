# BoxesDetection

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**decoder** | **Decoder** |  (enum: boxes) | 
**coordinates** | Option<[**models::DetectionCoordinates**](DetectionCoordinates.md)> |  | [optional]
**outputs** | [**Vec<models::DetectionOutput>**](DetectionOutput.md) | The outputs and their columns: all of `x1 y1 x2 y2` or all of `cx cy w h` exactly once, `score` exactly once, `class` at most once and `ignore` any number of times. | 
**count** | Option<**String**> | The output whose first value says how many rows are valid. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


