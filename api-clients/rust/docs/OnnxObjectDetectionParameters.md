# OnnxObjectDetectionParameters

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**model** | **String** | The object-detection model to run. | 
**expected_resolution** | **f64** | The spatial resolution (in linear units per pixel) the model was trained at, positive. | 
**resolution_epsilon** | **f64** | Relative tolerance for the resolution check, not negative. A source is accepted when `|actual - expected| / expected <= resolution_epsilon`. | 
**conf_threshold** | **f32** | Confidence threshold applied to the decoded detections of every decoder, in [0, 1]. It also removes the filler rows of models that always return as many rows. | 
**iou_threshold** | **f32** | `IoU` threshold for the non-maximum suppression, in [0, 1]. Only the `yolo` decoder suppresses; for `boxes`, it is not used. | 
**overlap** | Option<**Vec<i32>**> | How far each model window reaches beyond its core on each side, in pixels `[rows, columns]`; neighbouring windows share twice as many. Less than half the model input per axis. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


