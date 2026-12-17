# OnnxObjectDetectionParameters

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**model** | **String** | The object-detection model to run. | 
**expected_resolution** | **f64** | The spatial resolution (in linear units per pixel) the model was trained at, positive. | 
**resolution_epsilon** | **f64** | Relative tolerance for the resolution check, not negative. A source is accepted when `|actual - expected| / expected <= resolution_epsilon`. | 
**objectness** | **bool** | Whether the model's raw YOLO output, channel-major `[4 (+1) + classes, candidates]`, has an objectness score at channel 4 (YOLOv5/v6/v7) or starts with the class scores there (YOLOv8/v9/11). Exports with built-in NMS (e.g. the end-to-end export of `YOLOv10`) are not supported. | 
**num_classes** | **i32** | Number of object classes the model can predict, 1 to 256. | 
**conf_threshold** | **f32** | Confidence threshold applied to decoded detections, in [0, 1]. | 
**iou_threshold** | **f32** | `IoU` threshold for non-maximum suppression, in [0, 1]. | 
**overlap** | Option<**Vec<i32>**> | How far each model window reaches beyond its core on each side, in pixels `[rows, columns]`; neighbouring windows share twice as many. Less than half the model input per axis. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


