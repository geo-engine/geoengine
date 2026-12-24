---
title: OnnxObjectDetection
---

The `OnnxObjectDetection` operator runs an object-detection model on a raster
and emits the detections as polygons with a `class` and a `score` column.

The model runs on windows of its input size. Each window reaches `overlap` pixels beyond its
core on each side, so neighbouring windows share 2 × `overlap` pixels; the cores tile the raster. A
detection is kept only by the window whose core contains the centre of its box (after clipping
the box to the window), so an object in an overlap is usually reported once: two windows see
different surroundings and may place its box differently, and there is no non-maximum
suppression across windows.
Choose `overlap` at least half the size of the largest object, so that the window that keeps
an object sees all of it. Only boxes that intersect the query are returned.

## Inputs

The `OnnxObjectDetection` operator expects exactly one _raster_ input of data type `F32`, with
as many bands as the model reads. It may have any tile size. The model gets all bands of a window
as one `float32` tensor in the dimension order of its metadata and must output `float32`; its
input and output may have at most as many rows and columns as the largest tile size of the
server (`max_tile_size_pixels`, 2048 by default). No-data pixels, also those of a window outside
the input's data, get the model's no-data value, or 0 if it has none. Whether a window is
skipped follows the model's no-data handling, judged by the pixels of its core.

The input's spatial resolution must match the resolution the model was trained at; it is not
resampled, also not when zoomed out.

## Outputs

The output features carry the columns `class` (category) and `score` (float),
and the time interval of the time step that produced them.

## Parameters

| Name               | Type        | Description                                                                                                                                                                                                                                                                                    | Examples               |
| ------------------ | ----------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- |
| model              | MlModelName | The object-detection model to run.                                                                                                                                                                                                                                                             | `"my-detection-model"` |
| expectedResolution | number      | The spatial resolution (in linear units per pixel) the model was trained at, positive.                                                                                                                                                                                                         | `0.1`                  |
| resolutionEpsilon  | number      | Relative tolerance for the resolution check, not negative. A source is accepted when<br>`\|actual - expected\| / expected <= resolution_epsilon`.                                                                                                                                              | `0.01`                 |
| objectness         | boolean     | Whether the model's raw YOLO output, channel-major `[4 (+1) + classes, candidates]`, has an<br>objectness score at channel 4 (YOLOv5/v6/v7) or starts with the class scores there<br>(YOLOv8/v9/11). Exports with built-in NMS (e.g. the end-to-end export of `YOLOv10`) are not<br>supported. | `false`                |
| numClasses         | integer     | Number of object classes the model can predict, 1 to 256.                                                                                                                                                                                                                                      | `80`                   |
| confThreshold      | number      | Confidence threshold applied to decoded detections, in [0, 1].                                                                                                                                                                                                                                 | `0.5`                  |
| iouThreshold       | number      | `IoU` threshold for non-maximum suppression, in [0, 1].                                                                                                                                                                                                                                        | `0.5`                  |
| overlap            | array       | How far each model window reaches beyond its core on each side, in pixels `[rows, columns]`;<br>neighbouring windows share twice as many.<br>Less than half the model input per axis.                                                                                                          | `[32,32]`              |

## Sources

| Name   | Type           | Description                            |
| ------ | -------------- | -------------------------------------- |
| raster | RasterOperator | An operator that produces raster data. |

## Examples

```json
{
    "type": "OnnxObjectDetection",
    "params": {
        "model": "my-detection-model",
        "expectedResolution": 0.1,
        "resolutionEpsilon": 0.01,
        "objectness": false,
        "numClasses": 80,
        "confThreshold": 0.5,
        "iouThreshold": 0.5,
        "overlap": [32, 32]
    },
    "sources": {
        "raster": {
            "type": "GdalSource",
            "params": {
                "data": "example"
            }
        }
    }
}
```
