---
title: OnnxObjectDetection
---

The `OnnxObjectDetection` operator runs an object-detection model on a raster
and emits the detections as polygons with a `class` and a `score` column.

The model runs on windows of its input size. Neighbouring windows overlap by `overlap` pixels
on each side; the centres of the windows without the overlap, the cores, tile the raster. A
detection is kept only by the window whose core contains the centre of its box (after clipping
the box to the window), so an object in an overlap is usually reported once: two windows see
different surroundings and may place its box differently, and there is no non-maximum
suppression across windows.
Choose `overlap` at least half the size of the largest object, so that the window that keeps
an object sees all of it. Only boxes that intersect the query are returned.

## Inputs

The `OnnxObjectDetection` operator expects exactly one _raster_ input of data type `F32`, with
as many bands as the model reads. It may have any tile size. The model gets all bands as one
NHWC `float32` tensor `[1, rows, columns, bands]` and must output `float32`; its input may have
at most 4096 rows and columns. No-data pixels, also those of a window outside the input's data,
get the model's no-data value, or 0 if it has none.

The input's spatial resolution must match the resolution the model was trained at; it is not
resampled, also not when zoomed out.

## Outputs

The output features carry the columns `class` (category) and `score` (float),
and the time interval of the time step that produced them.

## Parameters

| Name               | Type            | Description                                                                                                                                       | Examples                             |
| ------------------ | --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------ |
| model              | MlModelName     | The object-detection model to run.                                                                                                                | `"my-detection-model"`               |
| expectedResolution | number          | The spatial resolution (in linear units per pixel) the model was trained at, positive.                                                            | `0.1`                                |
| resolutionEpsilon  | number          | Relative tolerance for the resolution check, not negative. A source is accepted when<br>`\|actual - expected\| / expected <= resolution_epsilon`. | `0.01`                               |
| layout             | DetectionLayout | How the model's raw output tensor is interpreted.                                                                                                 | `{"yoloBoxes":{"objectness":false}}` |
| numClasses         | integer         | Number of object classes the model can predict, at most 256.                                                                                      | `80`                                 |
| confThreshold      | number          | Confidence threshold applied to decoded detections.                                                                                               | `0.5`                                |
| iouThreshold       | number          | `IoU` threshold for non-maximum suppression.                                                                                                      | `0.5`                                |
| overlap            | array           | How far neighbouring model windows overlap on each side, in pixels `[rows, columns]`.<br>Less than half the model input per axis.                 | `[32,32]`                            |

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
        "layout": {
            "yoloBoxes": {
                "objectness": false
            }
        },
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
