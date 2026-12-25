---
title: OnnxObjectDetection
---

The `OnnxObjectDetection` operator runs an object-detection model on a raster
and emits the detections as polygons with a `class` and a `score` column.

The model's metadata describes how its outputs are read into boxes, in its `detection`
object; a model without one is rejected. Two decoders exist:

- `yolo` reads raw YOLO candidates from the model's first output, `[channels, N]`
  (YOLOv8/11/26) or `[N, channels]` (YOLOv5/v7), after leading dimensions of 1. The channels
  are the box `cx cy w h`, an objectness if `objectness` is set (YOLOv5/v7), which multiplies
  the class scores, one score per class, and an angle in radians if `angle` is set (YOLO-OBB).
  The classes are those of the model's output measurement, which must be a classification:
  the first class channel is its first class value, and so on. The channel axis is the one
  whose length is this channel count; if both axes or none have it, the model is rejected.
  Overlapping boxes of a class are suppressed, the best score first.
- `boxes` reads rows of finished detections, e.g. of torchvision, the `TensorFlow` Object
  Detection API or Ultralytics' end-to-end export (`YOLOv10`, YOLO26). Its `outputs` name the
  model outputs, which may be numbers, and their columns: all of `x1 y1 x2 y2` or all of
  `cx cy w h` exactly once, `score` exactly once, `class` at most once and `ignore` any number
  of times. One output may hold all columns, or they are spread over several, each
  `[rows, columns]`, or `[rows]` for one column, with an optional batch of 1. The class may be
  a float or an integer; its value is looked up in the output measurement as it is, so
  labels that start at 1 need no offset. Without a `class` column, every row is class 0. The
  first value of the optional output `count` says how many rows are valid.

`coordinates` is `pixels` (the default) or `normalized` (0 to 1 of the model input) for both
decoders. For example, a `YOLOv8` export and a model of the `TensorFlow` Object Detection API:

```json
{"decoder": "yolo", "objectness": false, "angle": false, "coordinates": "pixels"}
```

```json
{
    "decoder": "boxes",
    "coordinates": "normalized",
    "outputs": [
        {"name": "detection_boxes", "columns": ["y1", "x1", "y2", "x2"]},
        {"name": "detection_scores", "columns": ["score"]},
        {"name": "detection_classes", "columns": ["class"]}
    ],
    "count": "num_detections"
}
```

Boxes with an angle are written as rotated rectangles, turned around their centre from the
x axis of the pixels towards their y axis, as the reference code of YOLO-OBB does; the
direction was taken from that code and checked with a `YOLOv8`-OBB model on a drawn image, but
not on real images. Suppression compares rotated boxes by the area of their intersection.
Upright boxes are cut at the window, rotated ones are not.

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
as one `float32` tensor in the dimension order of its metadata; its input may have at most as
many rows and columns as the largest tile size of the server (`max_tile_size_pixels`, 2048 by
default). The `outputShape` and `outputType` of its metadata are not used. No-data pixels, also
those of a window outside the input's data, get the model's no-data value, or 0 if it has none.
Whether a window is skipped follows the model's no-data handling, judged by the pixels of its
core.

The input's spatial resolution must match the resolution the model was trained at; it is not
resampled, also not when zoomed out.

## Outputs

The output features carry the columns `class` (category, with the classification of the
model's output measurement, if any, which names the classes) and `score` (float), and the
time interval of the time step that produced them.

## Parameters

| Name               | Type        | Description                                                                                                                                                                           | Examples               |
| ------------------ | ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- |
| model              | MlModelName | The object-detection model to run.                                                                                                                                                    | `"my-detection-model"` |
| expectedResolution | number      | The spatial resolution (in linear units per pixel) the model was trained at, positive.                                                                                                | `0.1`                  |
| resolutionEpsilon  | number      | Relative tolerance for the resolution check, not negative. A source is accepted when<br>`\|actual - expected\| / expected <= resolution_epsilon`.                                     | `0.01`                 |
| confThreshold      | number      | Confidence threshold applied to the decoded detections of every decoder, in [0, 1]. It also<br>removes the filler rows of models that always return as many rows.                     | `0.5`                  |
| iouThreshold       | number      | `IoU` threshold for the non-maximum suppression, in [0, 1]. Only the `yolo` decoder<br>suppresses; for `boxes`, it is not used.                                                       | `0.5`                  |
| overlap            | array       | How far each model window reaches beyond its core on each side, in pixels `[rows, columns]`;<br>neighbouring windows share twice as many.<br>Less than half the model input per axis. | `[32,32]`              |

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
