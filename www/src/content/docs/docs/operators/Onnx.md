---
title: ONNX
---

The `Onnx` operator applies a machine learning model to a raster stack.

The model gets all bands of its input as one tensor of its input data type, which must be the
data type of the input raster, in the dimension order of its metadata. A model with a 1×1 input
and output is applied to every pixel. Any other model is applied to each output tile: it reads
the tile's pixels and a halo of neighbouring pixels around them, and its output becomes the
tile. Model inputs and outputs may have at most as many rows and columns as the largest tile
size of the server (`max_tile_size_pixels`, 2048 by default).

## Tiles and halo

The output tiles have the size of the model output.
The model reads `(input - output) / 2` pixels around each tile, per axis.
The difference must be non-negative and even, so the model keeps the resolution and its halo
is symmetric. No-data pixels, also those of the halo outside the input's data, get the model's
no-data value, or NaN for float and 0 for integer input if the model has none.

| model input | model output | tile                  | halo |
| ----------- | ------------ | --------------------- | ---- |
| 512         | 512          | 512                   | 0    |
| 572         | 388          | 388                   | 92   |
| 1           | 1            | the input's tile size | 0    |

A model with a single output pixel for a larger input is rejected, as it would run once per
pixel. The input may have any tile size; each band of a model window is read with one query,
so the input tiles under a window are read by every window that touches them. A `ReTile` in
front of a source with much larger tiles than the model's therefore pays off only with the
raster cache enabled.
Where the services (WMS, WCS, OGC API) need a `Warp` to reach the requested grid, it has tiles of
512, and each of them computes all model tiles it touches: up to 4 for a model output of 640,
whose border pixels also see less context than its centre. Crop such a model to an output of
512 inside the ONNX file. Output already on the requested grid is read in its own tiles.

## Resolution

A model that is registered as resolution independent runs on the resolution that is asked
for, e.g. on overview levels when zoomed out. Any other model runs on the full resolution of
its input for every zoom level and its output is downsampled with the method the request asks
for, which is expensive when zoomed out. The whole graph is then computed on the full
resolution, including inputs that do not lead to the model.

## Parameters

| Name  | Type        | Description | Examples     |
| ----- | ----------- | ----------- | ------------ |
| model | MlModelName |             | `"my-model"` |

## Sources

| Name   | Type           | Description                            |
| ------ | -------------- | -------------------------------------- |
| raster | RasterOperator | An operator that produces raster data. |

## Examples

```json
{
    "type": "Onnx",
    "params": {
        "model": "my-model"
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
