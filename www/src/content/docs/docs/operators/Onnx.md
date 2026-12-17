---
title: ONNX
---

The `Onnx` operator applies a machine learning model to a raster stack.

The model gets all bands of its input as one NHWC tensor `[1, rows, columns, bands]` of its input
data type, which must be the data type of the input raster. A model with a 1×1 input and
output is applied to every pixel. Any other model is applied to each output tile: it reads the
tile's pixels and a halo of neighbouring pixels around them, and the central part of its output
becomes the tile. Model inputs and outputs may have at most 4096 rows and columns.

## Tile size and halo

The output tiles have the size of the model output, or `tileSize` if it is set.
The model reads `(input - tile) / 2` pixels around each tile and `(output - tile) / 2` pixels
are cut off each side of its output, per axis.
Both differences must be non-negative and even, so the model keeps the resolution and its halo
is symmetric. No-data pixels, also those of the halo outside the input's data, get the model's
no-data value, or NaN for float and 0 for integer input if the model has none.

| model input | model output | `tileSize` | tile                  | halo | cut off |
| ----------- | ------------ | ---------- | --------------------- | ---- | ------- |
| 512         | 512          | –          | 512                   | 0    | 0       |
| 572         | 388          | –          | 388                   | 92   | 0       |
| 640         | 640          | 512        | 512                   | 64   | 64      |
| 1           | 1            | –          | the input's tile size | 0    | 0       |

A model with a single output pixel for a larger input is rejected, as it would run once per
pixel. The input may have any tile size; the input tiles under each model window are read with
one query, by every window that touches them. A `ReTile` in front of a source with much larger
tiles than the model's therefore pays off only with the raster cache enabled.
Where the services (WMS, WCS, OGC API) need a `Warp` to reach the requested grid, it has tiles of
512: choose a `tileSize` that divides 512, e.g. 256 for a model of 572 to 388, as the model
otherwise runs about 3 times per output tile. Output already on the requested grid is read in
its own tiles.

## Resolution

A model that is registered as resolution independent runs on the resolution that is asked
for, e.g. on overview levels when zoomed out. Any other model runs on the full resolution of
its input for every zoom level and its output is downsampled, which is expensive when zoomed
out.

## Parameters

| Name     | Type             | Description                                                                                                                            | Examples     |
| -------- | ---------------- | -------------------------------------------------------------------------------------------------------------------------------------- | ------------ |
| model    | MlModelName      |                                                                                                                                        | `"my-model"` |
| tileSize | TileSize or null | The size of the output tiles `[rows, columns]`: the central part of the model output that<br>is kept. The whole model output if unset. | `[512,512]`  |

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
