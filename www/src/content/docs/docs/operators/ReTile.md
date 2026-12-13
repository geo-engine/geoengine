---
title: ReTile
---

The `ReTile` operator re-tiles raster data onto a different tile grid without resampling.

Each output pixel is the input pixel at the same position (identity). The tile size can be
overridden via the parameters; by default the tiling specification's tile size is used.
The tiles start where those of the input start, or at the pixel edge nearest to `tileOrigin`.
Re-tiling does not change pixel values, but it costs a copy of the pixels, and a downstream
operator that needs another tiling, e.g. that of its other inputs, re-tiles again.

## Inputs

The `ReTile` operator expects exactly one _raster_ input.

## Parameters

| Name       | Type                 | Description                                                                                                                                                                                                                                                             | Examples    |
| ---------- | -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- |
| tileSize   | TileSize or null     | Override the output tile size.<br>If `None`, the configured default tile size is used.                                                                                                                                                                                  | `[512,512]` |
| tileOrigin | Coordinate2D or null | Where tile (0, 0) of the output is anchored, in the coordinates of its spatial reference.<br>Snapped to the nearest pixel edge of every grid, e.g. of each overview level, so it need<br>not be a pixel edge. If `None`, the output keeps the tile origin of the input. |             |

## Sources

| Name   | Type           | Description                            |
| ------ | -------------- | -------------------------------------- |
| raster | RasterOperator | An operator that produces raster data. |

## Examples

```json
{
    "type": "ReTile",
    "params": {
        "tileSize": [512, 512]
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
