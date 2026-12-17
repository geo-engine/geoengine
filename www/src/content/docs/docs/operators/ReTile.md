---
title: ReTile
---

The `ReTile` operator re-tiles raster data onto a different tile grid without resampling.

Each output pixel is the input pixel at the same position (identity). The tile size can be
overridden via the parameters; by default the tiling specification's tile size is used.
The tiles start at the pixel edge nearest to (0, 0), as those of every raster.
A tile size smaller than the input's reads each input tile once per output tile that overlaps it.

## Inputs

The `ReTile` operator expects exactly one _raster_ input.

## Parameters

| Name     | Type             | Description                                                                                                                                                           | Examples    |
| -------- | ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- |
| tileSize | TileSize or null | Override the output tile size.<br>If `None`, the configured default tile size is used.<br>A size smaller than the input's reads each input tile once per output tile. | `[512,512]` |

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
