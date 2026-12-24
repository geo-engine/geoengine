---
title: ReTile
---

The `ReTile` operator re-tiles raster data onto a different tile grid without resampling.

Each output pixel is the input pixel at the same position (identity).

## Inputs

The `ReTile` operator expects exactly one _raster_ input.

## Parameters

| Name     | Type     | Description                                                                                                                      | Examples    |
| -------- | -------- | -------------------------------------------------------------------------------------------------------------------------------- | ----------- |
| tileSize | TileSize | The output tile size.<br>A size that is not a multiple of the input's reads input tiles once per output tile that overlaps them. | `[512,512]` |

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
