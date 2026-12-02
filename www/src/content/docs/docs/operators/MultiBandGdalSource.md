---
title: Multi Band GDAL Source
---

The [`MultiBandGdalSource`] is a source operator that reads multi-band raster data using GDAL.

## Parameters

| Name | Type   | Description                              | Examples                                        |
| ---- | ------ | ---------------------------------------- | ----------------------------------------------- |
| data | string | Dataset name or identifier to be loaded. | `"ndvi"`<br>`"sentinel-2-l2a_EPSG32632_U16_10"` |

## Examples

```json
{
    "type": "MultiBandGdalSource",
    "params": {
        "data": "sentinel-2-l2a_EPSG32632_U16_10"
    }
}
```
