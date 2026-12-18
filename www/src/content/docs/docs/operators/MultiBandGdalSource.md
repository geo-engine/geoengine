---
title: Multi Band GDAL Source
---

The [`MultiBandGdalSource`] is a source operator that reads multi-band raster data using GDAL.

## Item filter

Data that consists of items, like the scenes of a STAC collection, can be restricted to the
items that pass `itemFilter`. With `maxCloudCover`, only items whose cloud cover in percent is
at most this value are read; items without a cloud cover are left out. A value of 100 reads all
items, as if no filter were given.

## Errors

If the given dataset does not exist or is not readable, an error is thrown.
If an item filter that leaves out items is given for data that cannot filter its items, like
internal datasets or a STAC provider without a `cloudCoverProperty`, an error is thrown.

## Parameters

| Name       | Type               | Description                              | Examples                            |
| ---------- | ------------------ | ---------------------------------------- | ----------------------------------- |
| data       | string             | Dataset name or identifier to be loaded. | `"sentinel-2-l2a_EPSG32632_U16_10"` |
| itemFilter | ItemFilter or null |                                          | `{"maxCloudCover":20}`              |

## Examples

```json
{
    "type": "MultiBandGdalSource",
    "params": {
        "data": "sentinel-2-l2a_EPSG32632_U16_10"
    }
}
```

```json
{
    "type": "MultiBandGdalSource",
    "params": {
        "data": "sentinel-2-l2a_EPSG32632_U16_10",
        "itemFilter": {
            "maxCloudCover": 20
        }
    }
}
```
