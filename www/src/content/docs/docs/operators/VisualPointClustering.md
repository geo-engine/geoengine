---
title: Visual Point Clustering
---

The `VisualPointClustering` is a clustering operator for point collections that removes clutter and preserves the spatial structure of the input.
The output is a point collection with a count and radius attribute.
The operator utilizes the input resolution of the query to determine when points, being displayed as circles, would overlap.
Moreover, it allows aggregating non-geo attributes to preserve the other columns of the input.
For more information on the algorithm, cf. the paper [Beilschmidt, C. et al.: A Linear-Time Algorithm for the Aggregation and Visualization of Big Spatial Point Data. SIGSPATIAL/GIS 2017: 73:1-73:4](https://doi.org/10.1145/3139958.3140037).

An exemplary use case for this operator is the visualization of point data in an online map application.
There, you can use this operator as the final step of the processing graph to cluster the points and display them as circles.
These circles then pose a decluttered view of the data, e.g., via a WFS endpoint.

## Aggregate Types

The following describes how the values of all points in a circle are aggregated.
Missing values are ignored.

- `meanNumber`: The mean of all numbers.
- `stringSample`: Up to three different texts or dates, separated by commas.
  They are a random sample in which frequent values are more likely.
  The same points in a circle always lead to the same sample, regardless of their order.

## Time

`time` selects which points are clustered together.
Except for `queryInterval`, the points form time slices that do not depend on the query.
A query then returns circles of whole slices, even if it covers only a part of a slice.
If a query covers several slices, the circles of different slices can overlap.

- `regular`: Slices of a fixed length, e.g., one month. A point counts in each slice its time intersects.
- `allFeatures`: One slice with all points.
- `featureTimes`: A new slice begins whenever a point starts or ends.
  This suits points that are valid for a long time, e.g., stations.
  It can be slow, because each query first reads the times of all points.
- `queryInterval` (default): No slices. All points in the query time are clustered, so the circles depend on it.
  This mode exists for older processing graphs.

`circleTime` selects the time of the circles.

- `points` (default): From the start of the first point of the circle to the end of the last one, limited to the slice.
- `slice`: The whole slice.

## Errors

If the source value `vector` is not a point collection, an error is thrown.

If multiple columns in `columnAggregates` have the same names, an error is thrown.

If `circleTime` is `slice` and `time` is `queryInterval`, an error is thrown.

## Parameters

| Name             | Type           | Description                                                                                                                                                 | Examples                                                                                                                                                                             |
| ---------------- | -------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| minRadiusPx      | number         | Minimum circle radius in pixels.                                                                                                                            | `8`<br>`10`                                                                                                                                                                          |
| deltaPx          | number         | Minimum circle-to-circle distance in pixels.                                                                                                                | `1`                                                                                                                                                                                  |
| resolution       | number         | Spatial resolution used during clustering.                                                                                                                  | `0.5`<br>`1`                                                                                                                                                                         |
| radiusColumn     | string         | Column name used to store the cluster radius.                                                                                                               | `"__radius"`                                                                                                                                                                         |
| countColumn      | string         | Column name used to store the number of clustered points.                                                                                                   | `"__count"`                                                                                                                                                                          |
| columnAggregates | object         | Map of source columns to aggregation definitions used for clustered output attributes.                                                                      | `{"population":{"columnName":"mean_population","aggregateType":"meanNumber","measurement":{"type":"unitless"}},"name":{"columnName":"sample_names","aggregateType":"stringSample"}}` |
| time             | ClusteringTime | Which points are clustered together, depending on their times.<br><br>If omitted, all points that intersect the query time are clustered (`queryInterval`). | `{"type":"regular","step":{"granularity":"months","step":1}}`                                                                                                                        |
| circleTime       | CircleTime     | The time of the circles.<br><br>If omitted, it is the time of their points (`points`).                                                                      | `"points"`                                                                                                                                                                           |

## Sources

| Name   | Type           | Description                            |
| ------ | -------------- | -------------------------------------- |
| vector | VectorOperator | An operator that produces vector data. |

## Examples

```json
{
    "type": "VisualPointClustering",
    "params": {
        "minRadiusPx": 8,
        "deltaPx": 1,
        "resolution": 0.5,
        "radiusColumn": "__radius",
        "countColumn": "__count",
        "columnAggregates": {
            "population": {
                "columnName": "mean_population",
                "aggregateType": "meanNumber",
                "measurement": {
                    "type": "unitless"
                }
            },
            "name": {
                "columnName": "sample_names",
                "aggregateType": "stringSample"
            }
        },
        "time": {
            "type": "regular",
            "step": {
                "granularity": "months",
                "step": 1
            }
        },
        "circleTime": "points"
    },
    "sources": {
        "vector": {
            "type": "OgrSource",
            "params": {
                "data": "places",
                "attributeProjection": ["name", "population"]
            }
        }
    }
}
```
