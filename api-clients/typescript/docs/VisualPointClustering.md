
# VisualPointClustering

The `VisualPointClustering` is a clustering operator for point collections that removes clutter and preserves the spatial structure of the input. The output is a point collection with a count and radius attribute. The operator utilizes the input resolution of the query to determine when points, being displayed as circles, would overlap. Moreover, it allows aggregating non-geo attributes to preserve the other columns of the input. For more information on the algorithm, cf. the paper [Beilschmidt, C. et al.: A Linear-Time Algorithm for the Aggregation and Visualization of Big Spatial Point Data. SIGSPATIAL/GIS 2017: 73:1-73:4](https://doi.org/10.1145/3139958.3140037).  An exemplary use case for this operator is the visualization of point data in an online map application. There, you can use this operator as the final step of the processing graph to cluster the points and display them as circles. These circles then pose a decluttered view of the data, e.g., via a WFS endpoint.  ## Aggregate Types  The following describes how the values of all points in a circle are aggregated. Missing values are ignored.  - `meanNumber`: The mean of all numbers. - `stringSample`: Up to three different texts or dates, separated by commas.   They are a random sample in which frequent values are more likely.   The same points in a circle always lead to the same sample, regardless of their order.  ## Time  `time` selects which points are clustered together. Except for `queryInterval`, the points form time slices that do not depend on the query. A query then returns circles of whole slices, even if it covers only a part of a slice. If a query covers several slices, the circles of different slices can overlap.  - `regular`: Slices of a fixed length, e.g., one month. A point counts in each slice its time intersects. - `allFeatures`: One slice with all points. - `featureTimes`: A new slice begins whenever a point starts or ends.   This suits points that are valid for a long time, e.g., stations.   It can be slow, because each query first reads the times of all points. - `queryInterval` (default): No slices. All points in the query time are clustered, so the circles depend on it.   This mode exists for older processing graphs.  `circleTime` selects the time of the circles.  - `points` (default): From the start of the first point of the circle to the end of the last one, limited to the slice. - `slice`: The whole slice.  ## Errors  If the source value `vector` is not a point collection, an error is thrown.  If multiple columns in `columnAggregates` have the same names, an error is thrown.  If `circleTime` is `slice` and `time` is `queryInterval`, an error is thrown. 

## Properties

Name | Type
------------ | -------------
`type` | string
`params` | [VisualPointClusteringParameters](VisualPointClusteringParameters.md)
`sources` | [SingleVectorSource](SingleVectorSource.md)

## Example

```typescript
import type { VisualPointClustering } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "type": null,
  "params": null,
  "sources": null,
} satisfies VisualPointClustering

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as VisualPointClustering
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


