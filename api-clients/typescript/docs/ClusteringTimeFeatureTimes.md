
# ClusteringTimeFeatureTimes

Every start and end time of a point is a slice boundary, i.e., the slices are the intervals between consecutive boundaries.

## Properties

Name | Type
------------ | -------------
`type` | string

## Example

```typescript
import type { ClusteringTimeFeatureTimes } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "type": null,
} satisfies ClusteringTimeFeatureTimes

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as ClusteringTimeFeatureTimes
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


