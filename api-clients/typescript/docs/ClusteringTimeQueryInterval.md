
# ClusteringTimeQueryInterval

All points that intersect the query time.  The circles depend on the query, so a part of the query time can have other circles. This is the behavior of processing graphs without a `time`. Use one of the other modes for new graphs.

## Properties

Name | Type
------------ | -------------
`type` | string

## Example

```typescript
import type { ClusteringTimeQueryInterval } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "type": null,
} satisfies ClusteringTimeQueryInterval

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as ClusteringTimeQueryInterval
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


