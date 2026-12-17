
# ItemFilter

Which items, like the scenes of a STAC collection, the [`MultiBandGdalSource`] reads.

## Properties

Name | Type
------------ | -------------
`maxCloudCover` | number

## Example

```typescript
import type { ItemFilter } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "maxCloudCover": null,
} satisfies ItemFilter

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as ItemFilter
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


