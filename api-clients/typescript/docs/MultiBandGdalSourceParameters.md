
# MultiBandGdalSourceParameters

Parameters for the [`MultiBandGdalSource`] operator.

## Properties

Name | Type
------------ | -------------
`data` | string
`itemFilter` | [ItemFilter](ItemFilter.md)

## Example

```typescript
import type { MultiBandGdalSourceParameters } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "data": null,
  "itemFilter": null,
} satisfies MultiBandGdalSourceParameters

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as MultiBandGdalSourceParameters
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


