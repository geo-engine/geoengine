
# TypedRasterOperator


## Properties

Name | Type
------------ | -------------
`operator` | [RasterOperator](RasterOperator.md)
`parameters` | [Array&lt;ProcessingGraphParameter&gt;](ProcessingGraphParameter.md)
`type` | string

## Example

```typescript
import type { TypedRasterOperator } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "operator": null,
  "parameters": null,
  "type": null,
} satisfies TypedRasterOperator

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as TypedRasterOperator
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


