
# LayerTileSet

OGC API tileset metadata of a layer, with the parameter declarations of the layer\'s processing graph.

## Properties

Name | Type
------------ | -------------
`parameters` | [Array&lt;ProcessingGraphParameter&gt;](ProcessingGraphParameter.md)

## Example

```typescript
import type { LayerTileSet } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "parameters": null,
} satisfies LayerTileSet

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as LayerTileSet
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


