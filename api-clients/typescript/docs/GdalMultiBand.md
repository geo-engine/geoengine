
# GdalMultiBand


## Properties

Name | Type
------------ | -------------
`type` | string
`resultDescriptor` | [RasterResultDescriptor](RasterResultDescriptor.md)
`cacheTtl` | number
`tileSize` | Array&lt;number&gt;

## Example

```typescript
import type { GdalMultiBand } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "type": null,
  "resultDescriptor": null,
  "cacheTtl": null,
  "tileSize": null,
} satisfies GdalMultiBand

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as GdalMultiBand
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


