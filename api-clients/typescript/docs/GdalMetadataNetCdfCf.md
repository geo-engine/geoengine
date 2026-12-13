
# GdalMetadataNetCdfCf

Meta data for 4D `NetCDF` CF datasets

## Properties

Name | Type
------------ | -------------
`type` | string
`resultDescriptor` | [RasterResultDescriptor](RasterResultDescriptor.md)
`params` | [GdalDatasetParameters](GdalDatasetParameters.md)
`start` | number
`end` | number
`step` | [TimeStep](TimeStep.md)
`bandOffset` | number
`cacheTtl` | number
`tileSize` | Array&lt;number&gt;
`tileOrigin` | [Coordinate2D](Coordinate2D.md)

## Example

```typescript
import type { GdalMetadataNetCdfCf } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "type": null,
  "resultDescriptor": null,
  "params": null,
  "start": null,
  "end": null,
  "step": null,
  "bandOffset": null,
  "cacheTtl": null,
  "tileSize": null,
  "tileOrigin": null,
} satisfies GdalMetadataNetCdfCf

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as GdalMetadataNetCdfCf
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


