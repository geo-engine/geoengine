
# MultiBandGdalSource

The [`MultiBandGdalSource`] is a source operator that reads multi-band raster data using GDAL.  ## Item filter  Data that consists of items, like the scenes of a STAC collection, can be restricted to the items that pass `itemFilter`. With `maxCloudCover`, only items whose cloud cover in percent is at most this value are read; items without a cloud cover are left out. A value of 100 reads all items, as if no filter were given.  ## Errors  If the given dataset does not exist or is not readable, an error is thrown. If an item filter that leaves out items is given for data that cannot filter its items, like internal datasets or a STAC provider without a `cloudCoverProperty`, an error is thrown.

## Properties

Name | Type
------------ | -------------
`type` | string
`params` | [MultiBandGdalSourceParameters](MultiBandGdalSourceParameters.md)

## Example

```typescript
import type { MultiBandGdalSource } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "type": null,
  "params": null,
} satisfies MultiBandGdalSource

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as MultiBandGdalSource
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


