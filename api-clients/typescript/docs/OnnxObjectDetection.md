
# OnnxObjectDetection

The `OnnxObjectDetection` operator runs an object-detection model on a raster and emits the detections as polygons with a `class` and a `score` column.  The model runs on windows of its input size over all bands it expects. Neighbouring windows overlap by `overlap` pixels on each side; the centres of the windows without the overlap, the cores, tile the raster. A detection is kept only by the window whose core contains the centre of its box (after clipping the box to the window), so an object in an overlap is reported once. Choose `overlap` at least half the size of the largest object, so that the window that keeps an object sees all of it. Only boxes that intersect the query are returned.  ## Inputs  The `OnnxObjectDetection` operator expects exactly one _raster_ input. It may have any tile size. Its spatial resolution must match the resolution the model was trained at; it is not resampled.  ## Outputs  The output features carry the columns `class` (category) and `score` (float), and the time interval of the time step that produced them.

## Properties

Name | Type
------------ | -------------
`type` | string
`params` | [OnnxObjectDetectionParameters](OnnxObjectDetectionParameters.md)
`sources` | [SingleRasterSource](SingleRasterSource.md)

## Example

```typescript
import type { OnnxObjectDetection } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "type": null,
  "params": null,
  "sources": null,
} satisfies OnnxObjectDetection

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as OnnxObjectDetection
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


