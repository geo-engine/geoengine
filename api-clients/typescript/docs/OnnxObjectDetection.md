
# OnnxObjectDetection

The `OnnxObjectDetection` operator runs an object-detection model on a raster and emits the detections as polygons with a `class` and a `score` column.  The model runs on windows of its input size. Each window reaches `overlap` pixels beyond its core on each side, so neighbouring windows share 2 × `overlap` pixels; the cores tile the raster. A detection is kept only by the window whose core contains the centre of its box (after clipping the box to the window), so an object in an overlap is usually reported once: two windows see different surroundings and may place its box differently, and there is no non-maximum suppression across windows. Choose `overlap` at least half the size of the largest object, so that the window that keeps an object sees all of it. Only boxes that intersect the query are returned.  ## Inputs  The `OnnxObjectDetection` operator expects exactly one _raster_ input of data type `F32`, with as many bands as the model reads. It may have any tile size. The model gets all bands of a window as one `float32` tensor in the dimension order of its metadata and must output `float32`; its input and output may have at most as many rows and columns as the largest tile size of the server (`max_tile_size_pixels`, 2048 by default). No-data pixels, also those of a window outside the input\'s data, get the model\'s no-data value, or 0 if it has none. Whether a window is skipped follows the model\'s no-data handling, judged by the pixels of its core.  The input\'s spatial resolution must match the resolution the model was trained at; it is not resampled, also not when zoomed out.  ## Outputs  The output features carry the columns `class` (category) and `score` (float), and the time interval of the time step that produced them.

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


