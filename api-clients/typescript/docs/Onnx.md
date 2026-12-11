
# Onnx

The `Onnx` operator applies a machine learning model to a raster stack.  The model gets all bands of its input. A model with a 1×1 input and output is applied to every pixel. Any other model is applied to each output tile: it reads the tile\'s pixels and a halo of neighbouring pixels around them, and the central part of its output becomes the tile.  ## Tile size and halo  The output tiles have the size of the model output, or `tileSize` if it is set. The model reads `(input - tile) / 2` pixels around each tile and `(output - tile) / 2` pixels are cut off each side of its output, per axis. Both differences must be non-negative and even, so the model keeps the resolution and its halo is symmetric. Pixels of the halo outside the input\'s data are no-data.  | model input | model output | `tileSize` | tile | halo | cut off | |---|---|---|---|---|---| | 512 | 512 | – | 512 | 0 | 0 | | 572 | 388 | – | 388 | 92 | 0 | | 640 | 640 | 512 | 512 | 64 | 64 | | 1 | 1 | – | the input\'s tile size | 0 | 0 |  A model with a single output pixel for a larger input is rejected, as it would run once per pixel. The input may have any tile size; it is read tile by tile under each model window. A source with much larger tiles than the model\'s should get a `ReTile` in front.

## Properties

Name | Type
------------ | -------------
`type` | string
`params` | [OnnxParameters](OnnxParameters.md)
`sources` | [SingleRasterSource](SingleRasterSource.md)

## Example

```typescript
import type { Onnx } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "type": null,
  "params": null,
  "sources": null,
} satisfies Onnx

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as Onnx
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


