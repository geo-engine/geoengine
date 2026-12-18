
# MlModelInputDimOrder

The order of the dimensions of a model\'s input and output tensors, after an optional batch dimension: `[y, x, bands]` (`bandsLast`, e.g. `TensorFlow`) or `[bands, y, x]` (`bandsFirst`, e.g. `PyTorch`). Models of single pixels always get `[pixels, bands]`.  The height and width of a model may be dynamic; the input and output shapes of the metadata then give the tile size.

## Properties

Name | Type
------------ | -------------

## Example

```typescript
import type { MlModelInputDimOrder } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
} satisfies MlModelInputDimOrder

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as MlModelInputDimOrder
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


