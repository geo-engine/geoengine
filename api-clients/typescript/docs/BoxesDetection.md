
# BoxesDetection

Rows of finished detections, read from the outputs by name, e.g. of torchvision, the `TensorFlow` Object Detection API or Ultralytics\' end-to-end export. Their columns are spread over one or more outputs of `[rows, columns]`, or `[rows]` for one column, with an optional batch of 1. The class value is looked up in the output measurement as it is; without a `class` column, every row is class 0.

## Properties

Name | Type
------------ | -------------
`decoder` | string
`coordinates` | [DetectionCoordinates](DetectionCoordinates.md)
`outputs` | [Array&lt;DetectionOutput&gt;](DetectionOutput.md)
`count` | string

## Example

```typescript
import type { BoxesDetection } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "decoder": null,
  "coordinates": null,
  "outputs": null,
  "count": null,
} satisfies BoxesDetection

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as BoxesDetection
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


