
# MlModelDetection

How the outputs of a detection model are read into boxes, by the decoder `yolo` or `boxes`.

## Properties

Name | Type
------------ | -------------
`decoder` | string
`objectness` | boolean
`angle` | boolean
`coordinates` | [DetectionCoordinates](DetectionCoordinates.md)
`outputs` | [Array&lt;DetectionOutput&gt;](DetectionOutput.md)
`count` | string

## Example

```typescript
import type { MlModelDetection } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "decoder": null,
  "objectness": null,
  "angle": null,
  "coordinates": null,
  "outputs": null,
  "count": null,
} satisfies MlModelDetection

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as MlModelDetection
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


