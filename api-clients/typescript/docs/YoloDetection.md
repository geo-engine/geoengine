
# YoloDetection

Raw YOLO candidates of the model\'s first output, `[channels, N]` (YOLOv8/11/26) or `[N, channels]` (YOLOv5/v7), after leading dimensions of 1: the box `cx cy w h`, an objectness if `objectness`, one score per class of the output measurement, which must be a classification, and an angle in radians if `angle`. The channel axis is the one whose length is this channel count. The operator suppresses overlapping boxes of a class.

## Properties

Name | Type
------------ | -------------
`decoder` | string
`objectness` | boolean
`angle` | boolean
`coordinates` | [DetectionCoordinates](DetectionCoordinates.md)

## Example

```typescript
import type { YoloDetection } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "decoder": null,
  "objectness": null,
  "angle": null,
  "coordinates": null,
} satisfies YoloDetection

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as YoloDetection
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


