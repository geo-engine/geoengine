
# DetectionOutput

An output of a detection model, by its name, and the meaning of its columns.

## Properties

Name | Type
------------ | -------------
`name` | string
`columns` | [Array&lt;DetectionColumn&gt;](DetectionColumn.md)

## Example

```typescript
import type { DetectionOutput } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "name": null,
  "columns": null,
} satisfies DetectionOutput

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as DetectionOutput
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


