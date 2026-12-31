
# TimeGranularity

The unit of a time step.  `millis` to `days` have a fixed length, so all steps are equally long. `months` and `years` follow the calendar, so the length of the steps differs.

## Properties

Name | Type
------------ | -------------

## Example

```typescript
import type { TimeGranularity } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
} satisfies TimeGranularity

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as TimeGranularity
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


