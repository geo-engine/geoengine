
# TimeStep

The length of a step in time, for example one month.  A series of steps is always counted from its reference time. If a month does not have the day of the reference, the step starts on the last day of this month. So monthly steps from 31 January 2024 start on 31 January, 29 February, 31 March and 30 April. For calendar months, use a reference on the first day of a month.  Requests can also use an ISO 8601 duration instead of the object, for example `\"P1M\"` for one month. Responses always contain the object.

## Properties

Name | Type
------------ | -------------
`granularity` | [TimeGranularity](TimeGranularity.md)
`step` | number

## Example

```typescript
import type { TimeStep } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "granularity": null,
  "step": null,
} satisfies TimeStep

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as TimeStep
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


