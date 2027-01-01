
# MdPresentation

How the stored longitudes of an MD dataset are presented to queries.  - `raw`: the longitudes are presented as they are stored. - `wrap180`: the longitudes are stored as 0..360 degrees and presented as -180..180 degrees.

## Properties

Name | Type
------------ | -------------

## Example

```typescript
import type { MdPresentation } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
} satisfies MdPresentation

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as MdPresentation
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


