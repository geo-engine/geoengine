
# OperatorAncestor

An operator on the way from the root operator of a processing graph to the operator that failed.

## Properties

Name | Type
------------ | -------------
`name` | string
`input` | number

## Example

```typescript
import type { OperatorAncestor } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "name": null,
  "input": null,
} satisfies OperatorAncestor

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as OperatorAncestor
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


