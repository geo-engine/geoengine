
# FailedOperator

The operator of the submitted processing graph in which an error occurred.  A human-readable form names the operators from the root operator down to it, e.g. `RasterTypeConversion → RasterStacker → GdalSource (input 2)`, where an operator whose name is not unique among the inputs of its parent is followed by the number of its input. So the names and numbers identify the operator in the graph.

## Properties

Name | Type
------------ | -------------
`name` | string
`input` | number
`ancestors` | [Array&lt;OperatorAncestor&gt;](OperatorAncestor.md)

## Example

```typescript
import type { FailedOperator } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "name": null,
  "input": null,
  "ancestors": null,
} satisfies FailedOperator

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as FailedOperator
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


