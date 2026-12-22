
# ProcessingGraphParameter

A named parameter of a processing graph.  A request binds a value to the parameter by its `name`. The value is written at every path in `targets`. The value that stands at the targets in the graph is the default, so the graph without bindings is the graph with all defaults bound.

## Properties

Name | Type
------------ | -------------
`name` | string
`type` | [ProcessingGraphParameterType](ProcessingGraphParameterType.md)
`targets` | Array&lt;string&gt;
`title` | string
`description` | string
`required` | boolean
`minimum` | number
`maximum` | number
`_enum` | [Array&lt;ProcessingGraphParameterValue&gt;](ProcessingGraphParameterValue.md)

## Example

```typescript
import type { ProcessingGraphParameter } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "name": threshold,
  "type": null,
  "targets": [/operator/params/expression],
  "title": null,
  "description": null,
  "required": null,
  "minimum": null,
  "maximum": null,
  "_enum": null,
} satisfies ProcessingGraphParameter

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as ProcessingGraphParameter
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


