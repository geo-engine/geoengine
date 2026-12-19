
# ProblemDetails

An error response of the API: a problem details object of [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457), sent with the content type `application/problem+json`.  Only messages that may be shown to API users reach `detail` and `causes`; the full cause chain of the error is in the server log, under the `requestId`.

## Properties

Name | Type
------------ | -------------
`type` | string
`title` | string
`status` | number
`detail` | string
`causes` | Array&lt;string&gt;
`retryable` | boolean
`requestId` | string
`operator` | [FailedOperator](FailedOperator.md)

## Example

```typescript
import type { ProblemDetails } from '@geoengine/api-client'

// TODO: Update the object below with actual values
const example = {
  "type": null,
  "title": null,
  "status": null,
  "detail": null,
  "causes": null,
  "retryable": null,
  "requestId": null,
  "operator": null,
} satisfies ProblemDetails

console.log(example)

// Convert the instance to a JSON string
const exampleJSON: string = JSON.stringify(example)
console.log(exampleJSON)

// Parse the JSON string back to an object
const exampleParsed = JSON.parse(exampleJSON) as ProblemDetails
console.log(exampleParsed)
```

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


