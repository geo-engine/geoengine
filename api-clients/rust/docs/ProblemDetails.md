# ProblemDetails

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**r#type** | **String** | A URI that identifies the type of the problem, e.g. `https://geoengine.io/errors/unknown-dataset-name`. | 
**title** | **String** | A short summary of the type of the problem. | 
**status** | **i32** | The HTTP status code of the response. | 
**detail** | **String** | What went wrong in this occurrence of the problem. | 
**causes** | Option<**Vec<String>**> | The causes of `detail`, the most direct cause first. Omitted if there are none that may be shown. | [optional]
**retryable** | **bool** | Whether retrying the same request may succeed, e.g. after a timeout. | 
**request_id** | **uuid::Uuid** | The id of the request, also sent in the `x-request-id` header. Report it to the administrator to find the request in the server log. | 
**operator_path** | Option<**String**> | The path of the operator in the processing graph that failed, if the error occurred in one: the indices of the sources on the way from the root operator, e.g. `[0, 1]` for the second source of the first source of the root operator, and `[]` for the root operator. It always refers to the submitted processing graph, so it is missing if the error occurred in an operator that the server added to it or in a graph that the server optimized. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


