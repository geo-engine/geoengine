# FailedOperator

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**name** | **String** | The name of the operator, its `type` in the processing graph, e.g. `GdalSource`. | 
**input** | Option<**i32**> | The 1-based number of the input of its parent at which the operator is, in the order in which the inputs are written. Only present if another input of the parent has an operator of the same name, so that the name alone does not tell which input failed. | [optional]
**path** | **Vec<i32>** | The position of the operator: the indices of the sources on the way from the root operator, e.g. `[0, 1]` for the second source of the first source of the root operator, and `[]` for the root operator. | 
**ancestors** | [**Vec<models::OperatorAncestor>**](OperatorAncestor.md) | The operators from the root operator down to the parent of the operator, empty for the root operator. | 

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


