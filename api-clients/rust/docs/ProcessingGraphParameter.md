# ProcessingGraphParameter

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**name** | **String** | The name of the parameter, unique in the graph. It consists of letters, digits and underscores, so it is safe in a query string. | 
**r#type** | [**models::ProcessingGraphParameterType**](ProcessingGraphParameterType.md) | The type of the value. It decides how a value from a query string is parsed. | 
**targets** | **Vec<String>** | JSON Pointers (RFC 6901) into the processing graph as the API serializes it, e.g. `/operator/params/expression`. The value is written at each of them, and all of them must hold the same default value. A parameter has at most 64 targets. | 
**title** | Option<**String**> | A short title for clients that render a control. | [optional]
**description** | Option<**String**> | A description for clients that render a control. | [optional]
**required** | Option<**bool**> | If `true`, a data query without a binding for this parameter fails. | [optional][default to false]
**minimum** | Option<**f64**> | The smallest allowed value of a `number` or `integer` parameter. | [optional]
**maximum** | Option<**f64**> | The largest allowed value of a `number` or `integer` parameter. | [optional]
**r#enum** | Option<[**Vec<models::ProcessingGraphParameterValue>**](ProcessingGraphParameterValue.md)> | The allowed values. Each must be of the parameter's type. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


