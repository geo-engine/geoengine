# \OgcwcsApi

All URIs are relative to *https://geoengine.io/api*

Method | HTTP request | Description
------------- | ------------- | -------------
[**wcs_handler**](OgcwcsApi.md#wcs_handler) | **GET** /wcs/{processingGraph} | OGC WCS endpoint



## wcs_handler

> String wcs_handler(processing_graph, request, boundingbox, format, gridbasecrs, gridoffsets, gridorigin, identifier, identifiers, nodatavalue, resx, resy, service, time, version, bindings)
OGC WCS endpoint

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**processing_graph** | **uuid::Uuid** | Processing graph id | [required] |
**request** | [**WcsRequest**](WcsRequest.md) | type of WCS request | [required] |
**boundingbox** | Option<**String**> |  |  |
**format** | Option<[**GetCoverageFormat**](GetCoverageFormat.md)> |  |  |
**gridbasecrs** | Option<**String**> |  |  |
**gridoffsets** | Option<**String**> |  |  |
**gridorigin** | Option<**String**> |  |  |
**identifier** | Option<**String**> |  |  |
**identifiers** | Option<**String**> |  |  |
**nodatavalue** | Option<**f64**> |  |  |
**resx** | Option<**f64**> |  |  |
**resy** | Option<**f64**> |  |  |
**service** | Option<[**WcsService**](WcsService.md)> |  |  |
**time** | Option<**String**> |  |  |
**version** | Option<**String**> |  |  |
**bindings** | Option<[**std::collections::HashMap<String, String>**](String.md)> | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. |  |

### Return type

**String**

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: text/xml

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)

