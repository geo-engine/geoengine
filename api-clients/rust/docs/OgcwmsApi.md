# \OgcwmsApi

All URIs are relative to *https://geoengine.io/api*

Method | HTTP request | Description
------------- | ------------- | -------------
[**wms_handler**](OgcwmsApi.md#wms_handler) | **GET** /wms/{processingGraph} | OGC WMS endpoint



## wms_handler

> std::path::PathBuf wms_handler(processing_graph, request, bbox, bgcolor, crs, elevation, exceptions, format, height, info_format, layer, layers, query_layers, service, sld, sld_body, styles, time, transparent, version, width, bindings)
OGC WMS endpoint

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**processing_graph** | **uuid::Uuid** | Processing graph id | [required] |
**request** | [**WmsRequest**](WmsRequest.md) | type of WMS request | [required] |
**bbox** | Option<**String**> |  |  |
**bgcolor** | Option<**String**> |  |  |
**crs** | Option<**String**> |  |  |
**elevation** | Option<**String**> |  |  |
**exceptions** | Option<**String**> |  |  |
**format** | Option<**String**> |  |  |
**height** | Option<**i32**> |  |  |
**info_format** | Option<**String**> |  |  |
**layer** | Option<**String**> |  |  |
**layers** | Option<**String**> |  |  |
**query_layers** | Option<**String**> |  |  |
**service** | Option<[**WmsService**](WmsService.md)> |  |  |
**sld** | Option<**String**> |  |  |
**sld_body** | Option<**String**> |  |  |
**styles** | Option<**String**> |  |  |
**time** | Option<**String**> |  |  |
**transparent** | Option<**bool**> |  |  |
**version** | Option<**String**> |  |  |
**width** | Option<**i32**> |  |  |
**bindings** | Option<[**std::collections::HashMap<String, String>**](String.md)> | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. |  |

### Return type

[**std::path::PathBuf**](std::path::PathBuf.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: image/png

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)

