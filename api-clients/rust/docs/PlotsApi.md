# \PlotsApi

All URIs are relative to *https://geoengine.io/api*

Method | HTTP request | Description
------------- | ------------- | -------------
[**get_layer_plot_handler**](PlotsApi.md#get_layer_plot_handler) | **GET** /plot/{provider}/{layer} | Generates the plot of a layer, e.g. of a plot in a project.
[**get_plot_handler**](PlotsApi.md#get_plot_handler) | **GET** /plot/{id} | Generates a plot.



## get_layer_plot_handler

> models::WrappedPlotOutput get_layer_plot_handler(bbox, time, provider, layer, crs, spatial_resolution, bindings)
Generates the plot of a layer, e.g. of a plot in a project.

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**bbox** | **String** |  | [required] |
**time** | **String** |  | [required] |
**provider** | **uuid::Uuid** | Data provider id | [required] |
**layer** | **String** | Layer id | [required] |
**crs** | Option<**String**> |  |  |
**spatial_resolution** | Option<**String**> | Optional resolution (in the units of `crs`) at which the plot may be computed.  If set, raster inputs are read at the coarsest overview level that is not coarser than this resolution, which speeds up plots of large areas at the cost of exactness. If omitted, raster inputs are read at their native resolution. |  |
**bindings** | Option<[**std::collections::HashMap<String, String>**](String.md)> | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. |  |

### Return type

[**models::WrappedPlotOutput**](WrappedPlotOutput.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)


## get_plot_handler

> models::WrappedPlotOutput get_plot_handler(bbox, time, id, crs, spatial_resolution, bindings)
Generates a plot.

# Example  1. Upload the file `plain_data.csv` with the following content:  ```csv a 1 2 ``` 2. Create a dataset from it using the \"Plain Data\" example at `/dataset`. 3. Create a statistics processing graph using the \"Statistics Plot\" example at `/processingGraphs`. 4. Generate the plot with this handler.

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**bbox** | **String** |  | [required] |
**time** | **String** |  | [required] |
**id** | **uuid::Uuid** | Processing graph id | [required] |
**crs** | Option<**String**> |  |  |
**spatial_resolution** | Option<**String**> | Optional resolution (in the units of `crs`) at which the plot may be computed.  If set, raster inputs are read at the coarsest overview level that is not coarser than this resolution, which speeds up plots of large areas at the cost of exactness. If omitted, raster inputs are read at their native resolution. |  |
**bindings** | Option<[**std::collections::HashMap<String, String>**](String.md)> | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. |  |

### Return type

[**models::WrappedPlotOutput**](WrappedPlotOutput.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)

