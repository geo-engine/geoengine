# \ProcessingGraphsApi

All URIs are relative to *https://geoengine.io/api*

Method | HTTP request | Description
------------- | ------------- | -------------
[**dataset_from_processing_graph_handler**](ProcessingGraphsApi.md#dataset_from_processing_graph_handler) | **POST** /datasetFromProcessingGraph/{id} | Create a task for creating a new dataset from the result of the processing graph given by its `id` and the dataset parameters in the request body. Returns the id of the created task
[**get_processing_graph_all_metadata_zip_handler**](ProcessingGraphsApi.md#get_processing_graph_all_metadata_zip_handler) | **GET** /processingGraphs/{id}/allMetadata/zip | Gets a ZIP archive of the processing graph, its provenance and the output metadata.
[**get_processing_graph_footprints_handler**](ProcessingGraphsApi.md#get_processing_graph_footprints_handler) | **GET** /processingGraphs/{id}/footprints | Gets when and where the data of a raster processing graph may exist.
[**get_processing_graph_metadata_handler**](ProcessingGraphsApi.md#get_processing_graph_metadata_handler) | **GET** /processingGraphs/{id}/metadata | Gets the result metadata of a processing graph
[**get_processing_graph_provenance_handler**](ProcessingGraphsApi.md#get_processing_graph_provenance_handler) | **GET** /processingGraphs/{id}/provenance | Gets the provenance of all datasets used in a processing graph.
[**load_processing_graph_handler**](ProcessingGraphsApi.md#load_processing_graph_handler) | **GET** /processingGraphs/{id} | Retrieves an existing processing graph.
[**raster_stream_websocket**](ProcessingGraphsApi.md#raster_stream_websocket) | **GET** /processingGraphs/{id}/rasterStream | Query a processing graph raster result as a stream of tiles via a websocket connection.
[**register_processing_graph_handler**](ProcessingGraphsApi.md#register_processing_graph_handler) | **POST** /processingGraphs | Registers a new processing graph.
[**vector_stream_websocket**](ProcessingGraphsApi.md#vector_stream_websocket) | **GET** /processingGraphs/{id}/vectorStream | Query a processing graph vector result as a stream of features via a websocket connection.



## dataset_from_processing_graph_handler

> models::TaskResponse dataset_from_processing_graph_handler(id, raster_dataset_from_processing_graph)
Create a task for creating a new dataset from the result of the processing graph given by its `id` and the dataset parameters in the request body. Returns the id of the created task

The dataset is computed from the bound graph: `bindings` give the values, unbound parameters keep their defaults and every `required` parameter must be bound. If the graph has parameters, the bound graph is registered, because the dataset refers to it permanently. Unlike queries, which report under the graph `id`, the task reports its quota under the bound graph.

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**id** | **uuid::Uuid** | Processing graph id | [required] |
**raster_dataset_from_processing_graph** | [**RasterDatasetFromProcessingGraph**](RasterDatasetFromProcessingGraph.md) |  | [required] |

### Return type

[**models::TaskResponse**](TaskResponse.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)


## get_processing_graph_all_metadata_zip_handler

> std::path::PathBuf get_processing_graph_all_metadata_zip_handler(id, bindings)
Gets a ZIP archive of the processing graph, its provenance and the output metadata.

With bindings, the archive holds the bound graph and its provenance and metadata, and every `required` parameter must be bound, as for a query of the graph.

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**id** | **uuid::Uuid** | Processing graph id | [required] |
**bindings** | Option<[**std::collections::HashMap<String, String>**](String.md)> | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. |  |

### Return type

[**std::path::PathBuf**](std::path::PathBuf.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/zip

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)


## get_processing_graph_footprints_handler

> models::RasterFootprints get_processing_graph_footprints_handler(id, spatial_bounds, time_interval, attributes, limit, include_areas, bindings)
Gets when and where the data of a raster processing graph may exist.

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**id** | **uuid::Uuid** | Processing graph id | [required] |
**spatial_bounds** | **String** | `minX,minY,maxX,maxY` in the spatial reference of the processing graph. | [required] |
**time_interval** | **String** |  | [required] |
**attributes** | **String** |  | [required] |
**limit** | Option<**i32**> | The number of time steps to answer. At most, and by default, 100. |  |
**include_areas** | Option<**bool**> | Whether the answer has the boxes in which each time step may have data (the default). `false`: only which time steps have data, without `bounds`. This is much cheaper for catalogs that can count items, and it does not reject large areas that they can count. |  |
**bindings** | Option<[**std::collections::HashMap<String, String>**](String.md)> | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. |  |

### Return type

[**models::RasterFootprints**](RasterFootprints.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)


## get_processing_graph_metadata_handler

> models::TypedResultDescriptor get_processing_graph_metadata_handler(id, bindings)
Gets the result metadata of a processing graph

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**id** | **uuid::Uuid** | Processing graph id | [required] |
**bindings** | Option<[**std::collections::HashMap<String, String>**](String.md)> | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. |  |

### Return type

[**models::TypedResultDescriptor**](TypedResultDescriptor.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)


## get_processing_graph_provenance_handler

> Vec<models::ProvenanceEntry> get_processing_graph_provenance_handler(id, bindings)
Gets the provenance of all datasets used in a processing graph.

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**id** | **uuid::Uuid** | Processing graph id | [required] |
**bindings** | Option<[**std::collections::HashMap<String, String>**](String.md)> | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. |  |

### Return type

[**Vec<models::ProvenanceEntry>**](ProvenanceEntry.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)


## load_processing_graph_handler

> models::ProcessingGraph load_processing_graph_handler(id, bindings)
Retrieves an existing processing graph.

Without bindings, it returns the stored graph with its parameter declarations. With bindings, it returns the fully bound graph: the values are written into the graph and it has no declarations, so a client can embed it into another graph.

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**id** | **uuid::Uuid** | Processing graph id | [required] |
**bindings** | Option<[**std::collections::HashMap<String, String>**](String.md)> | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. |  |

### Return type

[**models::ProcessingGraph**](ProcessingGraph.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: application/json

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)


## raster_stream_websocket

> raster_stream_websocket(id, spatial_bounds, time_interval, attributes, result_type, bindings)
Query a processing graph raster result as a stream of tiles via a websocket connection.

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**id** | **uuid::Uuid** | Processing graph id | [required] |
**spatial_bounds** | [**SpatialPartition2D**](SpatialPartition2D.md) |  | [required] |
**time_interval** | **String** |  | [required] |
**attributes** | **String** |  | [required] |
**result_type** | [**RasterStreamWebsocketResultType**](RasterStreamWebsocketResultType.md) |  | [required] |
**bindings** | Option<[**std::collections::HashMap<String, String>**](String.md)> | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. |  |

### Return type

 (empty response body)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: Not defined

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)


## register_processing_graph_handler

> models::IdResponse register_processing_graph_handler(processing_graph)
Registers a new processing graph.

The graph may declare `parameters`. Each one names JSON Pointers (`targets`) into this graph; the values there are the defaults. The declarations are validated on registration.

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**processing_graph** | [**ProcessingGraph**](ProcessingGraph.md) |  | [required] |

### Return type

[**models::IdResponse**](IdResponse.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: application/json
- **Accept**: application/json

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)


## vector_stream_websocket

> vector_stream_websocket(id, spatial_bounds, time_interval, result_type, bindings)
Query a processing graph vector result as a stream of features via a websocket connection.

### Parameters


Name | Type | Description  | Required | Notes
------------- | ------------- | ------------- | ------------- | -------------
**id** | **uuid::Uuid** | Processing graph id | [required] |
**spatial_bounds** | [**BoundingBox2D**](BoundingBox2D.md) |  | [required] |
**time_interval** | **String** |  | [required] |
**result_type** | [**RasterStreamWebsocketResultType**](RasterStreamWebsocketResultType.md) |  | [required] |
**bindings** | Option<[**std::collections::HashMap<String, String>**](String.md)> | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. |  |

### Return type

 (empty response body)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: Not defined

[[Back to top]](#) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to Model list]](../README.md#documentation-for-models) [[Back to README]](../README.md)

