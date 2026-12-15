# ProcessingGraphsApi

All URIs are relative to *https://geoengine.io/api*

| Method | HTTP request | Description |
|------------- | ------------- | -------------|
| [**datasetFromProcessingGraphHandler**](ProcessingGraphsApi.md#datasetfromprocessinggraphhandler) | **POST** /datasetFromProcessingGraph/{id} | Create a task for creating a new dataset from the result of the processing graph given by its &#x60;id&#x60; and the dataset parameters in the request body. Returns the id of the created task |
| [**getProcessingGraphAllMetadataZipHandler**](ProcessingGraphsApi.md#getprocessinggraphallmetadataziphandler) | **GET** /processingGraphs/{id}/allMetadata/zip | Gets a ZIP archive of the processing graph, its provenance and the output metadata. |
| [**getProcessingGraphFootprintsHandler**](ProcessingGraphsApi.md#getprocessinggraphfootprintshandler) | **GET** /processingGraphs/{id}/footprints | Gets when and where the data of a raster processing graph may exist. |
| [**getProcessingGraphMetadataHandler**](ProcessingGraphsApi.md#getprocessinggraphmetadatahandler) | **GET** /processingGraphs/{id}/metadata | Gets the result metadata of a processing graph |
| [**getProcessingGraphProvenanceHandler**](ProcessingGraphsApi.md#getprocessinggraphprovenancehandler) | **GET** /processingGraphs/{id}/provenance | Gets the provenance of all datasets used in a processing graph. |
| [**loadProcessingGraphHandler**](ProcessingGraphsApi.md#loadprocessinggraphhandler) | **GET** /processingGraphs/{id} | Retrieves an existing processing graph. |
| [**rasterStreamWebsocket**](ProcessingGraphsApi.md#rasterstreamwebsocket) | **GET** /processingGraphs/{id}/rasterStream | Query a processing graph raster result as a stream of tiles via a websocket connection. |
| [**registerProcessingGraphHandler**](ProcessingGraphsApi.md#registerprocessinggraphhandler) | **POST** /processingGraphs | Registers a new processing graph. |
| [**vectorStreamWebsocket**](ProcessingGraphsApi.md#vectorstreamwebsocket) | **GET** /processingGraphs/{id}/vectorStream | Query a processing graph vector result as a stream of features via a websocket connection. |



## datasetFromProcessingGraphHandler

> TaskResponse datasetFromProcessingGraphHandler(id, rasterDatasetFromProcessingGraph)

Create a task for creating a new dataset from the result of the processing graph given by its &#x60;id&#x60; and the dataset parameters in the request body. Returns the id of the created task

The dataset is computed from the bound graph: &#x60;bindings&#x60; give the values, unbound parameters keep their defaults and every &#x60;required&#x60; parameter must be bound. If the graph has parameters, the bound graph is registered, because the dataset refers to it permanently. Unlike queries, which report under the graph &#x60;id&#x60;, the task reports its quota under the bound graph.

### Example

```ts
import {
  Configuration,
  ProcessingGraphsApi,
} from '@geoengine/api-client';
import type { DatasetFromProcessingGraphHandlerRequest } from '@geoengine/api-client';

async function example() {
  console.log("🚀 Testing @geoengine/api-client SDK...");
  const config = new Configuration({ 
    // Configure HTTP bearer authorization: session_token
    accessToken: "YOUR BEARER TOKEN",
  });
  const api = new ProcessingGraphsApi(config);

  const body = {
    // string | Processing graph id
    id: 38400000-8cf0-11bd-b23e-10b96e4ef00d,
    // RasterDatasetFromProcessingGraph
    rasterDatasetFromProcessingGraph: ...,
  } satisfies DatasetFromProcessingGraphHandlerRequest;

  try {
    const data = await api.datasetFromProcessingGraphHandler(body);
    console.log(data);
  } catch (error) {
    console.error(error);
  }
}

// Run the test
example().catch(console.error);
```

### Parameters


| Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **id** | `string` | Processing graph id | [Defaults to `undefined`] |
| **rasterDatasetFromProcessingGraph** | [RasterDatasetFromProcessingGraph](RasterDatasetFromProcessingGraph.md) |  | |

### Return type

[**TaskResponse**](TaskResponse.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: `application/json`
- **Accept**: `application/json`


### HTTP response details
| Status code | Description | Response headers |
|-------------|-------------|------------------|
| **200** | Id of created task |  -  |

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


## getProcessingGraphAllMetadataZipHandler

> Blob getProcessingGraphAllMetadataZipHandler(id, bindings)

Gets a ZIP archive of the processing graph, its provenance and the output metadata.

With bindings, the archive holds the bound graph and its provenance and metadata, and every &#x60;required&#x60; parameter must be bound, as for a query of the graph.

### Example

```ts
import {
  Configuration,
  ProcessingGraphsApi,
} from '@geoengine/api-client';
import type { GetProcessingGraphAllMetadataZipHandlerRequest } from '@geoengine/api-client';

async function example() {
  console.log("🚀 Testing @geoengine/api-client SDK...");
  const config = new Configuration({ 
    // Configure HTTP bearer authorization: session_token
    accessToken: "YOUR BEARER TOKEN",
  });
  const api = new ProcessingGraphsApi(config);

  const body = {
    // string | Processing graph id
    id: 38400000-8cf0-11bd-b23e-10b96e4ef00d,
    // { [key: string]: string; } | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. (optional)
    bindings: ...,
  } satisfies GetProcessingGraphAllMetadataZipHandlerRequest;

  try {
    const data = await api.getProcessingGraphAllMetadataZipHandler(body);
    console.log(data);
  } catch (error) {
    console.error(error);
  }
}

// Run the test
example().catch(console.error);
```

### Parameters


| Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **id** | `string` | Processing graph id | [Defaults to `undefined`] |
| **bindings** | `{ [key: string]: string; }` | Values for the parameters of the processing graph, one query parameter &#x60;param.&lt;name&gt;&#x3D;&lt;value&gt;&#x60; per parameter, e.g. &#x60;param.threshold&#x3D;5&#x60;. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. | [Optional] |

### Return type

**Blob**

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: `application/zip`


### HTTP response details
| Status code | Description | Response headers |
|-------------|-------------|------------------|
| **200** | ZIP Archive |  -  |

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


## getProcessingGraphFootprintsHandler

> RasterFootprints getProcessingGraphFootprintsHandler(id, spatialBounds, timeInterval, attributes, limit, includeAreas, bindings)

Gets when and where the data of a raster processing graph may exist.

### Example

```ts
import {
  Configuration,
  ProcessingGraphsApi,
} from '@geoengine/api-client';
import type { GetProcessingGraphFootprintsHandlerRequest } from '@geoengine/api-client';

async function example() {
  console.log("🚀 Testing @geoengine/api-client SDK...");
  const config = new Configuration({ 
    // Configure HTTP bearer authorization: session_token
    accessToken: "YOUR BEARER TOKEN",
  });
  const api = new ProcessingGraphsApi(config);

  const body = {
    // string | Processing graph id
    id: 38400000-8cf0-11bd-b23e-10b96e4ef00d,
    // string | `minX,minY,maxX,maxY` in the spatial reference of the processing graph.
    spatialBounds: spatialBounds_example,
    // string
    timeInterval: timeInterval_example,
    // string
    attributes: attributes_example,
    // number | The number of time steps to answer. At most, and by default, 100. (optional)
    limit: 56,
    // boolean | Whether the answer has the boxes in which each time step may have data (the default). `false`: only which time steps have data, without `bounds`. This is much cheaper for catalogs that can count items, and it does not reject large areas that they can count. (optional)
    includeAreas: true,
    // { [key: string]: string; } | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. (optional)
    bindings: ...,
  } satisfies GetProcessingGraphFootprintsHandlerRequest;

  try {
    const data = await api.getProcessingGraphFootprintsHandler(body);
    console.log(data);
  } catch (error) {
    console.error(error);
  }
}

// Run the test
example().catch(console.error);
```

### Parameters


| Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **id** | `string` | Processing graph id | [Defaults to `undefined`] |
| **spatialBounds** | `string` | &#x60;minX,minY,maxX,maxY&#x60; in the spatial reference of the processing graph. | [Defaults to `undefined`] |
| **timeInterval** | `string` |  | [Defaults to `undefined`] |
| **attributes** | `string` |  | [Defaults to `undefined`] |
| **limit** | `number` | The number of time steps to answer. At most, and by default, 100. | [Optional] [Defaults to `undefined`] |
| **includeAreas** | `boolean` | Whether the answer has the boxes in which each time step may have data (the default). &#x60;false&#x60;: only which time steps have data, without &#x60;bounds&#x60;. This is much cheaper for catalogs that can count items, and it does not reject large areas that they can count. | [Optional] [Defaults to `undefined`] |
| **bindings** | `{ [key: string]: string; }` | Values for the parameters of the processing graph, one query parameter &#x60;param.&lt;name&gt;&#x3D;&lt;value&gt;&#x60; per parameter, e.g. &#x60;param.threshold&#x3D;5&#x60;. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. | [Optional] |

### Return type

[**RasterFootprints**](RasterFootprints.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: `application/json`


### HTTP response details
| Status code | Description | Response headers |
|-------------|-------------|------------------|
| **200** | The footprints per time step |  -  |
| **400** | Bad request |  -  |

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


## getProcessingGraphMetadataHandler

> TypedResultDescriptor getProcessingGraphMetadataHandler(id, bindings)

Gets the result metadata of a processing graph

### Example

```ts
import {
  Configuration,
  ProcessingGraphsApi,
} from '@geoengine/api-client';
import type { GetProcessingGraphMetadataHandlerRequest } from '@geoengine/api-client';

async function example() {
  console.log("🚀 Testing @geoengine/api-client SDK...");
  const config = new Configuration({ 
    // Configure HTTP bearer authorization: session_token
    accessToken: "YOUR BEARER TOKEN",
  });
  const api = new ProcessingGraphsApi(config);

  const body = {
    // string | Processing graph id
    id: 38400000-8cf0-11bd-b23e-10b96e4ef00d,
    // { [key: string]: string; } | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. (optional)
    bindings: ...,
  } satisfies GetProcessingGraphMetadataHandlerRequest;

  try {
    const data = await api.getProcessingGraphMetadataHandler(body);
    console.log(data);
  } catch (error) {
    console.error(error);
  }
}

// Run the test
example().catch(console.error);
```

### Parameters


| Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **id** | `string` | Processing graph id | [Defaults to `undefined`] |
| **bindings** | `{ [key: string]: string; }` | Values for the parameters of the processing graph, one query parameter &#x60;param.&lt;name&gt;&#x3D;&lt;value&gt;&#x60; per parameter, e.g. &#x60;param.threshold&#x3D;5&#x60;. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. | [Optional] |

### Return type

[**TypedResultDescriptor**](TypedResultDescriptor.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: `application/json`


### HTTP response details
| Status code | Description | Response headers |
|-------------|-------------|------------------|
| **200** | Result metadata of the processing graph |  -  |

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


## getProcessingGraphProvenanceHandler

> Array&lt;ProvenanceEntry&gt; getProcessingGraphProvenanceHandler(id, bindings)

Gets the provenance of all datasets used in a processing graph.

### Example

```ts
import {
  Configuration,
  ProcessingGraphsApi,
} from '@geoengine/api-client';
import type { GetProcessingGraphProvenanceHandlerRequest } from '@geoengine/api-client';

async function example() {
  console.log("🚀 Testing @geoengine/api-client SDK...");
  const config = new Configuration({ 
    // Configure HTTP bearer authorization: session_token
    accessToken: "YOUR BEARER TOKEN",
  });
  const api = new ProcessingGraphsApi(config);

  const body = {
    // string | Processing graph id
    id: 38400000-8cf0-11bd-b23e-10b96e4ef00d,
    // { [key: string]: string; } | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. (optional)
    bindings: ...,
  } satisfies GetProcessingGraphProvenanceHandlerRequest;

  try {
    const data = await api.getProcessingGraphProvenanceHandler(body);
    console.log(data);
  } catch (error) {
    console.error(error);
  }
}

// Run the test
example().catch(console.error);
```

### Parameters


| Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **id** | `string` | Processing graph id | [Defaults to `undefined`] |
| **bindings** | `{ [key: string]: string; }` | Values for the parameters of the processing graph, one query parameter &#x60;param.&lt;name&gt;&#x3D;&lt;value&gt;&#x60; per parameter, e.g. &#x60;param.threshold&#x3D;5&#x60;. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. | [Optional] |

### Return type

[**Array&lt;ProvenanceEntry&gt;**](ProvenanceEntry.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: `application/json`


### HTTP response details
| Status code | Description | Response headers |
|-------------|-------------|------------------|
| **200** | Provenance of used datasets |  -  |

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


## loadProcessingGraphHandler

> ProcessingGraph loadProcessingGraphHandler(id, bindings)

Retrieves an existing processing graph.

Without bindings, it returns the stored graph with its parameter declarations. With bindings, it returns the fully bound graph: the values are written into the graph and it has no declarations, so a client can embed it into another graph.

### Example

```ts
import {
  Configuration,
  ProcessingGraphsApi,
} from '@geoengine/api-client';
import type { LoadProcessingGraphHandlerRequest } from '@geoengine/api-client';

async function example() {
  console.log("🚀 Testing @geoengine/api-client SDK...");
  const config = new Configuration({ 
    // Configure HTTP bearer authorization: session_token
    accessToken: "YOUR BEARER TOKEN",
  });
  const api = new ProcessingGraphsApi(config);

  const body = {
    // string | Processing graph id
    id: 38400000-8cf0-11bd-b23e-10b96e4ef00d,
    // { [key: string]: string; } | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. (optional)
    bindings: ...,
  } satisfies LoadProcessingGraphHandlerRequest;

  try {
    const data = await api.loadProcessingGraphHandler(body);
    console.log(data);
  } catch (error) {
    console.error(error);
  }
}

// Run the test
example().catch(console.error);
```

### Parameters


| Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **id** | `string` | Processing graph id | [Defaults to `undefined`] |
| **bindings** | `{ [key: string]: string; }` | Values for the parameters of the processing graph, one query parameter &#x60;param.&lt;name&gt;&#x3D;&lt;value&gt;&#x60; per parameter, e.g. &#x60;param.threshold&#x3D;5&#x60;. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. | [Optional] |

### Return type

[**ProcessingGraph**](ProcessingGraph.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: `application/json`


### HTTP response details
| Status code | Description | Response headers |
|-------------|-------------|------------------|
| **200** | Processing graph loaded from database |  -  |

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


## rasterStreamWebsocket

> rasterStreamWebsocket(id, spatialBounds, timeInterval, attributes, resultType, bindings)

Query a processing graph raster result as a stream of tiles via a websocket connection.

### Example

```ts
import {
  Configuration,
  ProcessingGraphsApi,
} from '@geoengine/api-client';
import type { RasterStreamWebsocketRequest } from '@geoengine/api-client';

async function example() {
  console.log("🚀 Testing @geoengine/api-client SDK...");
  const config = new Configuration({ 
    // Configure HTTP bearer authorization: session_token
    accessToken: "YOUR BEARER TOKEN",
  });
  const api = new ProcessingGraphsApi(config);

  const body = {
    // string | Processing graph id
    id: 38400000-8cf0-11bd-b23e-10b96e4ef00d,
    // SpatialPartition2D
    spatialBounds: ...,
    // string
    timeInterval: timeInterval_example,
    // string
    attributes: attributes_example,
    // RasterStreamWebsocketResultType
    resultType: ...,
    // { [key: string]: string; } | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. (optional)
    bindings: ...,
  } satisfies RasterStreamWebsocketRequest;

  try {
    const data = await api.rasterStreamWebsocket(body);
    console.log(data);
  } catch (error) {
    console.error(error);
  }
}

// Run the test
example().catch(console.error);
```

### Parameters


| Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **id** | `string` | Processing graph id | [Defaults to `undefined`] |
| **spatialBounds** | [](.md) |  | [Defaults to `undefined`] |
| **timeInterval** | `string` |  | [Defaults to `undefined`] |
| **attributes** | `string` |  | [Defaults to `undefined`] |
| **resultType** | `RasterStreamWebsocketResultType` |  | [Defaults to `undefined`] [Enum: arrow] |
| **bindings** | `{ [key: string]: string; }` | Values for the parameters of the processing graph, one query parameter &#x60;param.&lt;name&gt;&#x3D;&lt;value&gt;&#x60; per parameter, e.g. &#x60;param.threshold&#x3D;5&#x60;. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. | [Optional] |

### Return type

`void` (Empty response body)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: Not defined


### HTTP response details
| Status code | Description | Response headers |
|-------------|-------------|------------------|
| **101** | Upgrade to websocket connection |  -  |

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


## registerProcessingGraphHandler

> IdResponse registerProcessingGraphHandler(processingGraph)

Registers a new processing graph.

The graph may declare &#x60;parameters&#x60;. Each one names JSON Pointers (&#x60;targets&#x60;) into this graph; the values there are the defaults. The declarations are validated on registration.

### Example

```ts
import {
  Configuration,
  ProcessingGraphsApi,
} from '@geoengine/api-client';
import type { RegisterProcessingGraphHandlerRequest } from '@geoengine/api-client';

async function example() {
  console.log("🚀 Testing @geoengine/api-client SDK...");
  const config = new Configuration({ 
    // Configure HTTP bearer authorization: session_token
    accessToken: "YOUR BEARER TOKEN",
  });
  const api = new ProcessingGraphsApi(config);

  const body = {
    // ProcessingGraph
    processingGraph: {"type":"Raster","operator":{"type":"Expression","params":{"expression":"A * 2","outputType":"F32","outputBand":{"name":"result","measurement":{"type":"unitless"}},"mapNoData":false},"sources":{"raster":{"type":"GdalSource","params":{"data":"ndvi"}}}},"parameters":[{"name":"expression","type":"string","title":"Expression","targets":["/operator/params/expression"]}]},
  } satisfies RegisterProcessingGraphHandlerRequest;

  try {
    const data = await api.registerProcessingGraphHandler(body);
    console.log(data);
  } catch (error) {
    console.error(error);
  }
}

// Run the test
example().catch(console.error);
```

### Parameters


| Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **processingGraph** | [ProcessingGraph](ProcessingGraph.md) |  | |

### Return type

[**IdResponse**](IdResponse.md)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: `application/json`
- **Accept**: `application/json`


### HTTP response details
| Status code | Description | Response headers |
|-------------|-------------|------------------|
| **200** | Id of generated resource |  -  |

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)


## vectorStreamWebsocket

> vectorStreamWebsocket(id, spatialBounds, timeInterval, resultType, bindings)

Query a processing graph vector result as a stream of features via a websocket connection.

### Example

```ts
import {
  Configuration,
  ProcessingGraphsApi,
} from '@geoengine/api-client';
import type { VectorStreamWebsocketRequest } from '@geoengine/api-client';

async function example() {
  console.log("🚀 Testing @geoengine/api-client SDK...");
  const config = new Configuration({ 
    // Configure HTTP bearer authorization: session_token
    accessToken: "YOUR BEARER TOKEN",
  });
  const api = new ProcessingGraphsApi(config);

  const body = {
    // string | Processing graph id
    id: 38400000-8cf0-11bd-b23e-10b96e4ef00d,
    // BoundingBox2D
    spatialBounds: ...,
    // string
    timeInterval: timeInterval_example,
    // RasterStreamWebsocketResultType
    resultType: ...,
    // { [key: string]: string; } | Values for the parameters of the processing graph, one query parameter `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. (optional)
    bindings: ...,
  } satisfies VectorStreamWebsocketRequest;

  try {
    const data = await api.vectorStreamWebsocket(body);
    console.log(data);
  } catch (error) {
    console.error(error);
  }
}

// Run the test
example().catch(console.error);
```

### Parameters


| Name | Type | Description  | Notes |
|------------- | ------------- | ------------- | -------------|
| **id** | `string` | Processing graph id | [Defaults to `undefined`] |
| **spatialBounds** | [](.md) |  | [Defaults to `undefined`] |
| **timeInterval** | `string` |  | [Defaults to `undefined`] |
| **resultType** | `RasterStreamWebsocketResultType` |  | [Defaults to `undefined`] [Enum: arrow] |
| **bindings** | `{ [key: string]: string; }` | Values for the parameters of the processing graph, one query parameter &#x60;param.&lt;name&gt;&#x3D;&lt;value&gt;&#x60; per parameter, e.g. &#x60;param.threshold&#x3D;5&#x60;. The value is parsed by the declared type of the parameter and is at most 4096 bytes long. A name that the graph does not declare is rejected with 400. Without a binding, a parameter keeps its default. | [Optional] |

### Return type

`void` (Empty response body)

### Authorization

[session_token](../README.md#session_token)

### HTTP request headers

- **Content-Type**: Not defined
- **Accept**: Not defined


### HTTP response details
| Status code | Description | Response headers |
|-------------|-------------|------------------|
| **101** | Upgrade to websocket connection |  -  |

[[Back to top]](#) [[Back to API list]](../README.md#api-endpoints) [[Back to Model list]](../README.md#models) [[Back to README]](../README.md)

