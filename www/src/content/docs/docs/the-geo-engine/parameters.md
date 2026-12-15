---
title: Parameters
sidebar:
    order: 3
---

A [processing graph](/docs/the-geo-engine/processing-graphs) can declare named parameters.
A request binds values to them by name, e.g., `param.threshold=5`.
Geo Engine writes the values into a copy of the graph and computes the result of that copy.
The stored graph never changes.

Use parameters when one computation is needed with many values, e.g., a threshold, an expression, a time shift or a dataset to choose from.
Without parameters, every value would need its own registered processing graph and its own id.
With parameters, there is one stored graph or [layer](/docs/the-geo-engine/layers), and every request picks its values.
A [layer](#layers) exposes the parameters of its processing graph, so map clients can bind them on [OGC API Tiles](/docs/api/ogc#ogc-api-tiles), too.

## Declaring parameters

Parameters are declared in the `parameters` list of a processing graph, next to its `operator`.
The following processing graph computes an expression on the `ndvi` raster and lets requests change the expression:

```json
{
    "type": "Raster",
    "operator": {
        "type": "Expression",
        "params": {
            "expression": "A * 2",
            "outputType": "F32",
            "outputBand": {
                "name": "result",
                "measurement": {"type": "unitless"}
            },
            "mapNoData": false
        },
        "sources": {
            "raster": {
                "type": "GdalSource",
                "params": {"data": "ndvi"}
            }
        }
    },
    "parameters": [
        {
            "name": "expression",
            "type": "string",
            "title": "Expression",
            "targets": ["/operator/params/expression"]
        }
    ]
}
```

The default of a parameter is not a field of its declaration.
It is the value that stands at its targets in the graph, here `A * 2`.
So the graph without bindings is exactly the graph with all defaults bound, and every graph has a result descriptor without any bindings.

A declaration has these fields:

| Field         | Required | Meaning                                                                                                                              |
| ------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `name`        | yes      | The name that requests use. Letters, digits and underscores (`^[A-Za-z0-9_]+$`), unique in the graph.                                |
| `type`        | yes      | `number`, `integer`, `string` or `boolean`. It decides how a value is parsed and checked.                                            |
| `targets`     | yes      | One to 64 JSON Pointers into the graph. A binding writes its value at each of them.                                                  |
| `title`       | no       | A short title for clients that render a control, e.g., a slider or a text field.                                                     |
| `description` | no       | A description for such clients.                                                                                                      |
| `required`    | no       | If `true`, a data query without a binding for the parameter fails (see [Unbound parameters](#unbound-parameters)). Default: `false`. |
| `minimum`     | no       | The smallest allowed value. Only for `number` and `integer`.                                                                         |
| `maximum`     | no       | The largest allowed value. Only for `number` and `integer`.                                                                          |
| `enum`        | no       | The allowed values. Each must be of the parameter's type.                                                                            |

### Targets

A target is a [JSON Pointer (RFC 6901)](https://www.rfc-editor.org/rfc/rfc6901) into the processing graph as the API returns it, i.e., the JSON of `GET /processingGraphs/{id}`.
It is read from the root of the graph, one object key or array index per step.
The steps of the `data` target in the [example with several targets](#several-targets) are:

| Step                 | Selects                                        |
| -------------------- | ---------------------------------------------- |
| `/operator`          | The root operator                              |
| `/sources/rasters/1` | Its second raster input                        |
| `/sources/source`    | The input of that operator                     |
| `/params/data`       | The field of that operator that gets the value |

Together, they form the single pointer `/operator/sources/rasters/1/sources/source/params/data`.

A target must start with `/operator/`, so declarations cannot point at the `type` of the graph or at other declarations.
It must point at a value that exists in the graph and has the declared type: a number for `number`, a string for `string`, and `true` or `false` for `boolean`.
For `integer`, the field must be an integer field of the operator.
Geo Engine checks the graph as it serializes it again, so a field of a floating-point type holds, e.g., `1.0` and is no valid `integer` target, even if you wrote `1`.
Use `number` for such fields.
An object, an array, `null` or a field that is left out is not a valid target.
To turn an optional field into a parameter, write its value into the graph explicitly.
In a key, `~1` stands for `/` and `~0` for `~`.

Targets refer to the graph as Geo Engine returns it, which can differ from what you posted, e.g., in the format of numbers.
To find a pointer reliably, register the graph without `parameters`, read it with `GET /processingGraphs/{id}`, follow the keys of that JSON to the field, and register the graph again with `parameters`.

The name and the target are independent.
A parameter `threshold` may target a field called `value`, and any field without a declaration cannot be changed by a request.

### Several targets

One parameter can set several fields, e.g., the same dataset in two branches of a graph.
All of its targets must hold the same value, which is the default, and a binding sets all of them.
The following graph stacks a raster with the same raster one month earlier.
The parameter `data` selects the raster for both inputs, and `months` sets the shift of the second one:

```json
{
    "type": "Raster",
    "operator": {
        "type": "RasterStacker",
        "params": {
            "renameBands": {"type": "default"}
        },
        "sources": {
            "rasters": [
                {
                    "type": "GdalSource",
                    "params": {"data": "ndvi"}
                },
                {
                    "type": "TimeShift",
                    "params": {
                        "type": "relative",
                        "granularity": "months",
                        "value": -1
                    },
                    "sources": {
                        "source": {
                            "type": "GdalSource",
                            "params": {"data": "ndvi"}
                        }
                    }
                }
            ]
        }
    },
    "parameters": [
        {
            "name": "data",
            "type": "string",
            "title": "Dataset",
            "description": "The raster to compare with an earlier month",
            "enum": ["ndvi", "ndvi_3857"],
            "targets": ["/operator/sources/rasters/0/params/data", "/operator/sources/rasters/1/sources/source/params/data"]
        },
        {
            "name": "months",
            "type": "integer",
            "title": "Months back",
            "minimum": -12,
            "maximum": 0,
            "targets": ["/operator/sources/rasters/1/params/value"]
        }
    ]
}
```

To let clients set two fields separately, declare two parameters with one target each.

### Rules and limits

`POST /processingGraphs` validates the declarations and rejects the graph with `400 Bad Request` and the error `InvalidParameterDeclaration` if any of these rules is broken:

- The name is non-empty, consists of letters, digits and underscores, and is declared only once.
- The parameter has at least one target, every target is a valid JSON Pointer that starts with `/operator/`, and it points at an existing value of the declared type.
- All targets of one parameter hold the same value, and this default satisfies `minimum`, `maximum` and `enum`.
- No target is the same as another target or lies inside another target, also across parameters.
- `minimum` and `maximum` are finite, are only used for `number` and `integer`, and `minimum` is not greater than `maximum`.
- `enum` is not empty and holds only values of the declared type.
- A graph declares at most 64 parameters, and a parameter has at most 64 targets.

As every registered graph, the graph must also initialize with its defaults.
So the defaults must, e.g., refer to datasets that exist and that you can read.

## Binding values

### In the query string

Endpoints that take a processing graph id or a layer in the path accept one query parameter per bound parameter, with the prefix `param.`:

```http
GET /api/processingGraphs/{id}/metadata?param.expression=A%20*%203
```

Values in the query string are text and are parsed by the declared type:

| Type      | Accepted values                                                                                                       |
| --------- | --------------------------------------------------------------------------------------------------------------------- |
| `number`  | A finite decimal number, e.g., `0.5`, `-3` or `1e3`. Spaces around it are ignored.                                    |
| `integer` | A whole number without a decimal point or exponent, e.g., `-2`, but not `2.0` or `1e3`. Spaces around it are ignored. |
| `string`  | Any text of at most 4096 bytes, taken as it is.                                                                       |
| `boolean` | `true` or `false`, in lower case. Spaces around it are ignored.                                                       |

Encode values as usual for URLs.
In particular, a `+` in a query string means a space, so write `A%20%2B%201` for the expression `A + 1`.
Other query parameters are not affected, so `param.*` can be combined with the parameters of WMS, WFS, WCS and OGC API Tiles.

Parameter names are case-sensitive.
The prefix is case-sensitive on the REST endpoints and OGC API Tiles, so only `param.` binds there.
WMS, WFS and WCS ignore the case of query keys, so there `PARAM.shift=1` or `Param.shift=1` binds `shift`, too.
Binding the same name twice, also with prefixes in different cases, is an error.

### In a request body

Endpoints that take a JSON body accept a `bindings` object that maps parameter names to values, without the `param.` prefix:

```json
{
    "bindings": {
        "data": "ndvi",
        "months": -3
    }
}
```

Values may be JSON numbers, strings or booleans.
A string is parsed by the declared type, like a value from a query string, so `"months": "-3"` works, too.
For an `integer` parameter, a JSON number must be a whole number, e.g., `-3` or `-3.0`.
Other values are not converted to strings: a number or a boolean for a `string` parameter fails with `expected a string`.
`null`, arrays and objects are no valid values at all, and the body is rejected with a generic `400 Bad Request` when it is read.

### Unbound parameters

A parameter without a binding keeps its default.
Binding the default gives the same result as binding nothing, including the same [cache entries and ETags](#identity-caching-permissions-and-quota).

Whether a `required` parameter must be bound depends on what a request returns:

- Requests that only **describe** the graph use the default of an unbound `required` parameter like any other default.
  These are the result descriptor (`/metadata`), the provenance, WMS, WFS and WCS `GetCapabilities`, WCS `DescribeCoverage`, and the OGC API landing page, conformance, collections, tile sets and tile matrix sets.
  So a client can always read a description of the graph before it knows a value.
- Requests that return **data**, or a graph that a client can query or keep, fail with `400 Bad Request` if a `required` parameter is not bound.
  These are tiles, maps, features, coverages, plots, streams, footprints, and datasets from a processing graph or a layer.

`GET /processingGraphs/{id}` and `GET /processingGraphs/{id}/allMetadata/zip` return the stored graph with its declarations if the request binds nothing.
With bindings, they return the bound graph without declarations, so every `required` parameter must be bound.

A bound graph is always fully concrete: the bound values and the defaults of all other parameters are written into it, and it declares no parameters.
There is no way to bind only some parameters and keep the others open.
To build on a bound graph, embed its `operator` into another processing graph.
The declarations are not inherited, so the new graph must declare its own parameters, with pointers into the new graph.
Likewise, a dataset created from a bound graph is fixed to the bound values.

### Errors

A request with bindings that do not fit the declarations fails with `400 Bad Request`.
The REST endpoints, WFS, WCS and WMS `GetCapabilities` answer with the usual [error body](/docs/api/rest-api#errors):

```json
{
    "error": "InvalidParameterValue",
    "message": "Invalid value for parameter `months`: 1 is greater than the maximum 0"
}
```

| `error`                       | Cause                                                                                                                                                                                                              |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `UnknownParameter`            | The graph does not declare the name. This also applies to graphs without any parameters.                                                                                                                           |
| `InvalidParameterValue`       | The value cannot be parsed as the declared type, is a number that is not finite, violates `minimum`, `maximum` or `enum`, is a string longer than 4096 bytes, or the same name is bound twice in the query string. |
| `MissingRequiredParameter`    | A `required` parameter is not bound on a request that returns data or a bound graph.                                                                                                                               |
| `InvalidBoundProcessingGraph` | The value passes the declaration, but the graph with this value is no valid processing graph, e.g., an unknown `outputType`.                                                                                       |

OGC API Tiles answers with an OGC API exception, whose `title` is `Invalid processing graph parameter` and whose `detail` is the message above.
WMS `GetMap` answers with its usual exception report (XML, or JSON with `exceptions=application/json`), but with the status `400` instead of `200`.
On WMS, a name that is bound twice is rejected before the request is processed, so it gets the JSON error body, also on `GetMap`.

A value that passes the declaration can still be rejected when the graph is initialized, e.g., a dataset that does not exist or that you may not read.
Such errors are the same as for any other processing graph, so they are not always a `400`: OGC API Tiles answers with `500 Internal Server Error`, and WMS `GetMap` with an exception report and the status `200`.
Use `enum` to offer only values that work.

If the declarations of a layer's graph are invalid, e.g., in a layer definition file or a graph that a data connector builds, requests fail with `500 Internal Server Error`, because this is a fault of the catalogue and not of the request.

## Endpoints that accept bindings

| Endpoint                                                                                                       | Bindings          | `required` checked                    |
| -------------------------------------------------------------------------------------------------------------- | ----------------- | ------------------------------------- |
| `GET /processingGraphs/{id}`, `/allMetadata/zip`                                                               | `param.*`         | Only if anything is bound             |
| `GET /processingGraphs/{id}/metadata`, `/provenance`                                                           | `param.*`         | No                                    |
| `GET /processingGraphs/{id}/footprints`                                                                        | `param.*`         | Yes                                   |
| `GET /processingGraphs/{id}/rasterStream`, `/vectorStream` (WebSocket)                                         | `param.*`         | Yes                                   |
| `POST /datasetFromProcessingGraph/{id}`                                                                        | `bindings` (body) | Yes                                   |
| `GET /plot/{id}`, `GET /plot/{provider}/{layer}`                                                               | `param.*`         | Yes                                   |
| `GET /wms/{processingGraph}`, `/wfs/{processingGraph}`, `/wcs/{processingGraph}`                               | `param.*`         | `GetMap`, `GetFeature`, `GetCoverage` |
| `GET /ogc/{dataConnectorId}/{layerId}/…` (landing page, conformance, collections, tile matrix sets, tile sets) | `param.*`         | No                                    |
| `GET /ogc/{dataConnectorId}/{layerId}/collections/{layerId}/map/tiles/…` and `/coverage/tiles/…` (tiles)       | `param.*`         | Yes                                   |
| `POST /layers/{provider}/{layer}/dataset`                                                                      | `bindings` (body) | Yes                                   |

The capabilities documents of WMS, WFS and WCS and the links of OGC API Tiles repeat the bindings of the request.
A client that follows them, e.g., QGIS with the WMS URL `…/wms/{id}?param.expression=A%20*%203`, keeps the values.

`POST /datasetFromProcessingGraph/{id}` and `POST /layers/{provider}/{layer}/dataset` register the bound graph of a graph with parameters, because the new dataset refers to it permanently.
Binding nothing and binding the defaults register the same graph with the same id.
For a graph without parameters, `POST /datasetFromProcessingGraph/{id}` uses the stored graph as it is.
No other endpoint stores a bound graph.

## Layers

A layer has no parameters of its own.
Its parameters are those of its processing graph, visible in `processingGraph.parameters` of `GET /layers/{provider}/{layer}`.
Geo Engine binds the graph that the layer's source returns, so this is the same for the layer database and for data connectors.
Whether a data connector declares parameters in the graphs it builds is up to the connector.

OGC API Tiles serves a layer, so it binds the layer's parameters:

- The collections (`/collections` and `/collections/{layerId}`) and a single tile set (`/map/tiles/{tileMatrixSetId}`, `/coverage/tiles/{tileMatrixSetId}`) list the declarations in a `parameters` field, if there are any.
  The list of tile sets does not.
- All metadata, e.g., the extent of a collection, describes the graph with the bound values.
- The links to other resources of the layer repeat the bindings, including the templated tile link of a tile set.

A map tile with the expression `A * 3`:

```http
GET /api/ogc/{dataConnectorId}/{layerId}/collections/{layerId}/map/tiles/WebMercatorQuad/3/2/4?datetime=2014-04-01T12:00:00Z&param.expression=A%20*%203
```

A map client can therefore use the tile link of `GET …/map/tiles/WebMercatorQuad?param.expression=A%20*%203` without adding the bindings itself.

`POST /layers/{provider}/{layer}/processingGraphId` registers the layer's graph with its declarations, so its parameters stay open for all endpoints that take a processing graph id.

## Identity, caching, permissions and quota

- **Identity.**
  The id of a processing graph is the hash of its JSON, and the declarations are part of it.
  A bound graph is not stored, apart from the datasets above.
  You keep using the id of the stored graph or the layer, together with the bindings.
- **Metadata.**
  The bindings can change the result descriptor, e.g., the time extent or the bands.
  Send the same bindings to the metadata request as to the data requests, so that the description matches the data.
- **Caching.**
  Every value has its own URL, so HTTP caches keep one entry per value.
  The `ETag` of an OGC API map tile is computed from the bound graph: two values give two ETags, and binding the default gives the same ETag as binding nothing.
  Coverage tiles have no `ETag`.
  Operators are created from the bound graph, so the operator result cache, which is keyed by the JSON of an operator, keeps a separate entry per value.
- **Permissions.**
  Binding needs no extra permission.
  If you may read the layer or know the id of the processing graph, you may bind its parameters.
  The bound graph is checked like any other graph, so a value that selects a dataset you may not read fails.
- **Quota.**
  Computations with bindings are counted under the id of the stored graph (for a layer: the id of its registered graph), not under the bound graph.
  The quota log records this id, but not the bound values.
  A dataset created from a bound graph is the exception: its computation is counted under the id of the registered bound graph, because the dataset refers to that graph permanently.

## Examples

### curl

Register the processing graph of the [first example](#declaring-parameters), saved as `graph.json`, and keep its id:

```bash
curl -X POST http://localhost:3030/api/processingGraphs \
    -H "Authorization: Bearer $SESSION" \
    -H "Content-Type: application/json" \
    -d @graph.json
```

Get the result descriptor and a WMS map with the expression `A * 3`.
`--data-urlencode` with `-G` encodes the value and appends it to the query string:

```bash
curl -G "http://localhost:3030/api/processingGraphs/$ID/metadata" \
    -H "Authorization: Bearer $SESSION" \
    --data-urlencode "param.expression=A * 3"

curl -G "http://localhost:3030/api/wms/$ID" \
    -H "Authorization: Bearer $SESSION" \
    -d service=WMS -d version=1.3.0 -d request=GetMap -d "layers=$ID" -d styles= \
    -d crs=EPSG:4326 -d bbox=-90,-180,90,180 -d width=720 -d height=360 \
    -d format=image/png -d time=2014-04-01T12:00:00.000Z \
    --data-urlencode "param.expression=A * 3" \
    -o map.png
```

### Python

The [`geoengine` Python library](/docs/python/) declares parameters when it registers a processing graph:

```python
from datetime import datetime

import geoengine as ge

ge.initialize("http://localhost:3030/api")

graph = ge.register_processing_graph(
    {
        "type": "Raster",
        "operator": {
            "type": "Expression",
            "params": {
                "expression": "A * 2",
                "outputType": "F32",
                "outputBand": {"name": "result", "measurement": {"type": "unitless"}},
                "mapNoData": False,
            },
            "sources": {"raster": {"type": "GdalSource", "params": {"data": "ndvi"}}},
        },
    },
    parameters=[
        ge.ProcessingGraphParameter("expression", "string", ["/operator/params/expression"], title="Expression"),
    ],
)
```

A graph dict may also declare its parameters itself in a `parameters` field, like the JSON above; then leave out the `parameters` argument.
`graph.parameters()` lists the declarations as `ProcessingGraphParameter` objects, each with its `default`, the value in the graph:

```python
for parameter in graph.parameters():
    print(parameter.name, parameter.type, parameter.default)  # expression string A * 2
```

`graph.bind(...)` returns a new `ProcessingGraph` of the same registered graph that sends the bindings with every request, e.g., the result descriptor, `get_xarray`, `get_dataframe`, `wms_get_map_as_image`, `plot_json`, the streams, `definition()` and `save_as_dataset`.
The original `ProcessingGraph` does not change.
`bind` takes keyword arguments or a dict, and further calls add to the bindings:

```python
tripled = graph.bind(expression="A * 3")

data = tripled.get_xarray(
    ge.QueryRectangle(
        ge.BoundingBox2D(-180.0, -90.0, 180.0, 90.0),
        ge.TimeInterval(datetime(2014, 4, 1, 12, 0, 0)),
    ),
    spatial_resolution=ge.SpatialResolution(0.1, 0.1),
)
```

`bind` requests the result descriptor of the bound graph right away, so an undeclared name or an invalid value raises a `BadRequestException` there and not only at the first query.
A missing `required` parameter is not reported by `bind`; it fails at the first query that returns data.
`ge.processing_graph_by_id(id, bindings={...})` creates a bound `ProcessingGraph` from an id.

Values may be `int`, `float`, `str` or `bool`, or NumPy scalars of these types.
Bind `integer` parameters as `int`.
The library sends all values as text, like a query string, so the float `5.0` arrives as `"5.0"`, which an `integer` parameter rejects, unlike a JSON number `5.0` in a request body.

For a layer, `layer.parameters()` lists the parameters of its processing graph without a request.
`layer.as_processing_graph(bindings={...})` registers the layer's graph and returns it bound, and `layer.save_as_dataset(bindings={...})` creates a dataset from the bound graph:

```python
layer = ge.layer(layer_id, provider_id)

print([parameter.name for parameter in layer.parameters()])

task = layer.save_as_dataset(bindings={"expression": "A * 3"})
```

The generated API client `geoengine_api_client`, on which the library builds, takes the query bindings as a dict with the prefix, e.g., `bindings={"param.expression": "A * 3"}`, and the body models `RasterDatasetFromProcessingGraph` and `LayerToDataset` have a `bindings` field without the prefix.
