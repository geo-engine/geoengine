---
sidebar_label: processing_graph
title: processing_graph
---

A processing graph representation and methods on processing graphs

## ProcessingGraphId Objects

```python
class ProcessingGraphId()
```

A wrapper around a processing graph UUID

#### \_\_init\_\_

```python
def __init__(processing_graph_id: UUID | str) -> None
```

Create a new ProcessingGraphId from an UUID or uuid as str

#### from\_response

```python
@classmethod
def from_response(cls, response: geoc.IdResponse) -> ProcessingGraphId
```

Create a `ProcessingGraphId` from an http response

## RasterStreamProcessing Objects

```python
class RasterStreamProcessing()
```

Helper class to process raster stream data

#### read\_arrow\_ipc

```python
@classmethod
def read_arrow_ipc(cls, arrow_ipc: bytes) -> pa.RecordBatch
```

Read an Arrow IPC file from a byte array

#### process\_bytes

```python
@classmethod
def process_bytes(cls, tile_bytes: bytes | None) -> RasterTile2D | None
```

Process a tile from a byte array

#### merge\_tiles

```python
@classmethod
def merge_tiles(cls, tiles: list[xr.DataArray]) -> xr.DataArray | None
```

Merge a list of tiles into a single xarray

## ProcessingGraph Objects

```python
class ProcessingGraph()
```

Holds a processing graph id and allows querying data

A processing graph can declare parameters (see `parameters`). A `ProcessingGraph` can carry
bindings, i.e. values for these parameters (see `bind`). All queries of a `ProcessingGraph` with
bindings, including its result descriptor, use the graph with these values. Without bindings,
the parameters keep their defaults.

A `required` parameter without a binding is not reported when the `ProcessingGraph` is created
or bound, because the result descriptor is computed with the defaults. It fails with a
`BadRequestException` at the first query that returns data (e.g. `get_xarray`, the streams,
the plots, `save_as_dataset`), also if the `ProcessingGraph` has no bindings at all.
`ProcessingGraph`0 only fails with bindings: without them, it returns the stored graph.

#### \_\_init\_\_

```python
def __init__(processing_graph_id: ProcessingGraphId,
             bindings: Bindings | None = None) -> None
```

Create a `ProcessingGraph` for a registered processing graph and query its result descriptor.

Parameters
----------

processing_graph_id : ProcessingGraphId
The id of the registered processing graph.
bindings : Mapping[str, int | float | str | bool], optional
Values for the parameters of the graph, keyed by parameter name (without the `param.` prefix).
All queries use them. Without bindings, the parameters keep their defaults.

#### processing\_graph\_id

```python
@property
def processing_graph_id() -> ProcessingGraphId
```

The id of the registered processing graph, independent of the bindings

#### bindings

```python
@property
def bindings() -> dict[str, ParameterValue]
```

The values that this `ProcessingGraph` binds to the parameters of the graph (a copy)

#### bind

```python
def bind(bindings: Bindings | None = None,
         **values: ParameterValue) -> ProcessingGraph
```

Return a `ProcessingGraph` of the same graph that binds values to its parameters.

The new bindings are added to the bindings of this `ProcessingGraph`; a name that is bound
again gets the new value. This `ProcessingGraph` does not change.
The result descriptor of the bound graph is queried right away, so an undeclared name or an
invalid value fails here with a `BadRequestException`.
A `required` parameter that stays unbound does not fail here, since the result descriptor
uses the defaults. It fails with a `BadRequestException` at the first query that returns
data (e.g. `get_xarray`, the streams, the plots, `save_as_dataset`) or at `definition()`.

Parameters
----------

bindings : Mapping[str, int | float | str | bool], optional
Values keyed by parameter name (without the `param.` prefix).
**values : int | float | str | bool
Further values as keyword arguments, e.g. `ProcessingGraph`0.

Returns
-------

ProcessingGraph
The bound processing graph.

Examples
--------

&gt;&gt;&gt; bound = graph.bind(threshold=5) # doctest: +SKIP
&gt;&gt;&gt; bound.get_xarray(query) # doctest: +SKIP

#### get\_result\_descriptor

```python
def get_result_descriptor() -> ResultDescriptor
```

Return the metadata of the processing graph result (with the bindings of this `ProcessingGraph`)

#### definition

```python
def definition(timeout: int = 60) -> geoc.ProcessingGraph
```

Return the definition of this processing graph

Without bindings, it is the registered graph with its parameter declarations.
With bindings, it is the bound graph: the values are written into the graph and the
declarations are removed, so it can be embedded into another graph. Then a `required`
parameter without a binding makes the request fail with HTTP 400 (`BadRequestException`).

#### parameters

```python
def parameters(timeout: int = 60) -> list[ProcessingGraphParameter]
```

Return the parameters that the registered processing graph declares

Each declaration has its type, constraints and its `default`, the value in the graph.
The bindings of this `ProcessingGraph` do not change the result.

Parameters
----------

timeout : int
HTTP request timeout in seconds

Returns
-------

list[ProcessingGraphParameter]
The declared parameters, empty if the graph declares none.

#### workflow\_definition

```python
@deprecated("Use `ProcessingGraph.definition` instead.",
            category=DeprecationWarning)
def workflow_definition(timeout: int = 60) -> geoc.ProcessingGraph
```

Deprecated: use `ProcessingGraph.definition` instead.

#### get\_dataframe

```python
def get_dataframe(bbox: QueryRectangle,
                  timeout: int = 3600,
                  resolve_classifications: bool = False) -> gpd.GeoDataFrame
```

Query a processing graph and return the WFS result as a GeoPandas `GeoDataFrame`

The computation ID from the server response is attached as an attribute.
Access via: `df.attrs.get('computation_id')`

#### wms\_get\_map\_as\_image

```python
def wms_get_map_as_image(bbox: QueryRectangle,
                         raster_colorizer: RasterColorizer,
                         spatial_resolution: SpatialResolution) -> Image.Image
```

Return the result of a WMS request as a PIL Image

#### plot\_json

```python
def plot_json(bbox: QueryRectangle,
              spatial_resolution: SpatialResolution | None = None,
              timeout: int = 3600) -> geoc.WrappedPlotOutput
```

Query a processing graph and return the plot chart result as WrappedPlotOutput

If `spatial_resolution` is set, raster inputs are read at the coarsest overview level that is not
coarser than it, which is faster but less exact. Otherwise, they are read at their native resolution.

#### plot\_chart

```python
def plot_chart(bbox: QueryRectangle,
               spatial_resolution: SpatialResolution | None = None,
               timeout: int = 3600) -> VegaLite
```

Query a processing graph and return the plot chart result as a vega plot

#### get\_array

```python
def get_array(bbox: QueryRectangle,
              spatial_resolution: SpatialResolution | None = None,
              timeout=3600,
              force_no_data_value: float | None = None) -> np.ndarray
```

Query a processing graph and return the raster result as a numpy array

Parameters
----------

bbox : A bounding box for the query
timeout : HTTP request timeout in seconds
force_no_data_value: If not None, use this value as no data value for the requested raster data. Otherwise, use the Geo Engine will produce masked rasters.

#### get\_xarray

```python
def get_xarray(bbox: QueryRectangle,
               spatial_resolution: SpatialResolution | None = None,
               timeout=3600,
               force_no_data_value: float | None = None) -> xr.DataArray
```

Query a processing graph and return the raster result as a georeferenced xarray

Parameters
----------

bbox : A bounding box for the query
timeout : HTTP request timeout in seconds
force_no_data_value: If not None, use this value as no data value for the requested raster data. Otherwise, use the Geo Engine will produce masked rasters.

#### download\_raster

```python
def download_raster(
        bbox: QueryRectangle,
        file_path: str,
        timeout=3600,
        file_format: str = "image/tiff",
        force_no_data_value: float | None = None,
        spatial_resolution: SpatialResolution | None = None) -> None
```

Query a processing graph and save the raster result as a file on disk

Parameters
----------

bbox : A bounding box for the query
file_path : The path to the file to save the raster to
timeout : HTTP request timeout in seconds
file_format : The format of the returned raster
force_no_data_value: If not None, use this value as no data value for the requested raster data. Otherwise, use the Geo Engine will produce masked rasters.

#### get\_provenance

```python
def get_provenance(timeout: int = 60) -> list[ProvenanceEntry]
```

Query the provenance of the processing graph

#### metadata\_zip

```python
def metadata_zip(path: PathLike | BytesIO, timeout: int = 60) -> None
```

Query processing graph metadata and citations and stores it as zip file to `path`

#### save\_as\_dataset

```python
def save_as_dataset(query_rectangle: QueryRectangle,
                    name: None | str,
                    display_name: str,
                    description: str = "",
                    timeout: int = 3600) -> Task
```

Init task to store the processing graph result as a layer

With bindings, the dataset is computed from the bound graph, which Geo Engine registers,
because the dataset refers to it permanently.

#### raster\_stream

```python
async def raster_stream(query_rectangle: QueryRectangle | RasterQueryRectangle,
                        open_timeout: int = 60) -> AsyncIterator[RasterTile2D]
```

Stream the processing graph result as series of RasterTile2D (transformable to numpy and xarray)

#### raster\_stream\_into\_xarray

```python
async def raster_stream_into_xarray(query_rectangle: RasterQueryRectangle,
                                    clip_to_query_rectangle: bool = False,
                                    open_timeout: int = 60) -> xr.DataArray
```

Stream the processing graph result into memory and output a single xarray.

NOTE: You can run out of memory if the query rectangle is too large.

#### vector\_stream

```python
async def vector_stream(
        query_rectangle: QueryRectangle,
        time_start_column: str = "time_start",
        time_end_column: str = "time_end",
        open_timeout: int = 60) -> AsyncIterator[gpd.GeoDataFrame]
```

Stream the processing graph result as series of `GeoDataFrame`s

#### vector\_stream\_into\_geopandas

```python
async def vector_stream_into_geopandas(
        query_rectangle: QueryRectangle,
        time_start_column: str = "time_start",
        time_end_column: str = "time_end",
        open_timeout: int = 60) -> gpd.GeoDataFrame
```

Stream the processing graph result into memory and output a single geo data frame.

NOTE: You can run out of memory if the query rectangle is too large.

#### register\_processing\_graph

```python
def register_processing_graph(
    processing_graph: dict[str, Any] | ProcessingGraphBuilderOperator,
    timeout: int = 60,
    parameters: Sequence[ProcessingGraphParameter] | None = None
) -> ProcessingGraph
```

Register a processing graph in Geo Engine and receive a `ProcessingGraph`

Parameters
----------

processing_graph : dict[str, Any] | Operator
The processing graph as a dict in its API form, or the root operator of the graph builder.
A dict may already declare parameters in its `parameters` field.
timeout : int
HTTP request timeout in seconds
parameters : Sequence[ProcessingGraphParameter], optional
Parameters to declare. Their targets are JSON Pointers into the graph in its API form,
e.g. `/operator/params/expression`. Not allowed if the dict already declares parameters.

Returns
-------

ProcessingGraph
The registered processing graph, without bindings.

#### processing\_graph\_by\_id

```python
def processing_graph_by_id(
        processing_graph_id: UUID | str,
        bindings: Bindings | None = None) -> ProcessingGraph
```

Create a processing graph object from a processing graph id

Parameters
----------

processing_graph_id : UUID | str
The id of the registered processing graph.
bindings : Mapping[str, int | float | str | bool], optional
Values for the parameters of the graph, keyed by parameter name. See `ProcessingGraph.bind`.

#### register\_workflow

```python
@deprecated("Use `register_processing_graph` instead.",
            category=DeprecationWarning)
def register_workflow(workflow: dict[str, Any]
                      | ProcessingGraphBuilderOperator,
                      timeout: int = 60) -> ProcessingGraph
```

Deprecated: use `register_processing_graph` instead.

#### workflow\_by\_id

```python
@deprecated("Use `processing_graph_by_id` instead.",
            category=DeprecationWarning)
def workflow_by_id(workflow_id: UUID | str) -> ProcessingGraph
```

Deprecated: use `processing_graph_by_id` instead.

#### get\_quota

```python
def get_quota(user_id: UUID | None = None, timeout: int = 60) -> geoc.Quota
```

Gets a user&#x27;s quota. Only admins can get other users&#x27; quota.

#### update\_quota

```python
def update_quota(user_id: UUID,
                 new_available_quota: int,
                 timeout: int = 60) -> None
```

Update a user&#x27;s quota. Only admins can perform this operation.

#### data\_usage

```python
def data_usage(offset: int = 0, limit: int = 10) -> list[geoc.DataUsage]
```

Get data usage

#### data\_usage\_summary

```python
def data_usage_summary(granularity: geoc.UsageSummaryGranularity,
                       dataset: str | None = None,
                       offset: int = 0,
                       limit: int = 10) -> pd.DataFrame
```

Get data usage summary

#### data\_usage\_for\_computation

```python
def data_usage_for_computation(computation_id: UUID) -> int
```

Get data usage for a specific computation
