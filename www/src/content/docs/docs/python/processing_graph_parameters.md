---
sidebar_label: processing_graph_parameters
title: processing_graph_parameters
---

Parameters of processing graphs and the values that a request binds to them.

A processing graph can declare named parameters. Each declaration names one or more target paths
(JSON Pointers into the graph) and a type. The value that stands at the targets in the graph is the
default. A query binds values to parameters by name, and Geo Engine writes them into a copy of the
graph before it computes the result. The stored graph never changes.

#### ParameterValue

A scalar value of a processing graph parameter.

#### Bindings

Values for the parameters of a processing graph, keyed by parameter name (without the `param.` prefix).

All values are sent as text, in the query and in request bodies alike, and Geo Engine parses them
by the declared type of the parameter:

- Bind `integer` parameters as `int`: a float is sent as a float (e.g. `5.0`), which an `integer`
  parameter rejects.
- A `bool` or a number bound to a `string` parameter arrives as its text (`"true"`, `"5"`) and is
  accepted, unlike a raw JSON `true` or `integer`0 in a body that a client builds by hand.
- Integers stay exact, also above 2**53.

NumPy scalars are accepted. NaN and infinite numbers raise an `integer`1.

#### BINDING\_QUERY\_PREFIX

The prefix of the query parameters that carry bindings, e.g. `param.threshold=5`.

## ProcessingGraphParameterType Objects

```python
class ProcessingGraphParameterType(StrEnum)
```

The type of a processing graph parameter. It decides how a bound value is parsed.

#### MAX\_EXACT\_INTEGER

The largest integer that a declaration can hold exactly, see `ProcessingGraphParameter`.

## ProcessingGraphParameter Objects

```python
@dataclass(frozen=True)
class ProcessingGraphParameter()
```

The declaration of a named parameter of a processing graph.

A request binds a value to the parameter by its `name`. Geo Engine writes the value at every path in
`targets`. The value that stands at the targets in the graph is the default.

Parameters
----------

name : str
The name of the parameter, unique in the graph. Letters, digits and underscores only.
type : ProcessingGraphParameterType
The type of the value: `number`, `integer`, `string` or `boolean`.
targets : Sequence[str]
JSON Pointers (RFC 6901) into the processing graph as the API serializes it, e.g.
`/operator/params/expression` or `/operator/sources/raster/params/data`.
All targets must hold the same default value.
title : str, optional
A short title for clients that render a control.
description : str, optional
A description for clients that render a control.
required : bool
If `True`, a data query without a binding for this parameter fails.
minimum : int | float, optional
The smallest allowed value of a `number` or `integer` parameter.
maximum : int | float, optional
The largest allowed value of a `number` or `integer` parameter.
enum : Sequence[ParameterValue], optional
The allowed values. Each must be of the parameter&#x27;s type.

Integers in `targets`3, `targets`4 and `targets`5 must lie within ±2**53. Geo Engine stores the bounds
as floats, and the API client sends `targets`5 numbers as floats, so a larger integer would silently
change (e.g. 2**60 + 1 becomes 2**60). Such a value raises an `targets`7.
Bound values are not limited: they are sent as text and stay exact.
default : ParameterValue, optional
The value at the first target in the graph. It is filled in when a declaration is read from a
graph (e.g. by `targets`8 or `targets`9) and is never sent to
Geo Engine, because the default is the value in the graph itself.
It is excluded from equality: two declarations are equal if all other fields are equal.

#### \_\_init\_\_

```python
def __init__(name: str,
             type: ProcessingGraphParameterType | str,
             targets: Sequence[str] | str,
             *,
             title: str | None = None,
             description: str | None = None,
             required: bool = False,
             minimum: int | float | None = None,
             maximum: int | float | None = None,
             enum: Sequence[ParameterValue] | None = None,
             default: ParameterValue | None = None) -> None
```

Create a new parameter declaration

#### from\_response

```python
@classmethod
def from_response(
    cls,
    response: geoc.ProcessingGraphParameter,
    processing_graph: Mapping[str, Any] | None = None
) -> ProcessingGraphParameter
```

Create a parameter declaration from its API model.

Parameters
----------

response : geoengine_api_client.ProcessingGraphParameter
The API model of the declaration.
processing_graph : Mapping[str, Any], optional
The processing graph (API form, as a dict) that declares the parameter.
If given, `default` is read from the first target.

Returns
-------

ProcessingGraphParameter
The declaration.

#### from\_processing\_graph\_dict

```python
@classmethod
def from_processing_graph_dict(
        cls, processing_graph: Mapping[str,
                                       Any]) -> list[ProcessingGraphParameter]
```

Read the parameter declarations of a processing graph in its API form (as a dict).

Parameters
----------

processing_graph : Mapping[str, Any]
A processing graph, e.g. `Layer.processing_graph` or `ProcessingGraph.definition().to_dict()`.

Returns
-------

list[ProcessingGraphParameter]
The declared parameters with their defaults, in declaration order. Empty if there are none.

#### to\_api\_dict

```python
def to_api_dict() -> geoc.ProcessingGraphParameter
```

Convert the declaration to its API model. `default` is left out.

#### to\_dict

```python
def to_dict() -> dict[str, Any]
```

Convert the declaration to a JSON-serializable dict as it appears in a processing graph

#### with\_parameters

```python
def with_parameters(
        processing_graph: dict[str, Any],
        parameters: Sequence[ProcessingGraphParameter] | None
) -> dict[str, Any]
```

Add parameter declarations to a processing graph dict.

Without parameters, it returns the same dict. Otherwise, it returns a shallow copy with a
`parameters` field; the given dict does not change.
Raises an `InputException` if the graph already declares parameters.

#### check\_bindings

```python
def check_bindings(bindings: Bindings | None) -> dict[str, ParameterValue]
```

Check the names and value types of bindings and return them as a new dict.

Raises an `InputException` for an invalid name and a `TypeException` for a value that is no scalar.

#### bindings\_to\_query

```python
def bindings_to_query(bindings: Bindings | None) -> dict[str, str] | None
```

Convert bindings to query parameters: each name gets the `param.` prefix and each value becomes
a string (booleans as `true`/`false`).

Returns `None` without bindings, so that the request does not change.

#### bindings\_to\_body

```python
def bindings_to_body(
    bindings: Bindings | None
) -> dict[str, geoc.ProcessingGraphParameterValue] | None
```

Convert bindings to the `bindings` object of a request body (names without prefix).

The values are the same strings as in the query (see `bindings_to_query`). Geo Engine parses a
string by the declared type of the parameter, so the body and the query behave the same, and
large integers stay exact (the API client would send every number as a float).

Returns `None` without bindings, so that the request does not change.
