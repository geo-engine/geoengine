---
sidebar_label: error
title: error
---

Package errors and backend mapped error types

#### PROBLEM\_TYPE\_BASE\_URI

The base URI of the problem types of Geo Engine, `https://geoengine.io/errors/` with an empty fragment.
The type of a problem appends its name in kebab case as the fragment, e.g. `unknown-dataset-name`, and
points to the page that documents the errors.

#### BREADCRUMB\_SEPARATOR

The separator of the operators from the root operator of a processing graph down to a failed operator.

## OperatorLevel Objects

```python
@dataclass(frozen=True)
class OperatorLevel()
```

An operator on the way from the root operator of a processing graph to the operator that failed.

Attributes
----------

name : str
The name of the operator, its `type` in the processing graph, e.g. `GdalSource`.
input : int | None
The 1-based number of the input of its parent at which the operator is.
Only set if another input of the parent has an operator of the same name.

#### from\_json

```python
@classmethod
def from_json(cls, level: Any) -> OperatorLevel | None
```

Read a level of the `operator` of a problem, or `None` if it has no name.

Parameters
----------

level : Any
The JSON object of the level.

Returns
-------

OperatorLevel | None
The level.

## GeoEngineException Objects

```python
class GeoEngineException(Exception)
```

An error response of the Geo Engine backend.

The backend answers errors with problem details of [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457).
A response that is no problem details object, e.g. an HTML page of a proxy, becomes a problem with the HTTP
status and its reason phrase.
The library itself raises it with a mapping of the members of a problem, e.g. `{"title": ..., "detail": ...}`.

Attributes
----------

type : str
The URI of the type of the problem: `PROBLEM_TYPE_BASE_URI` followed by the name, e.g. `unknown-dataset-name`.
title : str
A short summary of the type of the problem.
status : int | None
The HTTP status code of the response, if known.
detail : str
What went wrong.
causes : list[str]
The causes of `detail`, the most direct cause first.
retryable : bool
Whether retrying the same request may succeed.
request_id : str | None
The id of the request. Report it to the administrator to find the request in the server log.
operator_name : str | None
The name of the operator in the processing graph that failed, e.g. `GdalSource`, if the error occurred in one.
operator_input : int | None
The 1-based number of the input of its parent at which the failed operator is.
Only set if another input of the parent has an operator of the same name.
operator_path : list[int] | None
The position of the failed operator: the indices of the sources on the way from the root operator,
`[]` for the root operator.
operator_ancestors : list[OperatorLevel]
The operators from the root operator down to the parent of the failed operator.

#### from\_http\_response

```python
@classmethod
def from_http_response(cls,
                       status: int,
                       body: bytes | str | None,
                       headers: Mapping[str, str] | None = None,
                       reason: str | None = None) -> GeoEngineException
```

Create the exception from an error response that was not received by the generated API client.

Parameters
----------

status : int
The HTTP status code of the response.
body : bytes | str | None
The body of the response.
headers : Mapping[str, str] | None
The headers of the response, to read the request id from if the body has none.
reason : str | None
The reason phrase of the status.

Returns
-------

GeoEngineException
The exception.

#### name

```python
@property
def name() -> str | None
```

The stable name of the problem type in kebab case, e.g. `unknown-dataset-name`.

It is `None` if the problem type is not one of Geo Engine.

#### operator\_breadcrumb

```python
@property
def operator_breadcrumb() -> str | None
```

The operators from the root operator down to the failed operator, e.g.
`RasterTypeConversion → Expression → GdalSource`, or `None` if the error occurred in no operator.

#### is\_problem\_details

```python
def is_problem_details(body: Any) -> TypeGuard[Mapping[str, Any]]
```

Whether `body` is a problem details object of RFC 9457.

## InputException Objects

```python
class InputException(Exception)
```

Exception that is thrown on wrong inputs

## UninitializedException Objects

```python
class UninitializedException(Exception)
```

Exception that is thrown when there is no connection to the backend but methods on the backend are called

## TypeException Objects

```python
class TypeException(Exception)
```

Exception on wrong types of input

## ModificationNotOnLayerDbException Objects

```python
class ModificationNotOnLayerDbException(Exception)
```

Exception that is when trying to modify layers that are not part of the layerdb

## MethodNotCalledOnRasterException Objects

```python
class MethodNotCalledOnRasterException(Exception)
```

Exception for calling a raster method on a, e.g., vector layer

## MethodNotCalledOnVectorException Objects

```python
class MethodNotCalledOnVectorException(Exception)
```

Exception for calling a vector method on a, e.g., raster layer

## MethodNotCalledOnPlotException Objects

```python
class MethodNotCalledOnPlotException(Exception)
```

Exception for calling a plot method on a, e.g., vector layer

## SpatialReferenceMismatchException Objects

```python
class SpatialReferenceMismatchException(Exception)
```

Exception for calling a method on a processing graph with a query rectangle that has a different spatial reference

## InvalidUrlException Objects

```python
class InvalidUrlException(Exception)
```

Exception for when no valid url is provided

## MissingFieldInResponseException Objects

```python
class MissingFieldInResponseException(Exception)
```

Exception for when a field is missing in a response

#### check\_response\_for\_error

```python
def check_response_for_error(response: Response) -> None
```

Checks a `Response` for an error and raises it if there is one.

## MethodOnlyAvailableInGeoEnginePro Objects

```python
class MethodOnlyAvailableInGeoEnginePro(Exception)
```

Exception when trying to use a method that is only available in Geo Engine Pro

## OGCXMLError Objects

```python
class OGCXMLError(Exception)
```

Exception when an OGC XML error is returned
