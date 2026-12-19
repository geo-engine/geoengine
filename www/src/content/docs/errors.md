---
title: Errors
description: The error responses of the Geo Engine API, their kinds and status codes, and how to handle them.
---

Geo Engine answers a failed request with an HTTP error status and a body of problem details as defined by [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457), with the content type `application/problem+json`.
The `type` of a problem is a link to this page, with the name of the problem as its anchor, e.g., `https://geoengine.io/errors/#unknown-dataset-name`.

## Response format

A request for a dataset that does not exist, e.g., `GET /dataset/unknown_dataset`, is answered with:

```json
{
    "type": "https://geoengine.io/errors/#unknown-dataset-name",
    "title": "Unknown dataset name",
    "status": 404,
    "detail": "Dataset with name 'unknown_dataset' does not exist or is not accessible",
    "retryable": false,
    "requestId": "4a10a711-c2d8-47c8-b84c-ec4a24649522"
}
```

| Member      | Meaning                                                                                                                                      |
| ----------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `type`      | A URI that identifies the problem, e.g., `https://geoengine.io/errors/#unknown-dataset-name`. It is stable, so clients decide on it.         |
| `title`     | A short summary of the type.                                                                                                                 |
| `status`    | The HTTP status of the error.                                                                                                                |
| `detail`    | What went wrong, for humans.                                                                                                                 |
| `causes`    | The causes of `detail` for humans, the most direct cause first. It is left out if there are none to show.                                    |
| `retryable` | Whether the same request may succeed when it is sent again, e.g., after a timeout or a failure of an external data source.                   |
| `requestId` | The id of the request, which is also sent in the `x-request-id` header. The server logs every error with its full cause chain under this id. |
| `operator`  | The operator of the submitted processing graph that failed, if the error occurred in one (see [The failed operator](#the-failed-operator)).  |

The texts of `title`, `detail` and `causes` may change between versions, so clients must not decide on them.

## The name of a problem

The name of a problem is the fragment of its `type`, the part after `#`, in kebab case, e.g., `unknown-dataset-name` of `https://geoengine.io/errors/#unknown-dataset-name`.
It names the error that decides the classification, below errors that only add context.
Compare the whole `type` or its name, for example in Python:

```python
from urllib.parse import urlsplit

name = urlsplit(problem["type"]).fragment  # "unknown-dataset-name"
```

The [`geoengine` Python library](/docs/python/) raises a `GeoEngineException` with the name as `name`, and its constant `PROBLEM_TYPE_BASE_URI` is `https://geoengine.io/errors/#`.

## The failed operator

If the error occurred in an operator of the processing graph that you submitted, `operator` names it:

```json
"operator": {
    "name": "GdalSource",
    "input": 2,
    "path": [1],
    "ancestors": [{ "name": "RasterStacker" }]
}
```

| Member      | Meaning                                                                                                                                                     |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`      | The name of the operator, its `type` in the processing graph.                                                                                               |
| `input`     | The number of the input of its parent at which the operator is, counted from 1 in the order of the inputs. Only present if another input has the same name. |
| `path`      | The position of the operator for machines: the indices of the sources on the way from the root operator, `[]` for the root operator.                        |
| `ancestors` | The operators from the root operator down to the parent of the operator, each with its `name` and, if ambiguous, its `input`. Empty for the root operator.  |

Clients show it to humans as the names from the root operator down to the failed one, e.g. `RasterStacker → GdalSource (input 2)`.
`operator` is missing if the error occurred in an operator that the server added to the graph, e.g. a reprojection to the requested spatial reference, or in a graph that the server optimized.

## Kinds of errors

The status of a response follows from the kind of its error:

| Kind of error                                 | Status                      | `retryable` | Report the request id |
| --------------------------------------------- | --------------------------- | ----------- | --------------------- |
| Invalid input                                 | `400 Bad Request`           | no          | no                    |
| Not authenticated                             | `401 Unauthorized`          | no          | no                    |
| Permission denied                             | `403 Forbidden`             | no          | no                    |
| Not found                                     | `404 Not Found`             | no          | no                    |
| Conflict with the current state               | `409 Conflict`              | no          | no                    |
| Cancelled operation                           | `499 Client Closed Request` | no          | no                    |
| Internal error of the server                  | `500 Internal Server Error` | sometimes   | yes                   |
| Failure of an external data source or service | `502 Bad Gateway`           | sometimes   | yes                   |

`retryable` is `true` only for errors that are known to be temporary, e.g., a timeout of the database or a temporary failure of an external service.

An internal error of the server is answered with a neutral text and no causes, so that nothing of the server leaks: the type `https://geoengine.io/errors/#internal` and the detail "An internal error occurred. Please report the request id to the administrator."

A resource on which the user has no permission at all is answered exactly like one that does not exist, with `404` and the same body apart from the request id, so that the answer does not reveal whether it exists.
`403` tells a user who may read a resource that the operation needs more permission.

Errors of the HTTP protocol keep their own status, e.g., `405 Method Not Allowed`, `413 Content Too Large` and `415 Unsupported Media Type`.
A failed WMS `GetMap` request is answered with status `200`, as WMS prescribes: with problem details whose `status` is the one of the error for `EXCEPTIONS=application/json`, and with a `ServiceExceptionReport` otherwise, whose message names the request id.

## The request id

Every response carries the id of its request, in the `x-request-id` header and, for errors, in `requestId`.
The server logs every error under this id with its full cause chain, including the causes that the response does not show.

- For an internal error or a failure of an external data source (`500`, `502`), report the request id to the administrator of the Geo Engine instance.
  The administrator finds the full error in the log.
- For all other errors, the response itself says what was wrong with the request; fix the request instead.
