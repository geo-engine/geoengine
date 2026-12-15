---
title: REST API
sidebar:
    order: 1
---

The REST API is served under the path `/api` of the server, e.g., `http://localhost:3030/api` for a local instance.
`[web] api_prefix` changes the path, and `[web] external_address` sets the public address if the server runs behind a proxy.
Request and response bodies are JSON with `camelCase` field names.

## OpenAPI specification

The API is described by an OpenAPI specification.
A running server serves it at `/api/api-docs/openapi.json` and an interactive Swagger UI at `/api/swagger-ui/`.
The specification is also part of the repository as [`openapi.json`](https://github.com/geo-engine/geoengine/blob/main/openapi.json).

API clients for Python, Rust and TypeScript are generated from the specification and published as packages.
The [`geoengine` Python library](/docs/python/) builds on the generated Python client.

## Authentication

Almost every endpoint requires a session.
Create one with one of these endpoints:

| Endpoint                            | Session for                                                      |
| ----------------------------------- | ---------------------------------------------------------------- |
| `POST /anonymous`                   | A new anonymous user, if `[session] anonymous_access` is enabled |
| `POST /login`                       | A registered user, with `email` and `password`                   |
| `POST /oidcInit`, `POST /oidcLogin` | A user of an OpenID Connect identity provider                    |

```bash
curl -X POST http://localhost:3030/api/login \
    -H "Content-Type: application/json" \
    -d '{"email": "admin@localhost", "password": "adminadmin"}'
```

The response describes the session:

```json
{
    "id": "<session id>",
    "user": {
        "id": "<user id>",
        "email": "admin@localhost",
        "realName": "admin"
    },
    "created": "2026-01-01T00:00:00.000Z",
    "validUntil": "2026-01-31T00:00:00.000Z",
    "project": null,
    "view": null,
    "roles": ["<role id>", "<role id>"]
}
```

`roles` lists the ids of the user's roles, including the user's individual role.
Anonymous and password sessions are valid for 30 days.
OIDC sessions expire together with the token of the identity provider.

Send the session `id` as a bearer token in the `Authorization` header of all further requests, including OGC requests:

```http
Authorization: Bearer <session id>
```

`GET /session` returns the current session, and `POST /logout` ends it.
See [Users and Permissions](/docs/the-geo-engine/users-and-permissions) for users, roles and permissions.

## Typical workflow

1. **Find data.**
   Browse layer collections (`GET /layers/collections`, then `GET /layers/collections/{provider}/{collection}`) or list datasets (`GET /datasets`).
2. **Register a processing graph.**
   `POST /processingGraphs` with the processing graph as body returns its id.
   For a layer, `POST /layers/{provider}/{layer}/processingGraphId` does the same.
   See [Processing Graphs](/docs/the-geo-engine/processing-graphs).
3. **Inspect the result.**
   `GET /processingGraphs/{id}/metadata` returns the result descriptor.
4. **Query the result.**
   Use the [OGC services](/docs/api/ogc) for maps, features and coverages, `GET /plot/{id}` for plots, or the WebSocket `GET /processingGraphs/{id}/rasterStream` for a stream of raster tiles in Apache Arrow format.
   See [Queries and Streams](/docs/the-geo-engine/queries-and-streams).

Long-running operations, such as creating a dataset from a processing graph, run as tasks.
They return a task id, whose progress is available at `GET /tasks/{id}/status`.

## Endpoints

The [Endpoints](/docs/api/endpoints) page lists all endpoints with a short description.
It is generated from the OpenAPI specification, so it always matches the current API.
For request and response bodies, use the Swagger UI of the server or the specification itself.

## Errors

A failed request, e.g., `GET /dataset/unknown_dataset`, is answered with an HTTP error status and a body of problem details as defined by [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457), with the content type `application/problem+json`:

```json
{
    "type": "https://geoengine.io/errors/unknown-dataset-name",
    "title": "Unknown dataset name",
    "status": 404,
    "detail": "Cannot load dataset",
    "causes": ["Dataset name 'unknown_dataset' does not exist or is not accessible"],
    "retryable": false,
    "requestId": "4a10a711-c2d8-47c8-b84c-ec4a24649522"
}
```

| Member      | Meaning                                                                                                                                                 |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `type`      | A URI that identifies the problem, e.g., `https://geoengine.io/errors/unknown-dataset-name`. It is stable, so clients decide on it, never on the texts. |
| `title`     | A short summary of the type.                                                                                                                            |
| `status`    | The status of the error.                                                                                                                                |
| `detail`    | What went wrong, for humans.                                                                                                                            |
| `causes`    | The causes of `detail` for humans, the most direct cause first. It is left out if there are none to show.                                               |
| `retryable` | Whether the same request may succeed when it is sent again, e.g., after a timeout or a failure of an external data source.                              |
| `requestId` | The id of the request, which is also sent in the `x-request-id` header. The server logs every error with its full cause chain under this id.            |
| `operator`  | The operator of the submitted processing graph that failed, if the error occurred in one (see below).                                                   |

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

The texts may change between versions.
An internal error of the server answers with a neutral text and no causes, so that nothing of the server leaks: the type `https://geoengine.io/errors/internal` and the detail "An internal error occurred. Please report the request id to the administrator."
Report the request id of internal errors and of errors of external data sources to the administrator, who finds the full error in the log.

A resource on which the user has no permission at all is answered exactly like one that does not exist, with `404` and the same body apart from the request id, so that the answer does not reveal whether it exists; `403` tells a user who may read a resource that the operation needs more permission.

The status follows from the kind of the error:

| Kind of error                                 | Status                      |
| --------------------------------------------- | --------------------------- |
| Invalid input                                 | `400 Bad Request`           |
| Not authenticated                             | `401 Unauthorized`          |
| Permission denied                             | `403 Forbidden`             |
| Not found                                     | `404 Not Found`             |
| Conflict with the current state               | `409 Conflict`              |
| Cancelled operation                           | `499 Client Closed Request` |
| Internal error of the server                  | `500 Internal Server Error` |
| Failure of an external data source or service | `502 Bad Gateway`           |

Errors of the HTTP protocol keep their own status, e.g., `405 Method Not Allowed`, `413 Content Too Large` and `415 Unsupported Media Type`.
A failed WMS `GetMap` request is answered with status `200`, as WMS prescribes: with problem details whose `status` is the one of the error for `EXCEPTIONS=application/json`, and with a `ServiceExceptionReport` otherwise, whose message names the request id of the errors to report.
