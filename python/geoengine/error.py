"""
Package errors and backend mapped error types
"""

from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, TypeGuard

import geoengine_api_client
from requests import HTTPError, Response

PROBLEM_TYPE_BASE_URI = "https://geoengine.io/errors/#"
"""
The base URI of the problem types of Geo Engine, `https://geoengine.io/errors/` with an empty fragment.
The type of a problem appends its name in kebab case as the fragment, e.g. `unknown-dataset-name`, and
points to the page that documents the errors.
"""

BREADCRUMB_SEPARATOR = " → "
"""The separator of the operators from the root operator of a processing graph down to a failed operator."""


@dataclass(frozen=True)
class OperatorLevel:
    """
    An operator on the way from the root operator of a processing graph to the operator that failed.

    Attributes
    ----------
    name : str
        The name of the operator, its `type` in the processing graph, e.g. `GdalSource`.
    input : int | None
        The 1-based number of the input of its parent at which the operator is.
        Only set if another input of the parent has an operator of the same name.
    """

    name: str
    input: int | None = None

    @classmethod
    def from_json(cls, level: Any) -> OperatorLevel | None:
        """
        Read a level of the `operator` of a problem, or `None` if it has no name.

        Parameters
        ----------
        level : Any
            The JSON object of the level.

        Returns
        -------
        OperatorLevel | None
            The level.
        """
        if not isinstance(level, Mapping):
            return None
        name = _str_or_none(level.get("name"))
        if name is None:
            return None
        input_number = level.get("input")
        return cls(name=name, input=input_number if isinstance(input_number, int) else None)

    def __str__(self) -> str:
        if self.input is None:
            return self.name
        return f"{self.name} (input {self.input})"


class GeoEngineException(Exception):
    """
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
    """

    # pylint: disable=too-many-instance-attributes

    type: str
    title: str
    status: int | None
    detail: str
    causes: list[str]
    retryable: bool
    request_id: str | None
    operator_name: str | None
    operator_input: int | None
    operator_path: list[int] | None
    operator_ancestors: list[OperatorLevel]

    def __init__(self, response: geoengine_api_client.ApiException | Mapping[str, Any]) -> None:
        super().__init__()

        if isinstance(response, geoengine_api_client.ApiException):
            status = response.status
            reason = response.reason
            body = _parse_json(response.body)
            header_request_id = _request_id_header(response.headers)
        else:
            status = None
            reason = None
            body = response
            header_request_id = None

        problem: Mapping[str, Any] = body if isinstance(body, Mapping) else {}

        self.type = _str_or_none(problem.get("type")) or "about:blank"
        self.status = problem["status"] if isinstance(problem.get("status"), int) else status
        self.title = _str_or_none(problem.get("title")) or reason or "Error"
        self.detail = _str_or_none(problem.get("detail")) or _fallback_detail(body, status, reason)
        self.causes = [str(cause) for cause in problem.get("causes") or []]
        self.retryable = problem.get("retryable") is True
        self.request_id = _str_or_none(problem.get("requestId")) or header_request_id

        operator = problem.get("operator")
        level = OperatorLevel.from_json(operator)
        if level is not None and isinstance(operator, Mapping):
            self.operator_name = level.name
            self.operator_input = level.input
            self.operator_path = [index for index in operator.get("path") or [] if isinstance(index, int)]
            ancestors = (OperatorLevel.from_json(ancestor) for ancestor in operator.get("ancestors") or [])
            self.operator_ancestors = [ancestor for ancestor in ancestors if ancestor is not None]
        else:
            self.operator_name = None
            self.operator_input = None
            self.operator_path = None
            self.operator_ancestors = []

    @classmethod
    def from_http_response(
        cls,
        status: int,
        body: bytes | str | None,
        headers: Mapping[str, str] | None = None,
        reason: str | None = None,
    ) -> GeoEngineException:
        """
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
        """
        if isinstance(body, bytes):
            body = body.decode("utf-8", errors="replace")
        api_exception = geoengine_api_client.ApiException(status=status, reason=reason, body=body)
        api_exception.headers = headers
        return cls(api_exception)

    @property
    def name(self) -> str | None:
        """
        The stable name of the problem type in kebab case, e.g. `unknown-dataset-name`.

        It is `None` if the problem type is not one of Geo Engine.
        """
        if not self.type.startswith(PROBLEM_TYPE_BASE_URI):
            return None
        return self.type.removeprefix(PROBLEM_TYPE_BASE_URI) or None

    @property
    def operator_breadcrumb(self) -> str | None:
        """
        The operators from the root operator down to the failed operator, e.g.
        `RasterTypeConversion → Expression → GdalSource`, or `None` if the error occurred in no operator.
        """
        if self.operator_name is None:
            return None
        levels = [*self.operator_ancestors, OperatorLevel(self.operator_name, self.operator_input)]
        return BREADCRUMB_SEPARATOR.join(str(level) for level in levels)

    def __str__(self) -> str:
        # the context comes first, as in a chain of errors, and the title only names the category
        lines = [self.detail if self.title == self.detail else f"{self.detail} ({self.title})"]
        lines.extend(f"Caused by: {cause}" for cause in self.causes)
        if self.operator_breadcrumb is not None:
            lines.append(f"Operator: {self.operator_breadcrumb}")
        if self.request_id is not None:
            lines.append(f"Request id: {self.request_id}")
        return "\n".join(lines)

    def __repr__(self) -> str:
        return (
            f"GeoEngineException(type={self.type!r}, status={self.status!r}, title={self.title!r}, "
            f"detail={self.detail!r}, causes={self.causes!r}, operator_name={self.operator_name!r}, "
            f"operator_input={self.operator_input!r}, operator_path={self.operator_path!r}, "
            f"operator_ancestors={self.operator_ancestors!r}, request_id={self.request_id!r})"
        )


def is_problem_details(body: Any) -> TypeGuard[Mapping[str, Any]]:
    """Whether `body` is a problem details object of RFC 9457."""
    return isinstance(body, Mapping) and isinstance(body.get("type"), str) and isinstance(body.get("detail"), str)


def _parse_json(body: bytes | str | None) -> Any:
    if not body:
        return None
    try:
        return json.loads(body)
    except ValueError:
        return None


def _str_or_none(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _request_id_header(headers: Mapping[str, str] | None) -> str | None:
    if headers is None:
        return None
    for name, value in headers.items():
        if name.lower() == "x-request-id":
            return value
    return None


def _fallback_detail(body: Any, status: int | None, reason: str | None) -> str:
    """The detail of a response that is no problem details object."""
    if isinstance(body, Mapping):
        if isinstance(body.get("detail"), str):
            return body["detail"]
        return json.dumps(body)
    if status is not None:
        return f"The server answered with HTTP {status} {reason or ''}".rstrip()
    return "Unknown error"


class InputException(Exception):
    """
    Exception that is thrown on wrong inputs
    """

    __message: str

    def __init__(self, message: str) -> None:
        super().__init__()

        self.__message = message

    def __str__(self) -> str:
        return f"{self.__message}"


class UninitializedException(Exception):
    """
    Exception that is thrown when there is no connection to the backend but methods on the backend are called
    """

    def __str__(self) -> str:
        return "You have to call `initialize` before using other functionality"


class TypeException(Exception):
    """
    Exception on wrong types of input
    """

    __message: str

    def __init__(self, message: str) -> None:
        super().__init__()

        self.__message = message

    def __str__(self) -> str:
        return f"{self.__message}"


class ModificationNotOnLayerDbException(Exception):
    """
    Exception that is when trying to modify layers that are not part of the layerdb
    """

    __message: str

    def __init__(self, message: str) -> None:
        super().__init__()

        self.__message = message

    def __str__(self) -> str:
        return f"{self.__message}"


# TODO: remove methods and forbid calling methods in the first place


class MethodNotCalledOnRasterException(Exception):
    """
    Exception for calling a raster method on a, e.g., vector layer
    """

    def __str__(self) -> str:
        return "Only allowed to call method on raster result"


# TODO: remove methods and forbid calling methods in the first place
class MethodNotCalledOnVectorException(Exception):
    """
    Exception for calling a vector method on a, e.g., raster layer
    """

    def __str__(self) -> str:
        return "Only allowed to call method on vector result"


# TODO: remove methods and forbid calling methods in the first place
class MethodNotCalledOnPlotException(Exception):
    """
    Exception for calling a plot method on a, e.g., vector layer
    """

    def __str__(self) -> str:
        return "Only allowed to call method on plot result"


class SpatialReferenceMismatchException(Exception):
    """
    Exception for calling a method on a processing graph with a query rectangle that has a different spatial reference
    """

    def __init__(self, spatial_reference_a: str, spatial_reference_b: str) -> None:
        super().__init__()

        self.__spatial_reference_a = spatial_reference_a
        self.__spatial_reference_b = spatial_reference_b

    def __str__(self) -> str:
        return f"Spatial reference mismatch {self.__spatial_reference_a} != {self.__spatial_reference_b}"


class InvalidUrlException(Exception):
    """
    Exception for when no valid url is provided
    """

    def __init__(self, msg: str) -> None:
        super().__init__()

        self.__msg = msg

    def __str__(self) -> str:
        return f"{self.__msg}"


class MissingFieldInResponseException(Exception):
    """
    Exception for when a field is missing in a response
    """

    missing_field: str
    response: Any

    def __init__(self, missing_field: str, response: Any) -> None:
        super().__init__()

        self.missing_field = missing_field
        self.response = response

    def __str__(self) -> str:
        return f"Missing field '{self.missing_field}' in response: {self.response}"


def check_response_for_error(response: Response) -> None:
    """
    Checks a `Response` for an error and raises it if there is one.
    """

    try:
        response.raise_for_status()

        return  # no error
    except HTTPError as http_error:
        exception = http_error

    # try to parse it as a Geo Engine error
    try:
        response_json = response.json()
    except Exception:  # pylint: disable=broad-except
        pass  # ignore errors, it seemed not to be JSON
    else:
        # if parsing was successful, raise the appropriate exception
        if is_problem_details(response_json):
            raise GeoEngineException.from_http_response(
                response.status_code, response.content, response.headers, response.reason
            )

    # raise `HTTPError` if `GeoEngineException` or any other was not thrown
    raise exception


class MethodOnlyAvailableInGeoEnginePro(Exception):
    """
    Exception when trying to use a method that is only available in Geo Engine Pro
    """

    __message: str

    def __init__(self, message: str) -> None:
        super().__init__()

        self.__message = message

    def __str__(self) -> str:
        return f"Method is only available in Geo Engine Pro: {self.__message}"


class OGCXMLError(Exception):
    """
    Exception when an OGC XML error is returned
    """

    __xml: ET.Element

    def __init__(self, xml: bytes) -> None:
        super().__init__()

        self.__xml = ET.fromstring(xml[1:])

    def __str__(self) -> str:
        service_exception = ""
        for e in self.__xml:
            if "ServiceException" in e.tag and e.text is not None:
                service_exception = e.text
                break

        return f"OGC API error: {service_exception}"

    @classmethod
    def is_ogc_error(cls, xml: bytes) -> bool:
        return xml.startswith(b"\n<?xml")
