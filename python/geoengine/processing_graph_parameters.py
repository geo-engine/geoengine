"""
Parameters of processing graphs and the values that a request binds to them.

A processing graph can declare named parameters. Each declaration names one or more target paths
(JSON Pointers into the graph) and a type. The value that stands at the targets in the graph is the
default. A query binds values to parameters by name, and Geo Engine writes them into a copy of the
graph before it computes the result. The stored graph never changes.
"""

from __future__ import annotations

import json
import math
import numbers
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, cast

import geoengine_api_client as geoc
import numpy as np

from geoengine.error import InputException, TypeException

ParameterValue = int | float | str | bool
"""A scalar value of a processing graph parameter."""

Bindings = Mapping[str, ParameterValue]
"""
Values for the parameters of a processing graph, keyed by parameter name (without the `param.` prefix).

All values are sent as text, in the query and in request bodies alike, and Geo Engine parses them
by the declared type of the parameter:

- Bind `integer` parameters as `int`: a float is sent as a float (e.g. `5.0`), which an `integer`
  parameter rejects.
- A `bool` or a number bound to a `string` parameter arrives as its text (`"true"`, `"5"`) and is
  accepted, unlike a raw JSON `true` or `5` in a body that a client builds by hand.
- Integers stay exact, also above 2**53.

NumPy scalars are accepted. NaN and infinite numbers raise an `InputException`.
"""

BINDING_QUERY_PREFIX = "param."
"""The prefix of the query parameters that carry bindings, e.g. `param.threshold=5`."""

_PARAMETER_NAME_PATTERN = re.compile(r"[A-Za-z0-9_]+")
_ARRAY_INDEX_PATTERN = re.compile(r"0|[1-9][0-9]*")


class ProcessingGraphParameterType(StrEnum):
    """The type of a processing graph parameter. It decides how a bound value is parsed."""

    NUMBER = "number"
    INTEGER = "integer"
    STRING = "string"
    BOOLEAN = "boolean"


def _check_parameter_name(name: str) -> None:
    if not isinstance(name, str) or _PARAMETER_NAME_PATTERN.fullmatch(name) is None:
        raise InputException(
            f"Invalid parameter name {name!r}: it must consist of letters, digits and underscores only"
        )


def _check_parameter_value(name: str, value: Any) -> ParameterValue:
    """
    Check a parameter value and normalize it to a plain Python `bool`, `str`, `int` or `float`.

    NumPy scalars are accepted. Raises an `InputException` for a non-finite number and a
    `TypeException` for a value of another type.
    """
    if isinstance(value, bool | np.bool_):  # before the numbers, since `bool` is an `int`
        return bool(value)
    if isinstance(value, str):
        return str(value)
    if isinstance(value, numbers.Integral):
        return int(value)
    if isinstance(value, numbers.Real):
        number = float(value)
        if not math.isfinite(number):
            raise InputException(f"Invalid value for parameter `{name}`: {number} is not a finite number")
        return number
    raise TypeException(
        f"Invalid value for parameter `{name}`: expected int, float, str or bool, got {type(value).__name__}"
    )


MAX_EXACT_INTEGER = 2**53
"""The largest integer that a declaration can hold exactly, see `ProcessingGraphParameter`."""


def _check_exact_number(name: str, label: str, value: Any) -> None:
    """Raise an `InputException` for an integer that would lose precision as a float"""
    is_integer = isinstance(value, numbers.Integral) and not isinstance(value, bool | np.bool_)
    if is_integer and abs(int(value)) > MAX_EXACT_INTEGER:
        raise InputException(
            f"The {label} {value} of parameter `{name}` is outside ±2**53 and cannot be declared exactly"
        )


@dataclass(frozen=True)
class ProcessingGraphParameter:
    """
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
        The allowed values. Each must be of the parameter's type.

    Integers in `minimum`, `maximum` and `enum` must lie within ±2**53. Geo Engine stores the bounds
    as floats, and the API client sends `enum` numbers as floats, so a larger integer would silently
    change (e.g. 2**60 + 1 becomes 2**60). Such a value raises an `InputException`.
    Bound values are not limited: they are sent as text and stay exact.
    default : ParameterValue, optional
        The value at the first target in the graph. It is filled in when a declaration is read from a
        graph (e.g. by `ProcessingGraph.parameters()` or `Layer.parameters()`) and is never sent to
        Geo Engine, because the default is the value in the graph itself.
        It is excluded from equality: two declarations are equal if all other fields are equal.
    """

    # pylint: disable=too-many-instance-attributes

    name: str
    type: ProcessingGraphParameterType
    targets: tuple[str, ...]
    title: str | None = None
    description: str | None = None
    required: bool = False
    minimum: int | float | None = None
    maximum: int | float | None = None
    enum: tuple[ParameterValue, ...] | None = None
    default: ParameterValue | None = field(default=None, compare=False)

    # pylint: disable-next=too-many-arguments
    def __init__(
        self,
        name: str,
        type: ProcessingGraphParameterType | str,  # pylint: disable=redefined-builtin
        targets: Sequence[str] | str,
        *,
        title: str | None = None,
        description: str | None = None,
        required: bool = False,
        minimum: int | float | None = None,
        maximum: int | float | None = None,
        enum: Sequence[ParameterValue] | None = None,
        default: ParameterValue | None = None,
    ) -> None:
        """Create a new parameter declaration"""
        _check_parameter_name(name)

        try:
            parameter_type = ProcessingGraphParameterType(type)
        except ValueError as e:
            raise InputException(
                f"Invalid type {type!r} of parameter `{name}`: expected one of "
                f"{', '.join(t.value for t in ProcessingGraphParameterType)}"
            ) from e

        if isinstance(targets, str):
            targets = [targets]
        if not isinstance(targets, Sequence) or len(targets) == 0:
            raise InputException(f"Parameter `{name}` needs at least one target")
        for target in targets:
            if not isinstance(target, str) or not target.startswith("/"):
                raise InputException(f"Target {target!r} of parameter `{name}` is no JSON Pointer")

        object.__setattr__(self, "name", name)
        object.__setattr__(self, "type", parameter_type)
        object.__setattr__(self, "targets", tuple(targets))
        object.__setattr__(self, "title", title)
        object.__setattr__(self, "description", description)
        object.__setattr__(self, "required", required)
        checked_enum = tuple(_check_parameter_value(name, v) for v in enum) if enum is not None else None
        for label, value in [("minimum", minimum), ("maximum", maximum), *(("enum", v) for v in checked_enum or ())]:
            _check_exact_number(name, label, value)

        object.__setattr__(self, "minimum", minimum)
        object.__setattr__(self, "maximum", maximum)
        object.__setattr__(self, "enum", checked_enum)
        object.__setattr__(self, "default", default)

    @classmethod
    def from_response(
        cls, response: geoc.ProcessingGraphParameter, processing_graph: Mapping[str, Any] | None = None
    ) -> ProcessingGraphParameter:
        """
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
        """
        default = None
        if processing_graph is not None:
            default = _resolve_json_pointer(processing_graph, response.targets[0])

        parameter_type = ProcessingGraphParameterType(response.type.value)

        def enum_value(value: geoc.ProcessingGraphParameterValue) -> ParameterValue:
            # the API client parses every number as a float, so integers come back as whole floats
            actual = cast(ParameterValue, value.actual_instance)
            if (
                parameter_type == ProcessingGraphParameterType.INTEGER
                and isinstance(actual, float)
                and actual.is_integer()
                and abs(actual) <= MAX_EXACT_INTEGER  # a larger one stays a float, as it came
            ):
                return int(actual)
            return actual

        return ProcessingGraphParameter(
            name=response.name,
            type=parameter_type,
            targets=response.targets,
            title=response.title,
            description=response.description,
            required=bool(response.required),
            minimum=response.minimum,
            maximum=response.maximum,
            enum=[enum_value(v) for v in response.enum] if response.enum is not None else None,
            default=default,
        )

    @classmethod
    def from_processing_graph_dict(cls, processing_graph: Mapping[str, Any]) -> list[ProcessingGraphParameter]:
        """
        Read the parameter declarations of a processing graph in its API form (as a dict).

        Parameters
        ----------
        processing_graph : Mapping[str, Any]
            A processing graph, e.g. `Layer.processing_graph` or `ProcessingGraph.definition().to_dict()`.

        Returns
        -------
        list[ProcessingGraphParameter]
            The declared parameters with their defaults, in declaration order. Empty if there are none.
        """
        return [
            cls.from_response(geoc.ProcessingGraphParameter.from_dict(p), processing_graph)  # type: ignore[arg-type]
            for p in processing_graph.get("parameters") or []
        ]

    def to_api_dict(self) -> geoc.ProcessingGraphParameter:
        """Convert the declaration to its API model. `default` is left out."""
        optional: dict[str, Any] = {
            "title": self.title,
            "description": self.description,
            "minimum": self.minimum,
            "maximum": self.maximum,
            "enum": [geoc.ProcessingGraphParameterValue(v) for v in self.enum] if self.enum is not None else None,
        }
        return geoc.ProcessingGraphParameter(
            name=self.name,
            type=geoc.ProcessingGraphParameterType(self.type.value),
            targets=list(self.targets),
            required=self.required,
            # only set the optional fields that have a value, so that `to_dict` leaves them out.
            # Note: the registration request round-trips the graph through `geoc.ProcessingGraph.from_dict`,
            # which sends unset optional fields as `null`; the backend accepts that (`Option` + serde default).
            **{key: value for key, value in optional.items() if value is not None},
        )

    def to_dict(self) -> dict[str, Any]:
        """Convert the declaration to a JSON-serializable dict as it appears in a processing graph"""
        return cast(dict[str, Any], json.loads(self.to_api_dict().to_json()))


def _resolve_json_pointer(document: Any, pointer: str) -> Any:
    """Return the value at a JSON Pointer (RFC 6901), or `None` if it does not resolve"""
    if pointer == "":
        return document

    current = document
    for raw_token in pointer.split("/")[1:]:
        token = raw_token.replace("~1", "/").replace("~0", "~")
        if isinstance(current, Mapping):
            if token not in current:
                return None
            current = current[token]
        elif isinstance(current, list):
            if _ARRAY_INDEX_PATTERN.fullmatch(token) is None or int(token) >= len(current):
                return None
            current = current[int(token)]
        else:
            return None
    return current


def with_parameters(
    processing_graph: dict[str, Any], parameters: Sequence[ProcessingGraphParameter] | None
) -> dict[str, Any]:
    """
    Add parameter declarations to a processing graph dict.

    Without parameters, it returns the same dict. Otherwise, it returns a shallow copy with a
    `parameters` field; the given dict does not change.
    Raises an `InputException` if the graph already declares parameters.
    """
    if not parameters:
        return processing_graph

    if processing_graph.get("parameters"):
        raise InputException("The processing graph already declares parameters")

    return {**processing_graph, "parameters": [p.to_dict() for p in parameters]}


def _value_to_string(value: ParameterValue) -> str:
    """
    The string form of a checked value, as Geo Engine parses it by the declared type.

    Integers are exact, floats use `repr` (a whole float stays `5.0`, which an `integer` parameter
    rejects), booleans are `true`/`false`.
    """
    if isinstance(value, bool):  # before int, since bool is a subclass of int
        return "true" if value else "false"
    if isinstance(value, float):
        return repr(value)
    return str(value)


def check_bindings(bindings: Bindings | None) -> dict[str, ParameterValue]:
    """
    Check the names and value types of bindings and return them as a new dict.

    Raises an `InputException` for an invalid name and a `TypeException` for a value that is no scalar.
    """
    if not bindings:
        return {}

    result: dict[str, ParameterValue] = {}
    for name, value in bindings.items():
        _check_parameter_name(name)
        result[name] = _check_parameter_value(name, value)
    return result


def bindings_to_query(bindings: Bindings | None) -> dict[str, str] | None:
    """
    Convert bindings to query parameters: each name gets the `param.` prefix and each value becomes
    a string (booleans as `true`/`false`).

    Returns `None` without bindings, so that the request does not change.
    """
    checked = check_bindings(bindings)
    if not checked:
        return None
    return {f"{BINDING_QUERY_PREFIX}{name}": _value_to_string(value) for name, value in checked.items()}


def bindings_to_body(bindings: Bindings | None) -> dict[str, geoc.ProcessingGraphParameterValue] | None:
    """
    Convert bindings to the `bindings` object of a request body (names without prefix).

    The values are the same strings as in the query (see `bindings_to_query`). Geo Engine parses a
    string by the declared type of the parameter, so the body and the query behave the same, and
    large integers stay exact (the API client would send every number as a float).

    Returns `None` without bindings, so that the request does not change.
    """
    checked = check_bindings(bindings)
    if not checked:
        return None
    return {name: geoc.ProcessingGraphParameterValue(_value_to_string(value)) for name, value in checked.items()}
