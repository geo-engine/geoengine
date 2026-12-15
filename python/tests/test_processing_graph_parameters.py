"""Tests for parameters of processing graphs and bindings on queries"""

import asyncio
import json
import os
import tempfile
import unittest
import unittest.mock
from datetime import datetime
from io import BytesIO
from typing import Any
from urllib.parse import parse_qs, urlparse
from uuid import UUID

import geoengine_api_client as geoc
import numpy as np
import owslib.util
import requests_mock
import urllib3
import websockets.protocol

import geoengine as ge
from geoengine.processing_graph_builder import operators
from geoengine.processing_graph_parameters import bindings_to_body, bindings_to_query

from .ge_test import GeoEngineTestInstance
from .util import eprint

SESSION_ID = "c4983c3e-9b53-47ae-bda9-382223bd5081"
GRAPH_ID = "5b9508a8-bd34-5a1c-acd6-75bb832d2d38"
TASK_ID = "a8d833a0-d873-4d4e-a1f6-6b7a3f8a1f0e"
LAYER_PROVIDER_ID = "ce5e84db-cbf9-48a2-9a32-d4b7cc56ea74"

RASTER_METADATA = {
    "type": "raster",
    "dataType": "U8",
    "spatialReference": "EPSG:4326",
    "spatialGrid": {
        "descriptor": "source",
        "spatialGrid": {
            "geoTransform": {"originCoordinate": {"x": -180.0, "y": 90.0}, "xPixelSize": 45.0, "yPixelSize": -22.5},
            "gridBounds": {"topLeftIdx": {"xIdx": 0, "yIdx": 0}, "bottomRightIdx": {"xIdx": 7, "yIdx": 7}},
        },
    },
    "bands": [{"name": "band", "measurement": {"type": "unitless"}}],
    "time": {"bounds": {"start": 0, "end": 100000}, "dimension": {"type": "irregular"}},
}

VECTOR_METADATA = {
    "type": "vector",
    "dataType": "MultiPoint",
    "spatialReference": "EPSG:4326",
    "columns": {"name": {"dataType": "text", "measurement": {"type": "unitless"}}},
}

PLOT_METADATA = {"type": "plot", "spatialReference": "EPSG:4326"}

RASTER_GRAPH = {
    "type": "Raster",
    "operator": {
        "type": "Expression",
        "params": {
            "expression": "A + 1",
            "outputType": "U8",
            "outputBand": {"name": "band", "measurement": {"type": "unitless"}},
            "mapNoData": False,
        },
        "sources": {"raster": {"type": "GdalSource", "params": {"data": "ndvi"}}},
    },
}

THRESHOLD = ge.ProcessingGraphParameter(
    name="threshold",
    type=ge.ProcessingGraphParameterType.STRING,
    targets=["/operator/params/expression"],
    title="Expression",
    description="The expression to apply",
)

MAP_NO_DATA = ge.ProcessingGraphParameter(
    name="mapNoData",
    type="boolean",
    targets=["/operator/params/mapNoData"],
)

DATA = ge.ProcessingGraphParameter(
    name="data",
    type="string",
    targets="/operator/sources/raster/params/data",
    enum=["ndvi", "ndvi_3857"],
    required=True,
)

QUERY = ge.QueryRectangle(
    ge.BoundingBox2D(-180.0, -90.0, 180.0, 90.0),
    ge.TimeInterval(datetime(2014, 4, 1, 12, 0, 0)),
)

BINDINGS: dict[str, ge.ParameterValue] = {"threshold": "A + 2", "mapNoData": True, "shift": 3, "factor": 0.5}

SPECIAL = "a&b=c#d ä€"
"""A string value with characters that need escaping in a URL"""

EXPECTED_QUERY = {
    "param.threshold": ["A + 2"],
    "param.mapNoData": ["true"],
    "param.shift": ["3"],
    "param.factor": ["0.5"],
}


def _bindings_of(url: str) -> dict[str, list[str]]:
    """The `param.*` query parameters of a url"""
    return {k: v for k, v in parse_qs(urlparse(url).query).items() if k.startswith("param.")}


class RecordingMocker:
    """
    Mock the urllib3 requests of the API client: answer by method and path and record every request,
    so that a test can check the query parameters and bodies that were sent.
    """

    def __init__(self) -> None:
        self.routes: dict[tuple[str, str], tuple[int, bytes]] = {}
        self.requests: list[dict[str, Any]] = []
        self._patch = unittest.mock.patch("geoengine_api_client.rest.urllib3.PoolManager.request")

    def route(self, method: str, path: str, json_body: Any = None, body: bytes = b"", status: int = 200) -> None:
        self.routes[(method, path)] = (status, json.dumps(json_body).encode() if json_body is not None else body)

    def __enter__(self) -> "RecordingMocker":
        mock_request = self._patch.__enter__()
        mock_request.side_effect = self._handle
        self.route("POST", "/anonymous", {"id": SESSION_ID, "project": None, "view": None})
        return self

    def __exit__(self, *args: Any) -> None:
        self._patch.__exit__(*args)

    def _handle(self, method: str, url: str, *_args: Any, **kwargs: Any) -> urllib3.response.HTTPResponse:
        body = kwargs.get("body")
        self.requests.append({"method": method, "url": url, "body": json.loads(body) if body else None})
        key = (method, urlparse(url).path)
        if key not in self.routes:
            eprint(f"No handler found for {method} {url}")
            raise KeyError(f"No handler found for {method} {url}")
        status, response_body = self.routes[key]
        return urllib3.response.HTTPResponse(
            status=status, reason={200: "OK", 400: "Bad Request"}[status], body=response_body
        )

    def last(self, method: str, path: str) -> dict[str, Any]:
        """The last request to a path"""
        matching = [r for r in self.requests if r["method"] == method and urlparse(r["url"]).path == path]
        if not matching:
            raise AssertionError(f"No request {method} {path}")
        return matching[-1]


class ClosedWebsocket:
    """A websocket that is closed right away"""

    state = websockets.protocol.State.CLOSED

    async def __aenter__(self) -> "ClosedWebsocket":
        return self

    async def __aexit__(self, *args: Any) -> None:
        pass


class ParameterDeclarationTests(unittest.TestCase):
    """Tests for parameter declarations"""

    def setUp(self) -> None:
        ge.reset(False)

    def test_round_trip(self) -> None:
        shift = ge.ProcessingGraphParameter(
            "shift",
            "integer",
            ["/operator/params/a", "/operator/sources/b/params/a"],
            minimum=0,
            maximum=10,
            enum=[1, 2, 3],
            required=True,
        )

        as_dict = shift.to_dict()
        self.assertEqual(
            as_dict,
            {
                "name": "shift",
                "type": "integer",
                "targets": ["/operator/params/a", "/operator/sources/b/params/a"],
                "required": True,
                "minimum": 0,
                "maximum": 10,
                # the API client stores every number as a float
                "enum": [1.0, 2.0, 3.0],
            },
        )

        graph: dict[str, Any] = {
            "type": "Raster",
            "operator": {"params": {"a": 5}, "sources": {"b": {"params": {"a": 5}}}},
            "parameters": [as_dict],
        }

        [parsed] = ge.ProcessingGraphParameter.from_processing_graph_dict(graph)

        self.assertEqual(parsed, shift)
        self.assertEqual(parsed.enum, (1, 2, 3))
        self.assertIsInstance(parsed.enum[0], int)  # type: ignore[index]
        self.assertEqual(parsed.default, 5)
        self.assertEqual(parsed.to_dict(), as_dict)

    def test_round_trip_optional_fields(self) -> None:
        for parameter in [THRESHOLD, MAP_NO_DATA, DATA]:
            graph = {**RASTER_GRAPH, "parameters": [parameter.to_dict()]}
            # through the API model of the graph, as a registered graph comes back
            api_graph = json.loads(geoc.ProcessingGraph.from_dict(graph).to_json())
            [parsed] = ge.ProcessingGraphParameter.from_processing_graph_dict(api_graph)
            self.assertEqual(parsed, parameter)

        self.assertEqual(THRESHOLD.to_dict()["title"], "Expression")
        self.assertNotIn("minimum", THRESHOLD.to_dict())
        self.assertNotIn("description", MAP_NO_DATA.to_dict())

    def test_defaults(self) -> None:
        graph = {**RASTER_GRAPH, "parameters": [p.to_dict() for p in [THRESHOLD, MAP_NO_DATA, DATA]]}
        defaults = {p.name: p.default for p in ge.ProcessingGraphParameter.from_processing_graph_dict(graph)}
        self.assertEqual(defaults, {"threshold": "A + 1", "mapNoData": False, "data": "ndvi"})

        self.assertEqual(ge.ProcessingGraphParameter.from_processing_graph_dict(RASTER_GRAPH), [])

    def test_escaped_json_pointer(self) -> None:
        parameter = ge.ProcessingGraphParameter("x", "number", ["/operator/params/a~1b/c~0d/1"])
        graph = {"operator": {"params": {"a/b": {"c~d": [0, 42]}}}, "parameters": [parameter.to_dict()]}
        [parsed] = ge.ProcessingGraphParameter.from_processing_graph_dict(graph)
        self.assertEqual(parsed.default, 42)

    def test_invalid_declarations(self) -> None:
        with self.assertRaises(ge.InputException):
            ge.ProcessingGraphParameter("max cloud", "number", ["/operator/params/a"])
        with self.assertRaises(ge.InputException):
            ge.ProcessingGraphParameter("a", "float", ["/operator/params/a"])
        with self.assertRaises(ge.InputException):
            ge.ProcessingGraphParameter("a", "number", [])
        with self.assertRaises(ge.InputException):
            ge.ProcessingGraphParameter("a", "number", ["operator/params/a"])
        with self.assertRaises(ge.InputException):
            ge.ProcessingGraphParameter("a", "number", None)  # type: ignore[arg-type]
        with self.assertRaises(ge.InputException):
            ge.ProcessingGraphParameter("a", "number", [1])  # type: ignore[list-item]
        with self.assertRaises(ge.InputException):
            ge.ProcessingGraphParameter("name\n", "number", ["/operator/params/a"])

    def test_integers_outside_the_exact_range(self) -> None:
        limit = 2**53
        exact = ge.ProcessingGraphParameter("a", "integer", "/x", minimum=-limit, maximum=limit, enum=[limit])
        [parsed] = ge.ProcessingGraphParameter.from_processing_graph_dict({"parameters": [exact.to_dict()]})
        self.assertEqual(parsed.enum, (limit,))

        for kwargs in [{"minimum": limit + 1}, {"maximum": -(2**60) - 1}, {"enum": [1, 2**60 + 1]}]:
            with self.assertRaises(ge.InputException, msg=str(kwargs)):
                ge.ProcessingGraphParameter("a", "integer", "/x", **kwargs)  # type: ignore[arg-type]

        # a large whole float from the server stays a float when read
        graph = {"parameters": [{"name": "a", "type": "integer", "targets": ["/x"], "enum": [2.0**60]}]}
        [large] = ge.ProcessingGraphParameter.from_processing_graph_dict(graph)
        self.assertEqual(large.enum, (2.0**60,))

    def test_json_pointer_array_index(self) -> None:
        graph: dict[str, Any] = {"operator": {"params": {"a": [10, 11]}}}
        for pointer, expected in [
            ("/operator/params/a/1", 11),
            ("/operator/params/a/01", None),
            ("/operator/params/a/+1", None),
            ("/operator/params/a/2", None),
        ]:
            parameter = ge.ProcessingGraphParameter("x", "integer", [pointer])
            [parsed] = ge.ProcessingGraphParameter.from_processing_graph_dict(
                {**graph, "parameters": [parameter.to_dict()]}
            )
            self.assertEqual(parsed.default, expected, pointer)

    def test_builder_declares_parameters(self) -> None:
        workflow = operators.Expression(
            expression="A + 1",
            output_type="U8",
            source=operators.GdalSource("ndvi"),
        )

        self.assertNotIn("parameters", workflow.to_processing_graph_dict())

        graph = workflow.to_processing_graph_dict(parameters=[THRESHOLD, DATA])
        self.assertEqual(graph["parameters"], [THRESHOLD.to_dict(), DATA.to_dict()])
        self.assertEqual(
            {p.name: p.default for p in ge.ProcessingGraphParameter.from_processing_graph_dict(graph)},
            {"threshold": "A + 1", "data": "ndvi"},
        )

    def test_register_with_parameters(self) -> None:
        def without_nulls(value: Any) -> Any:
            # the API client sends unset optional fields of a declaration as `null`
            if isinstance(value, dict):
                return {k: without_nulls(v) for k, v in value.items() if v is not None}
            if isinstance(value, list):
                return [without_nulls(v) for v in value]
            return value

        expected_body = {**RASTER_GRAPH, "parameters": [THRESHOLD.to_dict()]}

        with RecordingMocker() as m:
            m.route("POST", "/processingGraphs", {"id": GRAPH_ID})
            m.route("GET", f"/processingGraphs/{GRAPH_ID}/metadata", RASTER_METADATA)
            ge.initialize("http://mock-instance")

            graph = ge.register_processing_graph(RASTER_GRAPH, parameters=[THRESHOLD])
            self.assertEqual(str(graph), GRAPH_ID)
            self.assertEqual(without_nulls(m.last("POST", "/processingGraphs")["body"]), expected_body)

            # a dict that already declares parameters is sent as it is
            ge.register_processing_graph(expected_body)
            self.assertEqual(without_nulls(m.last("POST", "/processingGraphs")["body"]), expected_body)

            # a graph without parameters is sent without the field
            ge.register_processing_graph(RASTER_GRAPH)
            self.assertNotIn("parameters", m.last("POST", "/processingGraphs")["body"])

            with self.assertRaises(ge.InputException):
                ge.register_processing_graph(expected_body, parameters=[MAP_NO_DATA])


class BindingConversionTests(unittest.TestCase):
    """Tests for the conversion of bindings to query parameters and bodies"""

    def test_query(self) -> None:
        self.assertEqual(
            bindings_to_query(BINDINGS),
            {"param.threshold": "A + 2", "param.mapNoData": "true", "param.shift": "3", "param.factor": "0.5"},
        )
        self.assertEqual(bindings_to_query({"b": False}), {"param.b": "false"})
        self.assertIsNone(bindings_to_query(None))
        self.assertIsNone(bindings_to_query({}))

    def test_body(self) -> None:
        body = bindings_to_body({"a": True, "b": "x", "c": 1.5})
        assert body is not None
        self.assertEqual({k: v.to_dict() for k, v in body.items()}, {"a": "true", "b": "x", "c": "1.5"})
        self.assertIsNone(bindings_to_body(None))

    def test_numbers(self) -> None:
        big = 2**60 + 1  # not exact as a float
        self.assertEqual(
            bindings_to_query({"whole": 5.0, "big": big, "small": 1e-20}),
            {"param.whole": "5.0", "param.big": str(big), "param.small": "1e-20"},
        )
        body = bindings_to_body({"big": big})
        assert body is not None
        self.assertEqual(body["big"].to_dict(), "1152921504606846977")

    def test_numpy(self) -> None:
        self.assertEqual(
            bindings_to_query(
                {
                    "i": np.int64(3),  # type: ignore[dict-item]
                    "f": np.float32(0.5),  # type: ignore[dict-item]
                    "d": np.float64(2.25),
                    "b": np.bool_(True),  # type: ignore[dict-item]
                    "s": np.str_("x"),
                }
            ),
            {"param.i": "3", "param.f": "0.5", "param.d": "2.25", "param.b": "true", "param.s": "x"},
        )
        self.assertEqual(
            ge.ProcessingGraphParameter("a", "integer", "/x", enum=[np.int64(1)]).enum,  # type: ignore[list-item]
            (1,),
        )

    def test_body_equals_query(self) -> None:
        bindings: dict[str, Any] = {**BINDINGS, "big": 2**60, "whole": 5.0, "n": np.int32(-7), "text": "a&b=c#d ä€"}
        query = bindings_to_query(bindings)
        body = bindings_to_body(bindings)
        assert query is not None and body is not None
        self.assertEqual({f"param.{k}": v.to_dict() for k, v in body.items()}, query)

    def test_non_finite(self) -> None:
        for value in [float("nan"), float("inf"), -float("inf"), np.float64("nan")]:
            with self.assertRaises(ge.InputException):
                bindings_to_query({"a": value})
            with self.assertRaises(ge.InputException):
                bindings_to_body({"a": value})

    def test_invalid(self) -> None:
        with self.assertRaises(ge.InputException):
            bindings_to_query({"name\n": 1})
        with self.assertRaises(ge.InputException):
            bindings_to_query({"param.a": 1})
        with self.assertRaises(ge.InputException):
            bindings_to_query({"a b": 1})
        with self.assertRaises(ge.TypeException):
            bindings_to_query({"a": [1, 2]})  # type: ignore[dict-item]


class BindingTests(unittest.TestCase):
    """Tests that every query of a bound processing graph sends the bindings"""

    # pylint: disable=too-many-public-methods

    def setUp(self) -> None:
        ge.reset(False)

    def _graph(self, m: RecordingMocker, metadata: dict[str, Any]) -> ge.ProcessingGraph:
        m.route("GET", f"/processingGraphs/{GRAPH_ID}/metadata", metadata)
        ge.initialize("http://mock-instance")
        return ge.processing_graph_by_id(GRAPH_ID)

    def test_bind_queries_bound_metadata(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA)
            self.assertEqual(_bindings_of(m.last("GET", f"/processingGraphs/{GRAPH_ID}/metadata")["url"]), {})
            self.assertEqual(graph.bindings, {})

            bound = graph.bind({"threshold": "A + 2", "mapNoData": True}, shift=3, factor=0.5)

            self.assertEqual(
                _bindings_of(m.last("GET", f"/processingGraphs/{GRAPH_ID}/metadata")["url"]), EXPECTED_QUERY
            )
            self.assertEqual(bound.bindings, BINDINGS)
            self.assertEqual(str(bound), GRAPH_ID)
            self.assertEqual(str(bound.processing_graph_id), GRAPH_ID)
            self.assertEqual(graph.bindings, {}, "binding does not change the original")

            rebound = bound.bind(shift=4)
            self.assertEqual(rebound.bindings, {**BINDINGS, "shift": 4})

            by_id = ge.processing_graph_by_id(GRAPH_ID, bindings=BINDINGS)
            self.assertEqual(by_id.bindings, BINDINGS)
            self.assertEqual(
                _bindings_of(m.last("GET", f"/processingGraphs/{GRAPH_ID}/metadata")["url"]), EXPECTED_QUERY
            )

    def test_bind_error(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA)

            m.route(
                "GET",
                f"/processingGraphs/{GRAPH_ID}/metadata",
                {"error": "UnknownParameter", "message": "The processing graph has no parameter `nope`"},
                status=400,
            )

            with self.assertRaises(ge.BadRequestException) as ctx:
                graph.bind(nope=1)

            self.assertIn("nope", str(ctx.exception))
            self.assertEqual(_bindings_of(m.requests[-1]["url"]), {"param.nope": ["1"]})

        with self.assertRaises(ge.InputException):
            graph.bind({"not valid": 1})

    def test_definition_and_parameters(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA)
            m.route(
                "GET",
                f"/processingGraphs/{GRAPH_ID}",
                {**RASTER_GRAPH, "parameters": [THRESHOLD.to_dict(), MAP_NO_DATA.to_dict()]},
            )

            parameters = graph.bind(BINDINGS).parameters()
            self.assertEqual(parameters, [THRESHOLD, MAP_NO_DATA])
            self.assertEqual([p.default for p in parameters], ["A + 1", False])
            # the declarations are those of the registered graph, so no bindings are sent
            self.assertEqual(_bindings_of(m.last("GET", f"/processingGraphs/{GRAPH_ID}")["url"]), {})

            graph.definition()
            self.assertEqual(_bindings_of(m.last("GET", f"/processingGraphs/{GRAPH_ID}")["url"]), {})

            graph.bind(BINDINGS).definition()
            self.assertEqual(_bindings_of(m.last("GET", f"/processingGraphs/{GRAPH_ID}")["url"]), EXPECTED_QUERY)

    def test_provenance(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA).bind(BINDINGS)
            m.route("GET", f"/processingGraphs/{GRAPH_ID}/provenance", [])

            self.assertEqual(graph.get_provenance(), [])
            self.assertEqual(
                _bindings_of(m.last("GET", f"/processingGraphs/{GRAPH_ID}/provenance")["url"]), EXPECTED_QUERY
            )

    def test_metadata_zip(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA).bind(BINDINGS)
            m.route("GET", f"/processingGraphs/{GRAPH_ID}/allMetadata/zip", body=b"PK")

            buffer = BytesIO()
            graph.metadata_zip(buffer)

            self.assertEqual(buffer.getvalue(), b"PK")
            self.assertEqual(
                _bindings_of(m.last("GET", f"/processingGraphs/{GRAPH_ID}/allMetadata/zip")["url"]), EXPECTED_QUERY
            )

    def test_plot(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, PLOT_METADATA).bind(BINDINGS)
            m.route(
                "GET",
                f"/plot/{GRAPH_ID}",
                {"outputFormat": "JsonVega", "plotType": "Histogram", "data": {"vegaString": "{}"}},
            )

            graph.plot_json(QUERY)

            self.assertEqual(_bindings_of(m.last("GET", f"/plot/{GRAPH_ID}")["url"]), EXPECTED_QUERY)

    def test_plot_error(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, PLOT_METADATA).bind(BINDINGS)
            m.route(
                "GET",
                f"/plot/{GRAPH_ID}",
                {"error": "InvalidParameterValue", "message": "invalid value"},
                status=400,
            )

            with self.assertRaises(ge.BadRequestException):
                graph.plot_json(QUERY)

    def test_wms(self) -> None:
        with RecordingMocker() as m, open("tests/responses/wms-ndvi.png", "rb") as png:
            graph = self._graph(m, RASTER_METADATA).bind(BINDINGS)
            m.route("GET", f"/wms/{GRAPH_ID}", body=png.read())

            graph.wms_get_map_as_image(
                QUERY,
                raster_colorizer=ge.SingleBandRasterColorizer(
                    band=0, band_colorizer=ge.Colorizer.linear_with_mpl_cmap(color_map="gray", min_max=(0, 255))
                ),
                spatial_resolution=ge.SpatialResolution(1.8, 1.8),
            )

            url = m.last("GET", f"/wms/{GRAPH_ID}")["url"]
            self.assertEqual(_bindings_of(url), EXPECTED_QUERY)
            self.assertEqual(parse_qs(urlparse(url).query)["layers"], [GRAPH_ID])

    def test_wfs(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, VECTOR_METADATA).bind(BINDINGS)
            m.route(
                "GET",
                f"/wfs/{GRAPH_ID}",
                {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "geometry": {"type": "Point", "coordinates": [1.0, 2.0]},
                            "properties": {"name": "a"},
                            "when": {
                                "start": "2014-04-01T00:00:00+00:00",
                                "end": "2014-05-01T00:00:00+00:00",
                                "type": "Interval",
                            },
                        }
                    ],
                },
            )

            data_frame = graph.get_dataframe(QUERY)

            self.assertEqual(len(data_frame), 1)
            self.assertEqual(_bindings_of(m.last("GET", f"/wfs/{GRAPH_ID}")["url"]), EXPECTED_QUERY)

    def test_save_as_dataset(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA)
            m.route("POST", f"/datasetFromProcessingGraph/{GRAPH_ID}", {"taskId": TASK_ID})

            graph.save_as_dataset(QUERY, name=None, display_name="test")
            self.assertNotIn("bindings", m.last("POST", f"/datasetFromProcessingGraph/{GRAPH_ID}")["body"])

            graph.bind(BINDINGS).save_as_dataset(QUERY, name=None, display_name="test")
            body = m.last("POST", f"/datasetFromProcessingGraph/{GRAPH_ID}")["body"]
            # names without prefix, the same strings as in the query
            self.assertEqual(
                body["bindings"], {"threshold": "A + 2", "mapNoData": "true", "shift": "3", "factor": "0.5"}
            )

    def test_raster_stream(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA).bind(BINDINGS)

        with unittest.mock.patch("websockets.asyncio.client.connect", return_value=ClosedWebsocket()) as connect:

            async def stream() -> None:
                async for _tile in graph.raster_stream(QUERY):
                    pass

            asyncio.run(stream())

            uri = connect.call_args.kwargs["uri"]
            self.assertTrue(uri.startswith(f"ws://mock-instance/processingGraphs/{GRAPH_ID}/rasterStream?"))
            self.assertEqual(_bindings_of(uri), EXPECTED_QUERY)
            self.assertEqual(parse_qs(urlparse(uri).query)["resultType"], ["arrow"])

    def test_vector_stream(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, VECTOR_METADATA).bind(BINDINGS)

        with unittest.mock.patch("websockets.asyncio.client.connect", return_value=ClosedWebsocket()) as connect:

            async def stream() -> None:
                async for _chunk in graph.vector_stream(QUERY):
                    pass

            asyncio.run(stream())

            uri = connect.call_args.kwargs["uri"]
            self.assertTrue(uri.startswith(f"ws://mock-instance/processingGraphs/{GRAPH_ID}/vectorStream?"))
            self.assertEqual(_bindings_of(uri), EXPECTED_QUERY)

    def test_raster_stream_special_characters(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA).bind(text=SPECIAL)

        with unittest.mock.patch("websockets.asyncio.client.connect", return_value=ClosedWebsocket()) as connect:

            async def stream() -> None:
                async for _tile in graph.raster_stream(QUERY):
                    pass

            asyncio.run(stream())

            uri = connect.call_args.kwargs["uri"]
            self.assertNotIn("#", uri)
            self.assertEqual(_bindings_of(uri), {"param.text": [SPECIAL]})
            self.assertEqual(parse_qs(urlparse(uri).query)["resultType"], ["arrow"])

    def test_vector_stream_into_geopandas(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, VECTOR_METADATA).bind(BINDINGS)

        with unittest.mock.patch("websockets.asyncio.client.connect", return_value=ClosedWebsocket()) as connect:
            asyncio.run(graph.vector_stream_into_geopandas(QUERY))

            self.assertEqual(_bindings_of(connect.call_args.kwargs["uri"]), EXPECTED_QUERY)

    def test_streams_without_bindings(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA)

        with unittest.mock.patch("websockets.asyncio.client.connect", return_value=ClosedWebsocket()) as connect:

            async def stream() -> None:
                async for _tile in graph.raster_stream(QUERY):
                    pass

            asyncio.run(stream())

            self.assertEqual(_bindings_of(connect.call_args.kwargs["uri"]), {})

    def test_wcs(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA).bind(BINDINGS)

        with requests_mock.Mocker() as m_requests, open("tests/responses/ndvi.tiff", "rb") as ndvi_tiff:
            m_requests.get(
                f"http://mock-instance/wcs/{GRAPH_ID}?service=WCS&request=GetCapabilities&version=1.1.1",
                text=_wcs_capabilities(),
            )
            m_requests.get(
                f"http://mock-instance/wcs/{GRAPH_ID}?request=GetCoverage",
                body=ndvi_tiff,
            )

            array = graph.get_array(QUERY, spatial_resolution=ge.SpatialResolution(45.0, 22.5))

            self.assertEqual(array.shape, (8, 8))

            [capabilities, coverage] = m_requests.request_history
            # the capabilities do not depend on the graph
            self.assertEqual(_bindings_of(capabilities.url), {})
            self.assertEqual(_bindings_of(coverage.url), EXPECTED_QUERY)

    def _wcs_coverage_url(self, graph: ge.ProcessingGraph, query: Any) -> str:
        """Run a WCS query of the graph and return the GetCoverage url"""
        with requests_mock.Mocker() as m_requests, open("tests/responses/ndvi.tiff", "rb") as ndvi_tiff:
            m_requests.get(
                f"http://mock-instance/wcs/{GRAPH_ID}?service=WCS&request=GetCapabilities&version=1.1.1",
                text=_wcs_capabilities(),
            )
            m_requests.get(f"http://mock-instance/wcs/{GRAPH_ID}?request=GetCoverage", body=ndvi_tiff)

            query(graph)

            [_capabilities, coverage] = m_requests.request_history
            return coverage.url

    def test_wcs_xarray_and_download(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA).bind(BINDINGS)

        resolution = ge.SpatialResolution(45.0, 22.5)

        def xarray(g: ge.ProcessingGraph) -> None:
            self.assertEqual(g.get_xarray(QUERY, spatial_resolution=resolution).shape, (1, 8, 8))

        self.assertEqual(_bindings_of(self._wcs_coverage_url(graph, xarray)), EXPECTED_QUERY)

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "out.tiff")

            def download(g: ge.ProcessingGraph) -> None:
                g.download_raster(QUERY, path, spatial_resolution=resolution)

            self.assertEqual(_bindings_of(self._wcs_coverage_url(graph, download)), EXPECTED_QUERY)
            self.assertGreater(os.path.getsize(path), 0)

    def test_wcs_special_characters(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA).bind(text=SPECIAL)

        url = self._wcs_coverage_url(
            graph, lambda g: g.get_array(QUERY, spatial_resolution=ge.SpatialResolution(45.0, 22.5))
        )
        self.assertNotIn("#", url)
        self.assertEqual(_bindings_of(url), {"param.text": [SPECIAL]})

    def test_wcs_error(self) -> None:
        with RecordingMocker() as m:
            graph = self._graph(m, RASTER_METADATA).bind(BINDINGS)

        with requests_mock.Mocker() as m_requests:
            m_requests.get(
                f"http://mock-instance/wcs/{GRAPH_ID}?service=WCS&request=GetCapabilities&version=1.1.1",
                text=_wcs_capabilities(),
            )
            m_requests.get(
                f"http://mock-instance/wcs/{GRAPH_ID}?request=GetCoverage",
                json={"error": "InvalidParameterValue", "message": "invalid value"},
                status_code=400,
            )

            with self.assertRaises(owslib.util.ServiceException):
                graph.get_array(QUERY, spatial_resolution=ge.SpatialResolution(45.0, 22.5))


class LayerParameterTests(unittest.TestCase):
    """Tests for the parameters of layers"""

    def setUp(self) -> None:
        ge.reset(False)

    def _layer(self, processing_graph: dict[str, Any]) -> ge.Layer:
        return ge.Layer(
            name="layer",
            description="",
            layer_id=ge.LayerId("layer1"),
            provider_id=ge.LayerProviderId(UUID(LAYER_PROVIDER_ID)),
            processing_graph=processing_graph,
            symbology=None,
            properties=[],
            metadata={},
        )

    def test_parameters(self) -> None:
        layer = self._layer({**RASTER_GRAPH, "parameters": [THRESHOLD.to_dict(), DATA.to_dict()]})
        parameters = layer.parameters()
        self.assertEqual(parameters, [THRESHOLD, DATA])
        self.assertEqual([p.default for p in parameters], ["A + 1", "ndvi"])

        self.assertEqual(self._layer(RASTER_GRAPH).parameters(), [])

    def test_parameters_from_response(self) -> None:
        response = geoc.Layer.from_dict(
            {
                "id": {"providerId": LAYER_PROVIDER_ID, "layerId": "layer1"},
                "name": "layer",
                "description": "",
                "processingGraph": {**RASTER_GRAPH, "parameters": [DATA.to_dict()]},
            }
        )
        assert response is not None
        layer = ge.Layer.from_response(response)
        self.assertEqual(layer.parameters(), [DATA])
        self.assertEqual(layer.parameters()[0].default, "ndvi")

    def test_save_as_dataset(self) -> None:
        layer = self._layer(RASTER_GRAPH)
        path = f"/layers/{LAYER_PROVIDER_ID}/layer1/dataset"

        with RecordingMocker() as m:
            m.route("POST", path, {"taskId": TASK_ID})
            ge.initialize("http://mock-instance")

            layer.save_as_dataset()
            self.assertIsNone(m.last("POST", path)["body"])

            layer.save_as_dataset(bindings={"data": "ndvi_3857", "shift": 2})
            self.assertEqual(m.last("POST", path)["body"], {"bindings": {"data": "ndvi_3857", "shift": "2"}})

    def test_as_processing_graph(self) -> None:
        layer = self._layer(RASTER_GRAPH)

        with RecordingMocker() as m:
            m.route("POST", f"/layers/{LAYER_PROVIDER_ID}/layer1/processingGraphId", {"id": GRAPH_ID})
            m.route("GET", f"/processingGraphs/{GRAPH_ID}/metadata", RASTER_METADATA)
            ge.initialize("http://mock-instance")

            graph = layer.as_processing_graph(bindings={"data": "ndvi_3857"})

            self.assertEqual(graph.bindings, {"data": "ndvi_3857"})
            self.assertEqual(
                _bindings_of(m.last("GET", f"/processingGraphs/{GRAPH_ID}/metadata")["url"]),
                {"param.data": ["ndvi_3857"]},
            )


class LiveParameterTests(unittest.TestCase):
    """Parameters and bindings against a running Geo Engine instance"""

    def setUp(self) -> None:
        ge.reset(False)

    def test_expression_parameter(self) -> None:
        with GeoEngineTestInstance() as ge_instance:
            ge_instance.wait_for_ready()

            ge.initialize(ge_instance.address())

            expression = ge.ProcessingGraphParameter(
                "expression", "string", ["/operator/params/expression"], title="Expression"
            )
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
                parameters=[expression],
            )

            [listed] = graph.parameters()
            self.assertEqual(listed, expression)
            self.assertEqual(listed.default, "A * 2")

            query = ge.QueryRectangle(
                ge.BoundingBox2D(-180.0, -90.0, 180.0, 90.0),
                ge.TimeInterval(datetime(2014, 4, 1, 12, 0, 0)),
            )
            resolution = ge.SpatialResolution(3.6, 1.8)

            default = graph.get_array(query, spatial_resolution=resolution)
            bound_default = graph.bind(expression="A * 2").get_array(query, spatial_resolution=resolution)
            tripled = graph.bind(expression="A * 3").get_array(query, spatial_resolution=resolution)

            np.testing.assert_array_equal(default, bound_default)
            self.assertFalse(np.array_equal(default, tripled))
            self.assertTrue((default > 0).any())
            np.testing.assert_allclose(tripled[default > 0], default[default > 0] * 1.5, rtol=1e-6)

            with self.assertRaises(ge.BadRequestException) as ctx:
                graph.bind(undeclared=1)
            self.assertEqual(json.loads(ctx.exception.body or "{}")["error"], "UnknownParameter")


def _wcs_capabilities() -> str:
    """A minimal WCS 1.1.1 capabilities document of the test graph"""
    href = f"http://mock-instance/wcs/{GRAPH_ID}?"
    operations = "".join(
        f'<ows:Operation name="{name}"><ows:DCP><ows:HTTP><ows:Get xlink:href="{href}"/></ows:HTTP></ows:DCP>'
        "</ows:Operation>"
        for name in ["GetCapabilities", "DescribeCoverage", "GetCoverage"]
    )
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<wcs:Capabilities version="1.1.1"
        xmlns:wcs="http://www.opengis.net/wcs/1.1.1"
        xmlns:xlink="http://www.w3.org/1999/xlink"
        xmlns:ows="http://www.opengis.net/ows/1.1">
    <ows:ServiceIdentification>
        <ows:Title>Web Coverage Service</ows:Title>
        <ows:ServiceType>WCS</ows:ServiceType>
        <ows:ServiceTypeVersion>1.1.1</ows:ServiceTypeVersion>
        <ows:Fees>NONE</ows:Fees>
        <ows:AccessConstraints>NONE</ows:AccessConstraints>
    </ows:ServiceIdentification>
    <ows:ServiceProvider>
        <ows:ProviderName>Provider Name</ows:ProviderName>
    </ows:ServiceProvider>
    <ows:OperationsMetadata>{operations}</ows:OperationsMetadata>
    <wcs:Contents>
        <wcs:CoverageSummary>
            <ows:Title>Processing Graph {GRAPH_ID}</ows:Title>
            <wcs:Identifier>{GRAPH_ID}</wcs:Identifier>
        </wcs:CoverageSummary>
    </wcs:Contents>
</wcs:Capabilities>"""


if __name__ == "__main__":
    unittest.main()
