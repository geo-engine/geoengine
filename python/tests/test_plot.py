"""Tests for the plotting functionality"""

import textwrap
import unittest
from datetime import datetime

import numpy as np
from vega import VegaLite

import geoengine as ge
from tests.ge_test import GeoEngineTestInstance
from tests.util import NOT_FOUND_UUID, REQUEST_ID, problem_details

from . import UrllibMocker


class PlotTests(unittest.TestCase):
    """Test runner for the plotting functionality"""

    def setUp(self) -> None:
        ge.reset(False)

    def test_ndvi_histogram(self):
        # TODO: use `enterContext(cm)` instead of `with cm:` in Python 3.11
        with GeoEngineTestInstance() as ge_instance:
            ge_instance.wait_for_ready()

            ge.initialize(ge_instance.address())

            processing_graph_definition = {
                "type": "Plot",
                "operator": {
                    "type": "Histogram",
                    "params": {"columnName": "ndvi", "bounds": "data", "buckets": {"type": "number", "value": 20}},
                    "sources": {
                        "source": ge.processing_graph_builder.operators.GdalSource("ndvi").to_processing_graph_dict()[
                            "operator"
                        ]
                    },
                },
            }

            processing_graph = ge.register_processing_graph(processing_graph_definition)

            vega_chart = processing_graph.plot_chart(
                ge.QueryRectangle(
                    ge.BoundingBox2D(-180.0, -90.0, 180.0, 90.0),
                    ge.TimeInterval(np.datetime64("2014-04-01T12:00:00")),
                ),
                spatial_resolution=ge.SpatialResolution(0.1, 0.1),
            )

            self.assertEqual(type(vega_chart), VegaLite)

    def test_result_descriptor(self):
        # pylint: disable=duplicate-code

        with UrllibMocker() as m:
            m.post(
                "http://mock-instance/anonymous",
                json={"id": "c4983c3e-9b53-47ae-bda9-382223bd5081", "project": None, "view": None},
            )

            m.get(
                "http://mock-instance/processingGraphs/5b9508a8-bd34-5a1c-acd6-75bb832d2d38/metadata",
                json={
                    "type": "plot",
                    "spatialReference": "EPSG:4326",
                },
                request_headers={"Authorization": "Bearer c4983c3e-9b53-47ae-bda9-382223bd5081"},
            )

            m.get(
                f"http://mock-instance/processingGraphs/{NOT_FOUND_UUID}/metadata",
                status_code=404,
                json=problem_details(
                    404,
                    "unknown-processing-graph-id",
                    "Unknown processing graph id",
                    f"Processing graph id '{NOT_FOUND_UUID}' does not exist",
                ),
                request_headers={"Authorization": "Bearer c4983c3e-9b53-47ae-bda9-382223bd5081"},
            )

            ge.initialize("http://mock-instance")

            processing_graph = ge.processing_graph_by_id("5b9508a8-bd34-5a1c-acd6-75bb832d2d38")

            result_descriptor = processing_graph.get_result_descriptor()

            expected_repr = "Plot Result"

            self.assertEqual(repr(result_descriptor), textwrap.dedent(expected_repr))

            with self.assertRaises(ge.NotFoundException) as exception:
                processing_graph = ge.processing_graph_by_id(NOT_FOUND_UUID)

                result_descriptor = processing_graph.get_result_descriptor()

            self.assertEqual(
                str(exception.exception),
                f"Processing graph id '{NOT_FOUND_UUID}' does not exist (Unknown processing graph id)\n"
                f"Request id: {REQUEST_ID}",
            )

    def test_wrong_request(self):
        # pylint: disable=duplicate-code

        with UrllibMocker() as m:
            m.post(
                "http://mock-instance/anonymous",
                json={"id": "c4983c3e-9b53-47ae-bda9-382223bd5081", "project": None, "view": None},
            )

            m.get(
                "http://mock-instance/processingGraphs/5b9508a8-bd34-5a1c-acd6-75bb832d2d38/metadata",
                json={
                    "type": "plot",
                    "spatialReference": "EPSG:4326",
                },
                request_headers={"Authorization": "Bearer c4983c3e-9b53-47ae-bda9-382223bd5081"},
            )

            m.get(
                "http://mock-instance/processingGraphs/foo/metadata",
                json=problem_details(
                    404,
                    "unknown-processing-graph-id",
                    "Unknown processing graph id",
                    f"Processing graph id '{NOT_FOUND_UUID}' does not exist",
                ),
                request_headers={"Authorization": "Bearer c4983c3e-9b53-47ae-bda9-382223bd5081"},
            )

            ge.initialize("http://mock-instance")

            processing_graph = ge.processing_graph_by_id("5b9508a8-bd34-5a1c-acd6-75bb832d2d38")

            time = datetime.strptime("2014-04-01T12:00:00.000Z", ge.DEFAULT_ISO_TIME_FORMAT)

            with self.assertRaises(ge.MethodNotCalledOnVectorException):
                processing_graph.get_dataframe(
                    ge.QueryRectangle(
                        ge.BoundingBox2D(-180.0, -90.0, 180.0, 90.0),
                        ge.TimeInterval(time),
                    )
                )

    def test_plot_error(self):
        with UrllibMocker() as m:
            m.post(
                "http://mock-instance/anonymous",
                json={"id": "c4983c3e-9b53-47ae-bda9-382223bd5081", "project": None, "view": None},
            )

            m.post(
                "http://mock-instance/processingGraphs",
                json={"id": "5b9508a8-bd34-5a1c-acd6-75bb832d2d38"},
                request_headers={"Authorization": "Bearer c4983c3e-9b53-47ae-bda9-382223bd5081"},
            )

            m.get(
                "http://mock-instance/processingGraphs/5b9508a8-bd34-5a1c-acd6-75bb832d2d38/metadata",
                json={
                    "type": "plot",
                    "spatialReference": "EPSG:4326",
                },
                request_headers={"Authorization": "Bearer c4983c3e-9b53-47ae-bda9-382223bd5081"},
            )

            m.get(
                # pylint: disable=line-too-long
                "http://mock-instance/plot/5b9508a8-bd34-5a1c-acd6-75bb832d2d38?bbox=-180.0%2C-90.0%2C180.0%2C90.0&crs=EPSG%3A4326&time=2004-04-01T12%3A00%3A00.000%2B00%3A00&spatialResolution=0.1%2C0.1",
                status_code=400,
                json=problem_details(
                    400,
                    "unknown-band",
                    "Unknown band",
                    "Operator error",
                    ["Unknown band 'nir'"],
                ),
                request_headers={"Authorization": "Bearer c4983c3e-9b53-47ae-bda9-382223bd5081"},
            )

            ge.initialize("http://mock-instance")

            processing_graph_definition = {
                "type": "Plot",
                "operator": {
                    "type": "Histogram",
                    "params": {"columnName": "ndvi", "bounds": "data", "buckets": {"type": "number", "value": 20}},
                    "sources": {
                        "source": {
                            "type": "GdalSource",
                            "params": {"data": "ndvi"},
                        }
                    },
                },
            }

            time = datetime.strptime("2004-04-01T12:00:00.000Z", ge.DEFAULT_ISO_TIME_FORMAT)

            processing_graph = ge.register_processing_graph(processing_graph_definition)

            with self.assertRaises(ge.BadRequestException) as ctx:
                processing_graph.plot_chart(
                    ge.QueryRectangle(
                        ge.BoundingBox2D(-180.0, -90.0, 180.0, 90.0),
                        ge.TimeInterval(time),
                    ),
                    spatial_resolution=ge.SpatialResolution(0.1, 0.1),
                )

            self.assertEqual(
                str(ctx.exception),
                f"Operator error (Unknown band)\nCaused by: Unknown band 'nir'\nRequest id: {REQUEST_ID}",
            )


if __name__ == "__main__":
    unittest.main()
