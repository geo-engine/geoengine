"""Tests for writing raster processing graphs with rasterio"""

import asyncio
import tempfile
import unittest
from datetime import datetime

import numpy as np
import pyarrow as pa
import rasterio as rio

import geoengine as ge
from geoengine.raster import RasterTile2D
from geoengine.raster_processing_graph_rio_writer import RasterProcessingGraphRioWriter
from geoengine.types import RasterBandDescriptor


class FakeProcessingGraph:
    """A processing graph that streams one tile of 512 × 512 pixels, as the server sends it for a query"""

    geo_transform = ge.GeoTransform(x_min=0.0, y_max=0.0, x_pixel_size=0.1, y_pixel_size=-0.1)
    time = ge.TimeInterval(datetime(2014, 1, 1), datetime(2014, 1, 2))
    # a prime modulus, so that rows differ
    data = (np.arange(512 * 512) % 251).astype(np.uint8)

    def __init__(self, query_pixel_bounds: ge.GridBoundingBox2D):
        self.query_pixel_bounds = query_pixel_bounds

    def get_result_descriptor(self):
        return ge.RasterResultDescriptor(
            "U8",
            [RasterBandDescriptor("band", ge.UnitlessMeasurement())],
            "EPSG:4326",
            spatial_grid=ge.SpatialGridDescriptor(
                descriptor="source",
                spatial_grid=ge.SpatialGridDefinition(
                    geo_transform=self.geo_transform,
                    grid_bounds=ge.GridBoundingBox2D(
                        top_left_idx=ge.GridIdx2D(x_idx=0, y_idx=0),
                        bottom_right_idx=ge.GridIdx2D(x_idx=511, y_idx=511),
                    ),
                ),
            ),
            time=ge.TimeDescriptor(dimension=ge.IrregularTimeDimension(), bounds=None),
        )

    async def raster_stream(self, _query):
        yield RasterTile2D(
            (512, 512),
            pa.array(self.data),
            self.geo_transform,
            "EPSG:4326",
            self.time,
            0,
            pixel_bounds=ge.GridBoundingBox2D(
                top_left_idx=ge.GridIdx2D(x_idx=0, y_idx=0),
                bottom_right_idx=ge.GridIdx2D(x_idx=511, y_idx=511),
            ),
            query_pixel_bounds=self.query_pixel_bounds,
        )


class RasterProcessingGraphRioWriterTests(unittest.TestCase):
    """Tests for `RasterProcessingGraphRioWriter`"""

    def test_it_writes_the_pixels_of_the_query(self):
        # the server's pixels for the bounds 10.03, -44.97, 39.97, -4.97, which lie within pixels
        graph = FakeProcessingGraph(
            ge.GridBoundingBox2D(
                top_left_idx=ge.GridIdx2D(x_idx=100, y_idx=49),
                bottom_right_idx=ge.GridIdx2D(x_idx=399, y_idx=449),
            )
        )
        with tempfile.TemporaryDirectory() as directory:
            writer = RasterProcessingGraphRioWriter(f"{directory}/out_", graph)  # type: ignore[arg-type]
            query = ge.RasterQueryRectangle(
                ge.BoundingBox2D(10.03, -44.97, 39.97, -4.97),
                ge.TimeInterval(datetime(2014, 1, 1), datetime(2014, 1, 2)),
                [0],
            )

            asyncio.run(writer.query_and_write(query))

            with rio.open(f"{directory}/out_2014-01-01_00-00-00.tif") as dataset:
                written = dataset.read(1)
                self.assertAlmostEqual(dataset.transform.c, 10.0)
                self.assertAlmostEqual(dataset.transform.f, -4.9)
        np.testing.assert_array_equal(written, graph.data.reshape((512, 512))[49:450, 100:400])


if __name__ == "__main__":
    unittest.main()
