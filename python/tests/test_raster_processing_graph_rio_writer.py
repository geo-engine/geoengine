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
    """A processing graph with data in one tile of 512 × 512 pixels, streamed as the server sends it for a query"""

    geo_transform = ge.GeoTransform(x_min=0.0, y_max=0.0, x_pixel_size=0.1, y_pixel_size=-0.1)
    time = ge.TimeInterval(datetime(2014, 1, 1), datetime(2014, 1, 2))
    # a prime modulus, so that rows differ
    data = (np.arange(512 * 512) % 251).astype(np.uint8)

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

    async def raster_stream(self, query):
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
            query_pixel_bounds=self.geo_transform.spatial_to_grid_bounds(query.spatial_bounds),
        )


class RasterProcessingGraphRioWriterTests(unittest.TestCase):
    """Tests for `RasterProcessingGraphRioWriter`"""

    def write(self, bounds: ge.BoundingBox2D):
        """Write the graph's data within `bounds` and read the file"""
        with tempfile.TemporaryDirectory() as directory:
            writer = RasterProcessingGraphRioWriter(f"{directory}/out_", FakeProcessingGraph())  # type: ignore[arg-type]
            query = ge.RasterQueryRectangle(bounds, ge.TimeInterval(datetime(2014, 1, 1), datetime(2014, 1, 2)), [0])

            asyncio.run(writer.query_and_write(query))

            with rio.open(f"{directory}/out_2014-01-01_00-00-00.tif") as dataset:
                return dataset.read(1), dataset.transform

    def test_it_writes_the_pixels_of_the_query(self):
        # bounds within pixels keep them: the pixels 100..=399 × 49..=449
        written, transform = self.write(ge.BoundingBox2D(10.03, -44.97, 39.97, -4.97))

        self.assertAlmostEqual(transform.c, 10.0)
        self.assertAlmostEqual(transform.f, -4.9)
        np.testing.assert_array_equal(written, FakeProcessingGraph.data.reshape((512, 512))[49:450, 100:400])

    def test_it_writes_only_the_extent_of_the_data(self):
        # the query sticks out of the data on every side
        written, transform = self.write(ge.BoundingBox2D(-10.0, -60.0, 60.0, 10.0))

        self.assertEqual((transform.c, transform.f), (0.0, 0.0))
        np.testing.assert_array_equal(written, FakeProcessingGraph.data.reshape((512, 512)))


if __name__ == "__main__":
    unittest.main()
