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
    """A processing graph that streams one tile of 1024 × 1024 pixels"""

    size = 1024
    geo_transform = ge.GeoTransform(x_min=-180.0, y_max=90.0, x_pixel_size=0.125, y_pixel_size=-0.125)
    time = ge.TimeInterval(datetime(2014, 1, 1), datetime(2014, 1, 2))
    data = np.arange(size * size, dtype=np.uint8)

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
                        bottom_right_idx=ge.GridIdx2D(x_idx=self.size - 1, y_idx=self.size - 1),
                    ),
                ),
            ),
            time=ge.TimeDescriptor(dimension=ge.IrregularTimeDimension(), bounds=None),
        )

    async def raster_stream(self, _query):
        yield RasterTile2D((self.size, self.size), pa.array(self.data), self.geo_transform, "EPSG:4326", self.time, 0)


class RasterProcessingGraphRioWriterTests(unittest.TestCase):
    """Tests for `RasterProcessingGraphRioWriter`"""

    def test_it_writes_tiles_of_their_own_size(self):
        graph = FakeProcessingGraph()
        with tempfile.TemporaryDirectory() as directory:
            writer = RasterProcessingGraphRioWriter(f"{directory}/out_", graph)  # type: ignore[arg-type]
            query = ge.RasterQueryRectangle(
                ge.BoundingBox2D(-180.0, -38.0, -52.0, 90.0),
                ge.TimeInterval(datetime(2014, 1, 1), datetime(2014, 1, 2)),
                [0],
            )

            asyncio.run(writer.query_and_write(query))

            with rio.open(f"{directory}/out_2014-01-01_00-00-00.tif") as dataset:
                written = dataset.read(1)
        np.testing.assert_array_equal(written, graph.data.reshape((graph.size, graph.size)))


if __name__ == "__main__":
    unittest.main()
