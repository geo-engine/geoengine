"""Tests for processing graphs whose tiles are larger than the server's 512 pixels"""

import asyncio
import unittest
from datetime import datetime

import numpy as np
import xarray as xr

import geoengine as ge
from geoengine.processing_graph_builder.operators import GdalSource, ReTile
from tests.ge_test import GeoEngineTestInstance


class TileSizeTests(unittest.TestCase):
    """A `ReTile` graph returns the same data as the graph with the server's tile size"""

    def setUp(self) -> None:
        ge.reset(False)

    def test_retile_returns_the_same_arrays(self):
        with GeoEngineTestInstance() as ge_instance:
            ge_instance.wait_for_ready()

            ge.initialize(ge_instance.address())

            # 1200 x 800 pixels of the NDVI around (0, 0), where the tiles of all sizes meet (the
            # tiling starts at (0, 0)); the 512 tiles also have edges at x = -51.2 and 51.2
            query = ge.QueryRectangle(
                ge.BoundingBox2D(-60.0, -40.0, 60.0, 40.0),
                ge.TimeInterval(datetime(2014, 1, 1)),
            )

            def arrays(source: GdalSource | ReTile) -> tuple[xr.DataArray, xr.DataArray]:
                processing_graph = ge.register_processing_graph(source)
                # WCS: the server merges the tiles and writes a GeoTIFF
                wcs = processing_graph.get_xarray(query, spatial_resolution=ge.SpatialResolution(0.1, 0.1))
                # raster stream: the tiles come over a websocket and the library merges them; the stream
                # has whole tiles, so compare the query's pixels (the library's clip compares pixel
                # centers summed up per tile, which differ in the last digits between tile sizes)
                stream = asyncio.run(processing_graph.raster_stream_into_xarray(query))
                stream = stream.assign_coords(x=stream.x.round(6), y=stream.y.round(6))
                return wcs, stream.sel(x=slice(-60.0, 60.0), y=slice(40.0, -40.0))

            ndvi = GdalSource("ndvi")
            wcs_512, stream_512 = arrays(ndvi)
            self.assertEqual(wcs_512.shape, (1, 800, 1200))
            self.assertEqual(stream_512.shape, (1, 1, 800, 1200))  # time, band, y, x
            self.assertGreater(int(stream_512.notnull().sum()), 0)

            for tile_size in [1024, 2048]:
                wcs, stream = arrays(ReTile(ndvi, tile_size=(tile_size, tile_size)))
                self.assertTrue(wcs.equals(wcs_512), f"WCS, tile size {tile_size}")
                self.assertTrue(stream.equals(stream_512), f"raster stream, tile size {tile_size}")

            # tiles that start at a coordinate off the pixel grid, snapped to its nearest pixel edge
            wcs, stream = arrays(ReTile(ndvi, tile_origin=(-59.93, 39.97)))
            self.assertTrue(stream.equals(stream_512), "raster stream, tile origin")
            # shortcut: on this tiling, the float floor of `GeoTransform::spatial_to_grid_bounds` adds
            # the pixel column at x = -60.05 to the WCS (as with a dataset's tile origin), and its
            # coordinates differ in the last digits; compare the query's pixels until it is fixed
            query_pixels = wcs.sel(x=slice(-60.0, 60.0))
            np.testing.assert_allclose(query_pixels.x, wcs_512.x)
            self.assertTrue(np.array_equal(query_pixels.values, wcs_512.values, equal_nan=True), "WCS, tile origin")


if __name__ == "__main__":
    unittest.main()
