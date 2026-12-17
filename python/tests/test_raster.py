"""Tests regarding raster tiles"""

import json
import unittest
from datetime import datetime

import numpy as np
import pyarrow as pa
import rasterio as rio

import geoengine as ge
from geoengine.processing_graph import RasterStreamProcessing


class RasterTests(unittest.TestCase):
    """Test runner regarding raster tiles"""

    test_data: ge.RasterTile2D

    def setUp(self) -> None:
        time = ge.TimeInterval(start=datetime(2020, 1, 1, 0, 0, 0, 0))
        raster_data = rio.open("tests/responses/ndvi.tiff")
        bounds = raster_data.bounds
        no_data_value = 255  # raster_data.nodata is 0 which is propably wrong)
        numpy_array = raster_data.read(1)
        numpy_masked = np.ma.masked_equal(numpy_array, no_data_value)
        array = pa.array(numpy_masked.reshape(-1))
        geo_transform = ge.types.GeoTransform(
            x_min=bounds[0],
            y_max=bounds[3],
            x_pixel_size=45.0,
            y_pixel_size=-22.5,
        )
        pixel_bounds = ge.GridBoundingBox2D(
            top_left_idx=ge.GridIdx2D(x_idx=0, y_idx=0),
            bottom_right_idx=ge.GridIdx2D(x_idx=raster_data.shape[1] - 1, y_idx=raster_data.shape[0] - 1),
        )

        self.test_data = ge.RasterTile2D(
            data=array,
            geo_transform=geo_transform,
            crs="EPSG:4326",
            time=time,
            band=0,
            tile_pixel_bounds=pixel_bounds,
            query_pixel_bounds=pixel_bounds,
        )

    def test_shape(self) -> None:
        """Test the shape property"""
        self.assertEqual(self.test_data.shape, (8, 8))

    def test_data_type(self) -> None:
        """Test the data_type property"""
        self.assertEqual(self.test_data.data_type, pa.uint8())

    def test_numpy_data_type(self) -> None:
        """Test the numpy_data_type property"""
        self.assertEqual(self.test_data.numpy_data_type, np.uint8)

    def test_has_null_values(self) -> None:
        """Test the has_null_values property"""
        self.assertTrue(self.test_data.has_null_values)

    def test_time_start_ms(self) -> None:
        """Test the time_start_ms property"""
        self.assertEqual(self.test_data.time_start_ms, np.datetime64(datetime(2020, 1, 1, 0, 0, 0, 0), "ms"))

    def test_pixel_size(self) -> None:
        """Test the pixel_size property"""
        self.assertEqual(self.test_data.pixel_size, (45.0, -22.5))

    def test_to_numpy_data_array(self) -> None:
        """Test the to_numpy_data_array method"""
        numpy_array = self.test_data.to_numpy_data_array()
        self.assertEqual(numpy_array.shape, (8, 8))
        self.assertEqual(numpy_array.dtype, np.uint8)

    def test_to_numpy_mask_array(self) -> None:
        """Test the to_numpy_mask_array method"""
        numpy_array = self.test_data.to_numpy_mask_array()
        self.assertIsInstance(numpy_array, np.ndarray)
        assert isinstance(numpy_array, np.ndarray)
        self.assertEqual(numpy_array.shape, (8, 8))
        self.assertEqual(numpy_array.dtype, bool)

    def test_to_numpy_masked_array(self) -> None:
        """Test the to_numpy_masked_array method"""
        numpy_array = self.test_data.to_numpy_masked_array()
        assert isinstance(numpy_array, np.ma.MaskedArray)
        self.assertEqual(numpy_array.shape, (8, 8))
        self.assertEqual(numpy_array.dtype, np.uint8)
        self.assertEqual(numpy_array.mask.shape, (8, 8))
        self.assertEqual(numpy_array.mask.dtype, bool)

    def test_to_xarray(self) -> None:
        """Test the to_xarray method"""
        xarray = self.test_data.to_xarray()
        self.assertEqual(xarray.shape, (8, 8))
        self.assertTrue(issubclass(xarray.dtype.type, np.floating))
        origin_x = xarray.x.values[0]
        origin_y = xarray.y.values[0]
        self.assertEqual(origin_x, self.test_data.geo_transform.x_min + self.test_data.geo_transform.x_pixel_size / 2)
        self.assertEqual(origin_y, self.test_data.geo_transform.y_max + self.test_data.geo_transform.y_pixel_size / 2)

    def test_to_xarray_clips_to_the_pixels_of_the_query(self) -> None:
        """The clip keeps the query's pixels, as the server sends their bounds with each tile"""
        # the server's tiling grid has its origin at (0, 0)
        grid = ge.GeoTransform(x_min=0.0, y_max=0.0, x_pixel_size=0.1, y_pixel_size=-0.1)

        def tiles(bbox: ge.BoundingBox2D) -> list[ge.RasterTile2D]:
            """The tiles of 512 × 512 pixels around (0, 0) that intersect -60..60, -40..40"""
            return [
                ge.RasterTile2D(
                    data=pa.array(np.zeros(512 * 512, dtype=np.uint8)),
                    geo_transform=grid,
                    crs="EPSG:4326",
                    time=ge.TimeInterval(start=datetime(2020, 1, 1)),
                    band=0,
                    tile_pixel_bounds=ge.GridBoundingBox2D(
                        top_left_idx=ge.GridIdx2D(x_idx=tile_x * 512, y_idx=tile_y * 512),
                        bottom_right_idx=ge.GridIdx2D(x_idx=tile_x * 512 + 511, y_idx=tile_y * 512 + 511),
                    ),
                    query_pixel_bounds=grid.spatial_to_grid_bounds(bbox),
                )
                for tile_y in [-1, 0]
                for tile_x in [-2, -1, 0, 1]
            ]

        bbox = ge.BoundingBox2D(-60.0, -40.0, 60.0, 40.0)
        merged = RasterStreamProcessing.merge_tiles([tile.to_xarray(clip_to_query=True) for tile in tiles(bbox)])
        assert merged is not None
        self.assertEqual(merged.shape, (1, 800, 1200))

        # bounds within pixels keep them
        bbox = ge.BoundingBox2D(-59.97, -39.97, 59.97, 39.97)
        merged = RasterStreamProcessing.merge_tiles([tile.to_xarray(clip_to_query=True) for tile in tiles(bbox)])
        assert merged is not None
        self.assertEqual(merged.shape, (1, 800, 1200))
        self.assertAlmostEqual(float(merged.y.max()), 39.95)

    def test_from_ge_record_batch(self) -> None:
        time = np.datetime64(datetime(2020, 1, 1, 0, 0, 0, 0), "ms").astype(np.int64)
        raster_data = rio.open("tests/responses/ndvi.tiff")
        bounds = raster_data.bounds
        no_data_value = 255  # raster_data.nodata is 0 which is propably wrong)
        numpy_array = raster_data.read(1)
        numpy_masked = np.ma.masked_equal(numpy_array, no_data_value)
        array = pa.array(numpy_masked.reshape(-1))
        print(type(array))

        metadata = {
            "geoTransform": json.dumps(
                {
                    "originCoordinate": {
                        "x": bounds[0],
                        "y": bounds[3],
                    },
                    "xPixelSize": 45.0,
                    "yPixelSize": -22.5,
                }
            ),
            "xSize": str(raster_data.shape[1]),
            "ySize": str(raster_data.shape[0]),
            "spatialReference": "EPSG:4326",
            "time": json.dumps({"start": int(time), "end": int(time)}),
            "band": "0",
            "tilePixelBounds": json.dumps(
                {
                    "topLeftIdx": {"xIdx": 0, "yIdx": 0},
                    "bottomRightIdx": {
                        "xIdx": raster_data.shape[1] - 1,
                        "yIdx": raster_data.shape[0] - 1,
                    },
                }
            ),
            "queryPixelBounds": json.dumps(
                {
                    "topLeftIdx": {"xIdx": 0, "yIdx": 0},
                    "bottomRightIdx": {
                        "xIdx": raster_data.shape[1] - 1,
                        "yIdx": raster_data.shape[0] - 1,
                    },
                }
            ),
        }

        batch = pa.RecordBatch.from_arrays([array], names=["data"], metadata=metadata)

        raster_tile = ge.RasterTile2D.from_ge_record_batch(batch)

        self.assertEqual(raster_tile.time_start_ms, self.test_data.time_start_ms)
        self.assertEqual(raster_tile.shape, self.test_data.shape)
        self.assertAlmostEqual(raster_tile.geo_transform.x_min, self.test_data.geo_transform.x_min)
        self.assertAlmostEqual(raster_tile.geo_transform.y_max, self.test_data.geo_transform.y_max)
        self.assertAlmostEqual(raster_tile.geo_transform.x_pixel_size, self.test_data.geo_transform.x_pixel_size)
        self.assertAlmostEqual(raster_tile.geo_transform.y_pixel_size, self.test_data.geo_transform.y_pixel_size)
        self.assertEqual(raster_tile.crs, self.test_data.crs)
        self.assertEqual(raster_tile.data_type, self.test_data.data_type)
        self.assertEqual(raster_tile.numpy_data_type, self.test_data.numpy_data_type)
        self.assertEqual(raster_tile.has_null_values, self.test_data.has_null_values)
        self.assertEqual(raster_tile.pixel_size, self.test_data.pixel_size)
        self.assertEqual(raster_tile.data, self.test_data.data)
