"""Tests for the processing graph builder operators."""

import datetime
import unittest

from geoengine import processing_graph_builder as wb
from geoengine.processing_graph_builder.operators import ColumnNamesNames
from geoengine.types import ContinuousMeasurement, RasterBandDescriptor


class OperatorsTests(unittest.TestCase):
    """Tests for the processing graph builder operators."""

    def test_gdal_source(self):
        processing_graph = wb.operators.GdalSource("ndvi")

        self.assertEqual(processing_graph.to_dict(), {"type": "GdalSource", "params": {"data": "ndvi"}})

        self.assertEqual(
            wb.operators.GdalSource.from_operator_dict(processing_graph.to_dict()).to_dict(), processing_graph.to_dict()
        )

    def test_ogr_source(self):
        processing_graph = wb.operators.OgrSource("ne_10m_ports")

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "OgrSource",
                "params": {"data": "ne_10m_ports", "attributeProjection": None, "attributeFilters": None},
            },
        )

        self.assertEqual(
            wb.operators.OgrSource.from_operator_dict(processing_graph.to_dict()).to_dict(), processing_graph.to_dict()
        )

    def test_interpolation(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.Interpolation(
            source_operator=source_operator,
            interpolation="nearestNeighbor",
            output_method="fraction",
            output_x=0.5,
            output_y=0.5,
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "Interpolation",
                "params": {
                    "interpolation": "nearestNeighbor",
                    "outputResolution": {"type": "fraction", "x": 0.5, "y": 0.5},
                },
                "sources": {
                    "raster": {"type": "GdalSource", "params": {"data": "ndvi"}},
                },
            },
        )

        self.assertEqual(
            wb.operators.Interpolation.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_raster_vector_join(self):
        raster_source_operator = wb.operators.GdalSource("ndvi")

        vector_source_operator = wb.operators.OgrSource("ne_10m_ports")

        processing_graph = wb.operators.RasterVectorJoin(
            raster_sources=[raster_source_operator],
            vector_source=vector_source_operator,
            names=ColumnNamesNames(["test"]),
            temporal_aggregation="none",
            feature_aggregation="mean",
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "RasterVectorJoin",
                "params": {
                    "names": {"type": "names", "values": ["test"]},
                    "temporalAggregation": "none",
                    "temporalAggregationIgnoreNoData": False,
                    "featureAggregation": "mean",
                    "featureAggregationIgnoreNoData": False,
                },
                "sources": {
                    "vector": {
                        "type": "OgrSource",
                        "params": {"data": "ne_10m_ports", "attributeProjection": None, "attributeFilters": None},
                    },
                    "rasters": [{"type": "GdalSource", "params": {"data": "ndvi"}}],
                },
            },
        )

        self.assertEqual(
            wb.operators.RasterVectorJoin.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_point_in_polygon_filter(self):
        processing_graph = wb.operators.PointInPolygonFilter(
            point_source=wb.operators.OgrSource("ne_10m_ports"),
            polygon_source=wb.operators.OgrSource("germany_outline"),
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "PointInPolygonFilter",
                "params": {},
                "sources": {
                    "points": {
                        "type": "OgrSource",
                        "params": {"data": "ne_10m_ports", "attributeProjection": None, "attributeFilters": None},
                    },
                    "polygons": {
                        "type": "OgrSource",
                        "params": {"data": "germany_outline", "attributeProjection": None, "attributeFilters": None},
                    },
                },
            },
        )

        self.assertEqual(
            wb.operators.PointInPolygonFilter.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_raster_scaling(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.RasterScaling(
            source=source_operator, slope=1.0, offset=None, scaling_mode="mulSlopeAddOffset", output_measurement=None
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "RasterScaling",
                "params": {
                    "offset": {
                        "type": "auto",
                    },
                    "slope": {"type": "constant", "value": 1.0},
                    "scalingMode": "mulSlopeAddOffset",
                },
                "sources": {"raster": {"type": "GdalSource", "params": {"data": "ndvi"}}},
            },
        )

        self.assertEqual(
            wb.operators.RasterScaling.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_raster_scaling_metadata_key(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.RasterScaling(
            source=source_operator,
            slope="msg.calibration_slope",
            offset="msg.calibration_offset",
            scaling_mode="subOffsetDivSlope",
            output_measurement=None,
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "RasterScaling",
                "params": {
                    "offset": {"type": "metadataKey", "value": {"key": "msg.calibration_offset"}},
                    "slope": {"type": "metadataKey", "value": {"key": "msg.calibration_slope"}},
                    "scalingMode": "subOffsetDivSlope",
                },
                "sources": {"raster": {"type": "GdalSource", "params": {"data": "ndvi"}}},
            },
        )

        self.assertEqual(
            wb.operators.RasterScaling.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_raster_type_conversion(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.RasterTypeConversion(source=source_operator, output_data_type="U8")

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "RasterTypeConversion",
                "params": {
                    "outputDataType": "U8",
                },
                "sources": {"raster": {"type": "GdalSource", "params": {"data": "ndvi"}}},
            },
        )

        self.assertEqual(
            wb.operators.RasterTypeConversion.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_reprojection(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.Reprojection(source=source_operator, target_spatial_reference="EPSG:4326")

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "Reprojection",
                "params": {
                    "targetSpatialReference": "EPSG:4326",
                },
                "sources": {"source": {"type": "GdalSource", "params": {"data": "ndvi"}}},
            },
        )

        self.assertEqual(
            wb.operators.Reprojection.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_expression(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.Expression(
            source=source_operator,
            expression="x + 1",
            output_type="U8",
            output_band=RasterBandDescriptor(
                "ndvi",
                measurement=ContinuousMeasurement(
                    "vegetation",
                    unit=None,
                ),
            ),
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "Expression",
                "params": {
                    "expression": "x + 1",
                    "outputType": "U8",
                    "mapNoData": False,
                    "outputBand": {
                        "name": "ndvi",
                        "measurement": {
                            "type": "continuous",
                            "measurement": "vegetation",
                            "unit": None,
                        },
                    },
                },
                "sources": {"raster": {"type": "GdalSource", "params": {"data": "ndvi"}}},
            },
        )

        self.assertEqual(
            wb.operators.Expression.from_operator_dict(processing_graph.to_dict()).to_dict(), processing_graph.to_dict()
        )

    def test_temporal_raster_aggregation(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.TemporalRasterAggregation(
            source=source_operator,
            aggregation_type="mean",
            ignore_no_data=True,
            window_size=1,
            granularity="days",
            output_type="U8",
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "TemporalRasterAggregation",
                "params": {
                    "aggregation": {"type": "mean", "ignoreNoData": True, "percentile": None},
                    "window": {"granularity": "days", "step": 1},
                    "windowReference": None,
                    "outputType": "U8",
                },
                "sources": {"raster": {"type": "GdalSource", "params": {"data": "ndvi"}}},
            },
        )

        self.assertEqual(
            wb.operators.TemporalRasterAggregation.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_time_shift_operator(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.TimeShift(
            source=source_operator, shift_type="relative", granularity="days", value=1
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "TimeShift",
                "params": {"type": "relative", "granularity": "days", "value": 1},
                "sources": {"source": {"type": "GdalSource", "params": {"data": "ndvi"}}},
            },
        )

    def test_processing_graph_to_operator(self):
        operator = wb.operators.GdalSource("ndvi")
        operator = wb.operators.RasterTypeConversion(source=operator, output_data_type="U8")
        operator = wb.operators.RasterScaling(
            source=operator, slope=1.0, offset=None, scaling_mode="mulSlopeAddOffset", output_measurement=None
        )

        processing_graph_dict = operator.to_processing_graph_dict()
        other_processing_graph_dict = wb.operators.Operator.from_processing_graph_dict(
            operator.to_processing_graph_dict()
        ).to_processing_graph_dict()

        self.assertEqual(processing_graph_dict, other_processing_graph_dict)

    def test_processing_graph_from_operator(self):
        operator = wb.operators.GdalSource("ndvi")
        operator = wb.operators.RasterTypeConversion(source=operator, output_data_type="U8")
        operator = wb.operators.RasterScaling(
            source=operator, slope=1.0, offset=None, scaling_mode="mulSlopeAddOffset", output_measurement=None
        )

        processing_graph_dict = operator.to_processing_graph_dict()
        other_operator = wb.operators.Operator.from_processing_graph_dict(processing_graph_dict)

        self.assertEqual(operator.to_processing_graph_dict(), other_operator.to_processing_graph_dict())

    def test_raster_downsampling(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.Downsampling(
            source_operator=source_operator,
            sample_method="nearestNeighbor",
            output_method="fraction",
            output_x=2,
            output_y=2,
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "Downsampling",
                "params": {
                    "samplingMethod": "nearestNeighbor",
                    "outputResolution": {"type": "fraction", "x": 2, "y": 2},
                },
                "sources": {
                    "raster": {"type": "GdalSource", "params": {"data": "ndvi"}},
                },
            },
        )

        self.assertEqual(
            wb.operators.Downsampling.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_raster_onnx(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.Onnx(
            source=source_operator,
            model="cat_by_shadow.onnx",
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "Onnx",
                "params": {
                    "model": "cat_by_shadow.onnx",
                },
                "sources": {"raster": {"type": "GdalSource", "params": {"data": "ndvi"}}},
            },
        )
        self.assertEqual(
            wb.operators.Onnx.from_operator_dict(processing_graph.to_dict()).to_dict(), processing_graph.to_dict()
        )

    def test_raster_onnx_tile_size(self):
        processing_graph = wb.operators.Onnx(
            source=wb.operators.GdalSource("ndvi"),
            model="cat_by_shadow.onnx",
            tile_size=(256, 128),
        )

        self.assertEqual(processing_graph.to_dict()["params"], {"model": "cat_by_shadow.onnx", "tileSize": [256, 128]})
        self.assertEqual(
            wb.operators.Onnx.from_operator_dict(processing_graph.to_dict()).to_dict(), processing_graph.to_dict()
        )

    def test_onnx_object_detection(self):
        processing_graph = wb.operators.OnnxObjectDetection(
            source=wb.operators.GdalSource("ndvi"),
            model="yolo",
            expected_resolution=0.1,
            num_classes=80,
            overlap=(32, 16),
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "OnnxObjectDetection",
                "params": {
                    "model": "yolo",
                    "expectedResolution": 0.1,
                    "resolutionEpsilon": 0.01,
                    "layout": {"yoloBoxes": {"objectness": False}},
                    "numClasses": 80,
                    "confThreshold": 0.5,
                    "iouThreshold": 0.5,
                    "overlap": [32, 16],
                },
                "sources": {"raster": {"type": "GdalSource", "params": {"data": "ndvi"}}},
            },
        )
        self.assertEqual(
            wb.operators.VectorOperator.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

        without_overlap = wb.operators.OnnxObjectDetection(
            source=wb.operators.GdalSource("ndvi"), model="yolo", expected_resolution=0.1, num_classes=1
        )
        self.assertNotIn("overlap", without_overlap.to_dict()["params"])
        self.assertEqual(
            wb.operators.OnnxObjectDetection.from_operator_dict(without_overlap.to_dict()).to_dict(),
            without_overlap.to_dict(),
        )

    def test_raster_stacker(self):
        source_operator1 = wb.operators.GdalSource("ndvi")
        source_operator2 = wb.operators.GdalSource("elevation")

        processing_graph = wb.operators.RasterStacker(
            sources=[source_operator1, source_operator2],
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "RasterStacker",
                "params": {"renameBands": {"type": "default"}},
                "sources": {
                    "rasters": [
                        {"type": "GdalSource", "params": {"data": "ndvi"}},
                        {"type": "GdalSource", "params": {"data": "elevation"}},
                    ]
                },
            },
        )
        self.assertEqual(
            wb.operators.RasterStacker.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_raster_stacker_with_rename(self):
        source_operator1 = wb.operators.GdalSource("ndvi")
        source_operator2 = wb.operators.GdalSource("elevation")

        processing_graph = wb.operators.RasterStacker(
            sources=[source_operator1, source_operator2],
            rename=wb.operators.RenameBandsRename(["vegetation_index", "elevation_meters"]),
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "RasterStacker",
                "params": {
                    "renameBands": {"type": "rename", "values": ["vegetation_index", "elevation_meters"]},
                },
                "sources": {
                    "rasters": [
                        {"type": "GdalSource", "params": {"data": "ndvi"}},
                        {"type": "GdalSource", "params": {"data": "elevation"}},
                    ]
                },
            },
        )
        self.assertEqual(
            wb.operators.RasterStacker.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_multiband_gdal_source(self):
        processing_graph = wb.operators.MultiBandGdalSource("multi_tile")

        self.assertEqual(
            processing_graph.to_dict(),
            {"type": "MultiBandGdalSource", "params": {"data": "multi_tile"}},
        )

        self.assertEqual(
            wb.operators.MultiBandGdalSource.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_multiband_gdal_source_from_dataset_name(self):
        from geoengine.datasets import DatasetName

        processing_graph = wb.operators.MultiBandGdalSource(DatasetName("multi_tile"))

        self.assertEqual(
            processing_graph.to_dict(),
            {"type": "MultiBandGdalSource", "params": {"data": "multi_tile"}},
        )

    def test_retile(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.ReTile(
            source_operator=source_operator,
            tile_size=(640, 640),
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "ReTile",
                "params": {"tileSize": [640, 640]},
                "sources": {"raster": {"type": "GdalSource", "params": {"data": "ndvi"}}},
            },
        )

        self.assertEqual(
            wb.operators.ReTile.from_operator_dict(processing_graph.to_dict()).to_dict(), processing_graph.to_dict()
        )

    def test_band_filter_by_names(self):
        source_operator = wb.operators.MultiBandGdalSource("multi_tile")

        processing_graph = wb.operators.BandFilter(source=source_operator, bands=["band_1", "band_2"])

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "BandFilter",
                "params": {"bands": ["band_1", "band_2"]},
                "sources": {"raster": {"type": "MultiBandGdalSource", "params": {"data": "multi_tile"}}},
            },
        )

        self.assertEqual(
            wb.operators.BandFilter.from_operator_dict(processing_graph.to_dict()).to_dict(), processing_graph.to_dict()
        )

    def test_band_filter_by_indices(self):
        source_operator = wb.operators.GdalSource("ndvi")

        processing_graph = wb.operators.BandFilter(source=source_operator, bands=[0, 1])

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "BandFilter",
                "params": {"bands": [0, 1]},
                "sources": {"raster": {"type": "GdalSource", "params": {"data": "ndvi"}}},
            },
        )

        self.assertEqual(
            wb.operators.BandFilter.from_operator_dict(processing_graph.to_dict()).to_dict(), processing_graph.to_dict()
        )

    def test_band_filter_rejects_empty_bands(self):
        source_operator = wb.operators.GdalSource("ndvi")

        with self.assertRaises(ValueError):
            wb.operators.BandFilter(source=source_operator, bands=[])

    def test_raster_onnx_via_dispatcher(self):
        source_operator = wb.operators.GdalSource("ndvi")

        parsed = wb.operators.RasterOperator.from_operator_dict(
            {
                "type": "Onnx",
                "params": {"model": "cat_by_shadow.onnx"},
                "sources": {"raster": source_operator.to_dict()},
            }
        )

        self.assertEqual(parsed.name(), "Onnx")
        self.assertEqual(parsed.to_dict()["type"], "Onnx")

    def test_polygon_rasterization_defaults(self):
        source_operator = wb.operators.OgrSource("germany")

        processing_graph = wb.operators.PolygonRasterization(source_operator, spatial_resolution=(0.1, 0.1))

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "PolygonRasterization",
                "params": {"spatialResolution": {"x": 0.1, "y": 0.1}},
                "sources": {"vector": source_operator.to_dict()},
            },
        )

        parsed = wb.operators.RasterOperator.from_operator_dict(processing_graph.to_dict())
        self.assertIsInstance(parsed, wb.operators.PolygonRasterization)
        self.assertEqual(parsed.to_dict(), processing_graph.to_dict())

    def test_polygon_rasterization(self):
        source_operator = wb.operators.OgrSource("land_cover")

        processing_graph = wb.operators.PolygonRasterization(
            source_operator,
            spatial_resolution=(10.0, 10.0),
            origin_coordinate=(5.0, 5.0),
            value=wb.operators.PolygonRasterizationValue.attribute("population", "sum", ignore_no_data=False),
            output_type="U32",
            output_measurement=ContinuousMeasurement("population", unit=None),
            time=wb.operators.PolygonRasterizationTime.regular(
                "years", reference=datetime.datetime(2020, 1, 1, tzinfo=datetime.UTC)
            ),
        )

        self.assertEqual(
            processing_graph.to_dict(),
            {
                "type": "PolygonRasterization",
                "params": {
                    "spatialResolution": {"x": 10.0, "y": 10.0},
                    "originCoordinate": {"x": 5.0, "y": 5.0},
                    "value": {
                        "type": "attribute",
                        "column": "population",
                        "aggregation": "sum",
                        "ignoreNoData": False,
                    },
                    "outputType": "U32",
                    "outputMeasurement": {"type": "continuous", "measurement": "population", "unit": None},
                    "time": {
                        "type": "regular",
                        "step": {"granularity": "years", "step": 1},
                        "reference": 1_577_836_800_000,
                    },
                },
                "sources": {"vector": source_operator.to_dict()},
            },
        )

        self.assertEqual(
            wb.operators.PolygonRasterization.from_operator_dict(processing_graph.to_dict()).to_dict(),
            processing_graph.to_dict(),
        )

    def test_polygon_rasterization_values_and_times(self):
        source_operator = wb.operators.OgrSource("germany")

        for value, time in [
            (
                wb.operators.PolygonRasterizationValue.constant(3.0),
                wb.operators.PolygonRasterizationTime.all_features(),
            ),
            (wb.operators.PolygonRasterizationValue.count(), wb.operators.PolygonRasterizationTime.feature_times()),
            (
                wb.operators.PolygonRasterizationValue.attribute("class", "medianEstimate"),
                wb.operators.PolygonRasterizationTime.regular("months", step=3),
            ),
        ]:
            processing_graph = wb.operators.PolygonRasterization(
                source_operator, spatial_resolution=(1.0, 2.0), value=value, time=time
            )

            self.assertEqual(processing_graph.to_dict()["params"]["value"], value.to_dict())
            self.assertEqual(processing_graph.to_dict()["params"]["time"], time.to_dict())
            self.assertEqual(
                wb.operators.PolygonRasterization.from_operator_dict(processing_graph.to_dict()).to_dict(),
                processing_graph.to_dict(),
            )

        with self.assertRaises(ValueError):
            wb.operators.PolygonRasterizationValue.from_dict({"type": "unknown"})


if __name__ == "__main__":
    unittest.main()
