"""Tests for vector streaming processing graphs"""

import asyncio
import unittest
import unittest.mock
from datetime import datetime
from uuid import UUID

import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa
import websockets.protocol

import geoengine as ge

from . import UrllibMocker

COORDINATE_TYPE = pa.list_(pa.field("xy", pa.float64(), nullable=False), 2)
VERTICES_TYPE = pa.list_(pa.field("vertices", COORDINATE_TYPE, nullable=False))
RINGS_TYPE = pa.list_(pa.field("rings", VERTICES_TYPE, nullable=False))
EMPTY_GEOMETRY_TYPES = {
    "multipoint": pa.list_(pa.field("points", COORDINATE_TYPE, nullable=False)),
    "multilinestring": pa.list_(pa.field("linestrings", VERTICES_TYPE, nullable=False)),
    "multipolygon": pa.list_(pa.field("polygons", RINGS_TYPE, nullable=False)),
}


class MockRequestsGet:
    """Mock for requests.get"""

    def __init__(self, json_data: dict[str, str]):
        self.__json = json_data

    def json(self) -> dict[str, str]:
        return self.__json


class MockWebsocket:
    """Mock for websockets.client.connect"""

    def __init__(self, chunks: list[bytes] | None = None):
        """Create a mock websocket with the given chunks or some default data"""

        if chunks is not None:
            self.__chunks = chunks
            return

        self.__chunks = []

        chunk_size = 2

        (geos, times, datas) = read_data()

        for i in range(len(geos) // chunk_size):
            self.__chunks.append(
                arrow_bytes(
                    geos[i * chunk_size : (i + 1) * chunk_size],
                    times[i * chunk_size : (i + 1) * chunk_size],
                    datas[i * chunk_size : (i + 1) * chunk_size],
                )
            )

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    @property
    def state(self) -> websockets.protocol.State:
        """Mock open impl"""
        return websockets.protocol.State.OPEN if len(self.__chunks) > 0 else websockets.protocol.State.CLOSED

    async def recv(self):
        return self.__chunks.pop(0)

    async def send(self, *args):
        pass

    async def close(self):
        pass


def read_data() -> tuple[list[str], list[list[int]], list[int]]:
    """Output vector data than can be subdivided into chunks"""
    geos = [
        "MULTIPOINT (-69.92356 12.43750)",
        "MULTIPOINT (-58.95141 -34.15333)",
        "MULTIPOINT (-59.00495 -34.09889)",
        "MULTIPOINT (-62.10088 -38.89444)",
        "MULTIPOINT (-62.30053 -38.78306)",
        "MULTIPOINT (-62.25989 -38.79194)",
        "MULTIPOINT (-61.85230 17.12278)",
        "MULTIPOINT (115.73810 -32.04750)",
    ]

    times = [
        [-8334632851200000, 8210298412799999],
        [-8334632851200000, 8210298412799999],
        [-8334632851200000, 8210298412799999],
        [-8334632851200000, 8210298412799999],
        [-8334632851200000, 8210298412799999],
        [-8334632851200000, 8210298412799999],
        [-8334632851200000, 8210298412799999],
        [-8334632851200000, 8210298412799999],
    ]

    datas = [
        1,
        2,
        3,
        4,
        5,
        6,
        7,
        8,
    ]

    return (
        geos,
        times,
        datas,
    )


def arrow_bytes(
    geo: list[str],
    time: list[list[int]],
    data: list[int] | list[int | None],
    geo_type: str = "multipoint",
    data_type: pa.DataType | None = None,
    data_name: str = "data",
) -> bytes:
    """Convert lists of vector data into an Arrow record batch with GeoArrow geometries within an IPC file"""

    if len(geo) > 0:
        geo_array = pa.array(gpd.GeoSeries.from_wkt(geo).to_arrow(geometry_encoding="geoarrow", interleaved=True))
    else:
        geo_array = pa.array([], type=EMPTY_GEOMETRY_TYPES[geo_type])

    schema = pa.schema(
        [
            pa.field(
                "__geometry",
                geo_array.type,
                nullable=False,
                metadata={
                    "ARROW:extension:name": f"geoarrow.{geo_type}",
                    "ARROW:extension:metadata": '{"crs": "EPSG:4326", "crs_type": "authority_code"}',
                },
            ),
            pa.field("__time", pa.list_(pa.int64(), 2), nullable=False),
            pa.field(data_name, data_type or pa.int64()),
        ]
    )
    batch = pa.RecordBatch.from_arrays(
        [
            geo_array,
            pa.array(time, type=schema.field("__time").type),
            pa.array(data, type=schema.field(data_name).type),
        ],
        schema=schema,
    )

    sink = pa.BufferOutputStream()

    with pa.ipc.new_file(sink, schema) as writer:
        writer.write_batch(batch)

    return sink.getvalue()


class ProcessingGraphVectorStreamTests(unittest.TestCase):
    """Test methods for retrieving vector processing graphs as data streams"""

    def setUp(self) -> None:
        ge.reset(False)

    def create_processing_graph(self) -> ge.ProcessingGraph:
        with UrllibMocker() as m:
            m.get(
                "http://localhost:3030/session",
                json={
                    "id": "00000000-0000-0000-0000-000000000000",
                },
            )
            ge.initialize("http://localhost:3030", token="no_token")

        with unittest.mock.patch(
            "geoengine.ProcessingGraph._ProcessingGraph__query_result_descriptor",
            return_value=ge.VectorResultDescriptor(
                spatial_reference="EPSG:4326",
                data_type=ge.VectorDataType.MULTI_POINT,
                columns={
                    "data": ge.VectorColumnInfo(
                        data_type=ge.FeatureDataType.INT,
                        measurement=ge.UnitlessMeasurement(),
                    )
                },
            ),
        ):
            return ge.ProcessingGraph(ge.ProcessingGraphId(UUID("00000000-0000-0000-0000-000000000000")))

    def test_streaming_processing_graph(self):
        processing_graph = self.create_processing_graph()

        query_rect = ge.QueryRectangle(
            spatial_bounds=ge.BoundingBox2D(-180.0, -90.0, 180.0, 90.0),
            time_interval=ge.TimeInterval(datetime(2014, 4, 1, 0, 0, 0), datetime(2014, 6, 1, 0, 0, 0)),
        )

        with unittest.mock.patch("websockets.asyncio.client.connect", return_value=MockWebsocket()):

            async def inner1():
                chunks = []

                async for chunk in processing_graph.vector_stream(query_rect):
                    chunks.append(chunk)

                assert len(chunks) == 4

            asyncio.run(inner1())

        with unittest.mock.patch("websockets.asyncio.client.connect", return_value=MockWebsocket()):

            async def inner2():
                data_frame = await processing_graph.vector_stream_into_geopandas(query_rect)

                # 1x geo + 2x time + 1x data
                assert data_frame.shape == (8, 4)

                (geos, _times, datas) = read_data()

                assert data_frame["geometry"].equals(gpd.GeoSeries.from_wkt(geos))

                # TODO: when we can parse very early and very late times,
                # this should be possible to check against `_times`
                assert pd.notna(data_frame["time_start"]).all()
                assert pd.notna(data_frame["time_end"]).all()

                assert str(data_frame["time_start"][0]) == "-262144-01-01 00:00:00+00:00"
                assert str(data_frame["time_end"][0]) == "262143-12-31 23:59:59.999000+00:00"

                assert np.array_equal(data_frame["data"].tolist(), datas)

            asyncio.run(inner2())

    def query(self, chunk: bytes) -> gpd.GeoDataFrame:
        """Query a processing graph that returns a single chunk"""
        processing_graph = self.create_processing_graph()
        query_rect = ge.QueryRectangle(
            spatial_bounds=ge.BoundingBox2D(-180.0, -90.0, 180.0, 90.0),
            time_interval=ge.TimeInterval(datetime(2014, 4, 1, 0, 0, 0), datetime(2014, 6, 1, 0, 0, 0)),
        )

        with unittest.mock.patch("websockets.asyncio.client.connect", return_value=MockWebsocket([chunk])):
            return asyncio.run(processing_graph.vector_stream_into_geopandas(query_rect))

    def test_geometry_types(self):
        geometries = {
            "multipoint": "MULTIPOINT (1 2, 3 4)",
            "multilinestring": "MULTILINESTRING ((0 0, 1 1), (2 2, 3 3, 4 5))",
            "multipolygon": (
                "MULTIPOLYGON (((0 0, 9 0, 9 9, 0 0), (2 1, 3 1, 3 2, 2 1)), ((20 20, 21 20, 21 21, 20 20)))"
            ),
        }

        for geo_type, wkt in geometries.items():
            with self.subTest(geo_type):
                data_frame = self.query(arrow_bytes([wkt], [[0, 1000]], [42], geo_type))

                assert data_frame.geometry.name == "geometry"
                assert data_frame.crs == "EPSG:4326"
                assert data_frame.geometry.geom_equals(gpd.GeoSeries.from_wkt([wkt], crs="EPSG:4326")).all()
                assert data_frame["time_start"].tolist() == [pd.Timestamp(0, tz="UTC")]
                assert data_frame["time_end"].tolist() == [pd.Timestamp(1, unit="s", tz="UTC")]
                assert data_frame["data"].tolist() == [42]

    def test_empty_result(self):
        for geo_type in EMPTY_GEOMETRY_TYPES:
            with self.subTest(geo_type):
                data_frame = self.query(arrow_bytes([], [], [], geo_type))

                filled = self.query(arrow_bytes(["MULTIPOINT (1 2)"], [[0, 1000]], [42]))

                assert len(data_frame) == 0
                assert data_frame.crs == "EPSG:4326"
                assert data_frame.geometry.name == "geometry"
                assert data_frame.dtypes.to_dict() == filled.dtypes.to_dict()
                assert data_frame.columns.tolist() == filled.columns.tolist()

    def test_date_time_attributes(self):
        # the years of the second and third value are outside of the range of Python's `datetime`
        values = [1_700_000_000_123, -377_705_116_800_000, 8_210_266_876_799_999, None]

        chunk = arrow_bytes(["MULTIPOINT (1 2)"] * 4, [[0, 1000]] * 4, values, data_type=pa.timestamp("ms", "+00:00"))
        data = self.query(chunk)["data"]

        assert str(data.dtype) == "datetime64[ms, UTC]"
        assert data[0] == pd.Timestamp("2023-11-14T22:13:20.123Z")
        assert data.dt.year.tolist()[1:3] == [-9999, 262_142]
        assert pd.isna(data[3])

    def test_attribute_named_geometry(self):
        for wkts in ([], ["MULTIPOINT (1 2)"]):
            with self.subTest(wkts):
                count = len(wkts)
                chunk = arrow_bytes(wkts, [[0, 1000]] * count, [42] * count, data_name="geometry")
                data_frame = self.query(chunk)

                assert data_frame.columns.tolist() == ["geometry", "time_start", "time_end"]
                assert data_frame.geometry.geom_equals(gpd.GeoSeries.from_wkt(wkts, crs="EPSG:4326")).all()

    def test_registered_extension_type(self):
        """Packages like `geoarrow-pyarrow` register the types, which moves the metadata from the field to its type"""

        class MultiPointType(pa.ExtensionType):
            """A minimal GeoArrow type"""

            def __init__(self, storage_type: pa.DataType, metadata: bytes):
                self._metadata = metadata
                super().__init__(storage_type, "geoarrow.multipoint")

            def __arrow_ext_serialize__(self) -> bytes:
                return self._metadata

            @classmethod
            def __arrow_ext_deserialize__(cls, storage_type: pa.DataType, serialized: bytes) -> "MultiPointType":
                return cls(storage_type, serialized)

        chunks = {0: arrow_bytes([], [], []), 1: arrow_bytes(["MULTIPOINT (1 2)"], [[0, 1000]], [42])}

        pa.register_extension_type(MultiPointType(EMPTY_GEOMETRY_TYPES["multipoint"], b"{}"))
        self.addCleanup(pa.unregister_extension_type, "geoarrow.multipoint")

        for count, chunk in chunks.items():
            with self.subTest(count):
                data_frame = self.query(chunk)

                assert len(data_frame) == count
                assert data_frame.crs == "EPSG:4326"
