#!/usr/bin/env python3
"""
Recreates the Sentinel-2 datasets used by the KappaMask cloud-mask notebooks.

By default this is the ``sentinel-2-l2a`` collection (11 BOA bands plus the
10 m AOT and WVP layers, ``l2a_unet``, the TCI and the scene classification SCL);
pass ``--collection sentinel-2-l1c`` for the L1C collection (13 spectral bands, ``l1c_unet``).

Reads the local STAC catalog in ``stac_catalog/`` and builds the datasets with
the geoengine Python API, using the same rules as ``stac-import``:

- one dataset per (EPSG, data type, ground sample distance) combination:
  ``sentinel-2-{l1c|l2a}_EPSG{epsg}_{U8|U16}_{gsd}``
- band names come from the asset ``title`` and ``bands`` fields
  (``{title} [{band}]`` for multi-band assets), sorted alphabetically
- one tile per asset band: full-day time validity starting at the item's
  capture date, z-index from the item's ``updated`` timestamp, GDAL file
  parameters from ``proj:transform`` / ``proj:shape`` / ``href``
- datasets are external; GDAL streams the files from the public
  ``sentinel-s2-{l1c|l2a}`` S3 bucket (https URLs, no credentials needed)

The script is idempotent: existing datasets are skipped unless ``--force`` is
given (delete and recreate). Datasets are shared with the ``user`` and
``anonymous`` roles (read), so the notebooks can run without an admin session.
"""

import argparse
import datetime as dt
import json
from pathlib import Path
from typing import Any

import geoengine as ge
from geoengine import (
    ANONYMOUS_USER_ROLE_ID,
    REGISTERED_USER_ROLE_ID,
    MultiBandGdalFileSpec,
    RasterBandDescriptor,
    RasterDataType,
    SpatialPartition2D,
    TimeInterval,
    UnitlessMeasurement,
    add_multiband_gdal_source,
    dataset_info_by_name,
    delete_dataset,
)
from geoengine.permissions import Permission
from geoengine.types import GeoTransform

COLLECTIONS = ("sentinel-2-l1c", "sentinel-2-l2a")

STAC_TO_GEOENGINE_DATA_TYPE = {
    "uint8": "U8",
    "uint16": "U16",
    "uint32": "U32",
    "int8": "I8",
    "int16": "I16",
    "int32": "I32",
    "float32": "F32",
    "float64": "F64",
}

DESCRIPTIONS = {
    "sentinel-2-l1c_EPSG32634_U16_10": (
        "Sentinel-2 L1C 100 km tiles 34VEN (2022-06-24) and 34WFT (2022-06-27) with the native "
        "10 m bands B02/B03/B04/B08 (reflectance x10000, UInt16). Files are read directly from "
        "the public AWS S3 bucket sentinel-s2-l1c via GDAL /vsicurl."
    ),
    "sentinel-2-l1c_EPSG32634_U16_20": (
        "Sentinel-2 L1C 100 km tiles 34VEN (2022-06-24) and 34WFT (2022-06-27) with the native "
        "20 m bands B05/B06/B07/B8A/B11/B12 (reflectance x10000, UInt16). Files are read directly "
        "from the public AWS S3 bucket sentinel-s2-l1c via GDAL /vsicurl."
    ),
    "sentinel-2-l1c_EPSG32634_U16_60": (
        "Sentinel-2 L1C 100 km tiles 34VEN (2022-06-24) and 34WFT (2022-06-27) with the native "
        "60 m bands B01/B09/B10 (reflectance x10000, UInt16). Files are read directly from the "
        "public AWS S3 bucket sentinel-s2-l1c via GDAL /vsicurl."
    ),
    "sentinel-2-l1c_EPSG32634_U8_10": (
        "Sentinel-2 L1C 100 km tiles 34VEN (2022-06-24) and 34WFT (2022-06-27) with the native "
        "8-bit true-color composite TCI (bands B04/B03/B02). Files are read directly from the "
        "public AWS S3 bucket sentinel-s2-l1c via GDAL /vsicurl."
    ),
    "sentinel-2-l2a_EPSG32634_U16_10": (
        "Sentinel-2 L2A 100 km tiles 34VEN (2022-06-24) and 34WFT (2022-06-27) with the native "
        "10 m bands: AOT and WVP (atmospheric layers, no offset) and B02/B03/B04/B08 (surface "
        "reflectance, UInt16 DN with 1000 offset, x1e-4). Files are read directly from the public "
        "AWS S3 bucket sentinel-s2-l2a (R10m subfolder) via GDAL /vsicurl."
    ),
    "sentinel-2-l2a_EPSG32634_U16_20": (
        "Sentinel-2 L2A 100 km tiles 34VEN (2022-06-24) and 34WFT (2022-06-27) with the native "
        "20 m bands B05/B06/B8A/B11/B12 (surface reflectance, UInt16 DN with 1000 offset, x1e-4). "
        "Files are read directly from the public AWS S3 bucket sentinel-s2-l2a (R20m subfolder) "
        "via GDAL /vsicurl."
    ),
    "sentinel-2-l2a_EPSG32634_U16_60": (
        "Sentinel-2 L2A 100 km tiles 34VEN (2022-06-24) and 34WFT (2022-06-27) with the native "
        "60 m bands B01/B09 (surface reflectance, UInt16 DN with 1000 offset, x1e-4). Files are "
        "read directly from the public AWS S3 bucket sentinel-s2-l2a (R60m subfolder) via GDAL /vsicurl."
    ),
    "sentinel-2-l2a_EPSG32634_U8_10": (
        "Sentinel-2 L2A 100 km tiles 34VEN (2022-06-24) and 34WFT (2022-06-27) with the native "
        "8-bit true-color composite TCI (bands B04/B03/B02). Files are read directly from the "
        "public AWS S3 bucket sentinel-s2-l2a (R10m subfolder) via GDAL /vsicurl."
    ),
    "sentinel-2-l2a_EPSG32634_U8_20": (
        "Sentinel-2 L2A 100 km tiles 34VEN (2022-06-24) and 34WFT (2022-06-27) with the 20 m scene "
        "classification SCL (classes 0-11). Files are read directly from the public AWS S3 bucket "
        "sentinel-s2-l2a (R20m subfolder) via GDAL /vsicurl."
    ),
}

DISPLAY_NAMES = {
    "sentinel-2-l1c_EPSG32634_U16_10": "Sentinel-2 L1C 10 m (100 km tiles, EPSG:32634)",
    "sentinel-2-l1c_EPSG32634_U16_20": "Sentinel-2 L1C 20 m (100 km tiles, EPSG:32634)",
    "sentinel-2-l1c_EPSG32634_U16_60": "Sentinel-2 L1C 60 m (100 km tiles, EPSG:32634)",
    "sentinel-2-l1c_EPSG32634_U8_10": "Sentinel-2 L1C TCI (100 km tiles, EPSG:32634)",
    "sentinel-2-l2a_EPSG32634_U16_10": "Sentinel-2 L2A 10 m (AOT/WVP/B02/B03/B04/B08, 100 km tiles, EPSG:32634)",
    "sentinel-2-l2a_EPSG32634_U16_20": "Sentinel-2 L2A 20 m (B05/B06/B8A/B11/B12, 100 km tiles, EPSG:32634)",
    "sentinel-2-l2a_EPSG32634_U16_60": "Sentinel-2 L2A 60 m (B01/B09, 100 km tiles, EPSG:32634)",
    "sentinel-2-l2a_EPSG32634_U8_10": "Sentinel-2 L2A TCI (100 km tiles, EPSG:32634)",
    "sentinel-2-l2a_EPSG32634_U8_20": "Sentinel-2 L2A SCL (100 km tiles, EPSG:32634)",
}


def parse_rfc3339(value: str) -> dt.datetime:
    """Parse an RFC 3339 timestamp (e.g. ``2022-06-24T10:00:41Z``)."""
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def gdal_config_options_for(href: str) -> list[tuple[str, str]] | None:
    """GDAL config options for a file path.

    https:// links to public S3 buckets need no options; s3:// links need
    endpoint and credentials (taken from the S3_ENDPOINT, S3_ACCESS_KEY and
    S3_SECRET_KEY environment variables).
    """
    import os

    if not href.startswith("s3://"):
        return None

    env_vars = {
        "S3_ENDPOINT": os.environ.get("S3_ENDPOINT"),
        "S3_ACCESS_KEY": os.environ.get("S3_ACCESS_KEY"),
        "S3_SECRET_KEY": os.environ.get("S3_SECRET_KEY"),
    }
    missing = [name for name, value in env_vars.items() if value is None]
    if missing:
        raise RuntimeError(f"Missing environment variables for s3:// file '{href}': {', '.join(missing)}")
    env = {name: value for name, value in env_vars.items() if value is not None}

    return [
        ("AWS_S3_ENDPOINT", env["S3_ENDPOINT"]),
        ("AWS_ACCESS_KEY_ID", env["S3_ACCESS_KEY"]),
        ("AWS_SECRET_ACCESS_KEY", env["S3_SECRET_KEY"]),
        ("AWS_VIRTUAL_HOSTING", "FALSE"),
    ]


def band_names_of_asset(asset: dict[str, Any]) -> list[str]:
    """Band names of a STAC asset, following the stac-import naming rules."""
    title = asset["title"]
    bands = asset.get("bands") or []
    if len(bands) == 0:
        return [title]
    if len(bands) == 1:
        return [title]
    return [f"{title} [{band['name']}]" for band in bands]


def file_spec_of_asset_band(
    href: str,
    band_index: int,
    channel: int,
    asset: dict[str, Any],
    time_start: dt.datetime,
    z_index: int,
) -> MultiBandGdalFileSpec:
    """Build the tile (file) spec for one band of one STAC asset."""
    transform = asset["proj:transform"]
    shape = asset["proj:shape"]
    # GDAL order: [xres, 0, origin_x, 0, yres, origin_y]
    x_res, _x_off, origin_x, _y_off, y_res, origin_y = (float(value) for value in transform)
    height, width = int(shape[0]), int(shape[1])
    spatial_partition = SpatialPartition2D(
        xmin=origin_x,
        ymin=origin_y - height * abs(y_res),
        xmax=origin_x + width * x_res,
        ymax=origin_y,
    )
    return MultiBandGdalFileSpec(
        file_path=href,
        time=TimeInterval(start=time_start, end=time_start + dt.timedelta(days=1)),
        spatial_partition=spatial_partition,
        band=band_index,
        channel=channel,
        width=width,
        height=height,
        geo_transform=GeoTransform(x_min=origin_x, y_max=origin_y, x_pixel_size=x_res, y_pixel_size=y_res),
        z_index=z_index,
        gdal_config_options=gdal_config_options_for(href),
    )


def collect_datasets(catalog_dir: Path) -> dict[str, dict[str, Any]]:
    """Group the catalog items into dataset specifications.

    Returns a mapping of dataset name to a dict with ``spatial_reference``,
    ``data_type``, ``bands`` (sorted, as `RasterBandDescriptor`) and ``files``
    (as `MultiBandGdalFileSpec` with the band indices resolved).
    """
    collection = json.loads((catalog_dir / "collection.json").read_text())
    items = json.loads((catalog_dir / "items.json").read_text())

    datasets: dict[str, dict[str, Any]] = {}

    for item in items["features"]:
        properties = item["properties"]
        time_start = dt.datetime.combine(
            parse_rfc3339(properties["datetime"]).date(),
            dt.time.min,
            tzinfo=dt.UTC,
        )
        z_index = int(parse_rfc3339(properties["updated"]).timestamp() * 1000)
        item_epsg = (properties.get("proj:code") or "").upper()

        for asset in item["assets"].values():
            epsg = (asset.get("proj:code") or item_epsg or "").upper()
            epsg_code = epsg.replace("EPSG:", "")
            data_type = STAC_TO_GEOENGINE_DATA_TYPE[asset["data_type"]]
            dataset_name = f"{collection['id']}_EPSG{epsg_code}_{data_type}_{int(asset['gsd'])}"
            dataset = datasets.setdefault(
                dataset_name,
                {
                    "spatial_reference": f"EPSG:{epsg_code}",
                    "data_type": RasterDataType.from_string(data_type),
                    "band_names": set(),
                    "file_entries": [],
                },
            )
            for channel, band_name in enumerate(band_names_of_asset(asset), start=1):
                dataset["band_names"].add(band_name)
                dataset["file_entries"].append((band_name, channel, asset, time_start, z_index))

    for dataset in datasets.values():
        sorted_names = sorted(dataset["band_names"])
        band_to_index = {band_name: index for index, band_name in enumerate(sorted_names)}
        dataset["bands"] = [
            RasterBandDescriptor(name=band_name, measurement=UnitlessMeasurement()) for band_name in sorted_names
        ]
        dataset["files"] = [
            file_spec_of_asset_band(
                href=asset["href"],
                band_index=band_to_index[band_name],
                channel=channel,
                asset=asset,
                time_start=time_start,
                z_index=z_index,
            )
            for band_name, channel, asset, time_start, z_index in dataset["file_entries"]
        ]
        del dataset["band_names"]
        del dataset["file_entries"]

    return datasets


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--server", default="http://localhost:3030/api", help="Geo Engine server URL (default: %(default)s)"
    )
    parser.add_argument("--admin-user", default="admin@localhost", help="admin user name (default: %(default)s)")
    parser.add_argument("--admin-password", default="adminadmin", help="admin password (default: hidden)")
    parser.add_argument(
        "--force",
        action="store_true",
        help="delete and recreate datasets that already exist (default: skip existing datasets)",
    )
    parser.add_argument(
        "--collection",
        default="sentinel-2-l2a",
        choices=COLLECTIONS,
        help="STAC collection under stac_catalog/ to import (default: %(default)s)",
    )
    args = parser.parse_args()

    ge.initialize(args.server, credentials=(args.admin_user, args.admin_password))

    catalog_dir = Path(__file__).parent / "stac_catalog" / "v1" / "collections" / args.collection
    datasets = collect_datasets(catalog_dir)
    if not datasets:
        print(f"No datasets found in {catalog_dir}")
        return 1

    for dataset_name in sorted(datasets):
        dataset = datasets[dataset_name]
        exists = dataset_info_by_name(dataset_name) is not None

        if exists and not args.force:
            print(f"- {dataset_name}: already exists, skipping (use --force to recreate)")
            continue

        if exists:
            print(f"- {dataset_name}: deleting existing dataset")
            delete_dataset(ge.DatasetName(dataset_name))

        band_names = ", ".join(band.name for band in dataset["bands"])
        print(f"- {dataset_name}: creating ({len(dataset['files'])} tiles, bands: {band_names})")
        add_multiband_gdal_source(
            name=dataset_name,
            bands=dataset["bands"],
            data_type=dataset["data_type"],
            spatial_reference=dataset["spatial_reference"],
            files=dataset["files"],
            display_name=DISPLAY_NAMES.get(dataset_name),
            description=DESCRIPTIONS.get(dataset_name, ""),
            share_with=[REGISTERED_USER_ROLE_ID, ANONYMOUS_USER_ROLE_ID],
            permission=Permission.READ,
        )

    print("Done. Datasets are readable by the 'user' and 'anonymous' roles.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
