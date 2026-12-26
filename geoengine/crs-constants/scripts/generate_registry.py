#!/usr/bin/env python3
"""Regenerate the registry of one authority, e.g. `src/registry/epsg_registry.rs`, from PROJ's database.

The registry stores static metadata per CRS code of an authority (EPSG or ESRI) (type, area of use,
semi-major axis and axis order) so that the `crs-constants` crate has no runtime dependency on
a PROJ installation.

Data sources:
- `proj.db` (from a PROJ installation): codes, names, CRS type, ellipsoid
  semi-major axis, and the geographic area of use.
- The axis order is read from the PROJJSON of each CRS, with the same rules as
  `ProjJsonCrs` in `datatypes/src/spatial_reference/projjson.rs`.
- The unit of a geographic CRS is the one of its first axis, e.g., degree or grad.
- The projected area of use (native bounds) is computed by reprojecting a
  densified box along the area of use boundary via `pyproj`.

Usage:
    python3 scripts/generate_registry.py AUTHORITY [path-to-proj.db] [output.rs]

`AUTHORITY` is `EPSG` or `ESRI`; the output defaults to `src/registry/<authority>_registry.rs`.
CRSs without an area of use are left out, since the registry needs one per entry; the server
asks PROJ for them.

Use the `proj.db` of the PROJ that Geo Engine links, and run `pyproj` with it, e.g.,
`PROJ_DATA=/usr/share/proj python3 scripts/generate_registry.py ESRI`.
"""

from __future__ import annotations

import sqlite3
import sys

import numpy as np
import pyproj

AUTHORITIES = ("EPSG", "ESRI")
AUTHORITY = sys.argv[1] if len(sys.argv) > 1 else ""
if AUTHORITY not in AUTHORITIES:
    sys.exit(f"usage: {sys.argv[0]} {{{'|'.join(AUTHORITIES)}}} [path-to-proj.db] [output.rs]")
PROJ_DB = sys.argv[2] if len(sys.argv) > 2 else "/usr/share/proj/proj.db"
OUTPUT = sys.argv[3] if len(sys.argv) > 3 else f"src/registry/{AUTHORITY.lower()}_registry.rs"

DENSIFICATION_POINTS_PER_EDGE = 31


def load_crs(db: sqlite3.Connection, authority: str) -> list[dict]:
    """Fetch all active projected and geographic 2D CRS of `authority` with their ellipsoids."""
    rows: list[dict] = []

    # active projected CRS; some, e.g., ESRI:54009, are only a WKT text without a coordinate
    # system in the database, so their unit is read from `pyproj` in `main`
    projected = db.execute(
        """
        SELECT p.code, p.name, u.conv_factor, u.proj_short_name
        FROM projected_crs p
        LEFT JOIN coordinate_system cs
          ON cs.auth_name = p.coordinate_system_auth_name AND cs.code = p.coordinate_system_code
        LEFT JOIN axis a
          ON a.coordinate_system_auth_name = cs.auth_name AND a.coordinate_system_code = cs.code
          AND a.coordinate_system_order = 1
        LEFT JOIN unit_of_measure u
          ON u.auth_name = a.uom_auth_name AND u.code = a.uom_code
        WHERE p.auth_name = ? AND p.deprecated = 0
        """,
        (authority,),
    ).fetchall()
    for code, name, conv_factor, unit in projected:
        rows.append(
            {
                "code": int(code),
                "name": name,
                "crs_type": "Projected",
                "meters_per_unit": float(conv_factor) if conv_factor is not None else None,
                "unit": unit or "",
            }
        )

    # active geographic 2D CRS; meters per unit = equatorial arc of one unit of the first axis
    geodetic = db.execute(
        """
        SELECT g.code, g.name, e.semi_major_axis, u.conv_factor, au.conv_factor, au.name
        FROM geodetic_crs g
        JOIN geodetic_datum d
          ON d.auth_name = g.datum_auth_name AND d.code = g.datum_code
        JOIN ellipsoid e
          ON e.auth_name = d.ellipsoid_auth_name AND e.code = d.ellipsoid_code
        JOIN unit_of_measure u
          ON u.auth_name = e.uom_auth_name AND u.code = e.uom_code
        LEFT JOIN axis a
          ON a.coordinate_system_auth_name = g.coordinate_system_auth_name
         AND a.coordinate_system_code = g.coordinate_system_code
         AND a.coordinate_system_order = 1
        LEFT JOIN unit_of_measure au
          ON au.auth_name = a.uom_auth_name AND au.code = a.uom_code
        WHERE g.auth_name = ? AND g.type = 'geographic 2D' AND g.deprecated = 0
        """,
        (authority,),
    ).fetchall()
    # the semi-major axis is in the ellipsoid's unit, e.g. Clarke's foot for Clarke 1880, and the
    # angular unit is in radians; a CRS defined by WKT only has no axes here, see `angular_unit`
    for code, name, semi_major, conv_factor, radians_per_unit, unit_name in geodetic:
        rows.append(
            {
                "code": int(code),
                "name": name,
                "crs_type": "Geographic2d",
                "semi_major_m": float(semi_major) * float(conv_factor),
                "radians_per_unit": None if radians_per_unit is None else float(radians_per_unit),
                "meters_per_unit": None,
                "unit": None if unit_name is None else angular_unit_name(unit_name),
            }
        )

    rows.sort(key=lambda r: r["code"])
    return rows


def angular_unit_name(name: str) -> str:
    """The short name of an angular unit: `deg` for any degree, e.g. EPSG's "degree (supplier to
    define representation)", else its name, e.g. `grad`."""
    return "deg" if name.lower().startswith("degree") else name


def angular_unit(proj: pyproj.CRS) -> tuple[float, str]:
    """The radians per unit and the short name of the unit of the first axis of a geographic CRS."""
    axis = proj.axis_info[0]
    return (float(axis.unit_conversion_factor), angular_unit_name(axis.unit_name))


def linear_unit(proj: pyproj.CRS) -> tuple[float, str]:
    """The meters per unit and the short name of the unit of the first axis of a projected CRS."""
    axis = proj.axis_info[0]
    unit = "m" if axis.unit_name.lower() in ("metre", "meter") else axis.unit_name
    return (float(axis.unit_conversion_factor), unit)


def area_of_use(proj: pyproj.CRS) -> tuple[float, float, float, float] | None:
    """Return (west, south, east, north) of the CRS area of use in degrees, if defined."""
    aou = proj.area_of_use
    if aou is None:
        return None
    return (aou.west, aou.south, aou.east, aou.north)


def projected_bounds(
    authority: str, code: int, wgs84: tuple[float, float, float, float]
) -> tuple[float, float, float, float] | None:
    """Reproject a densified box along the area of use boundary into the CRS.

    Returns (min_x, min_y, max_x, max_y) in native CRS units.
    """
    west, south, east, north = wgs84
    edge = np.linspace(0.0, 1.0, DENSIFICATION_POINTS_PER_EDGE)

    lons = np.concatenate(
        [
            west + t * (east - west)
            for t in (edge, np.flip(edge))
        ]
        + [
            np.full(DENSIFICATION_POINTS_PER_EDGE, east),
            np.full(DENSIFICATION_POINTS_PER_EDGE, west),
        ]
    )
    lats = np.concatenate(
        [
            np.full(DENSIFICATION_POINTS_PER_EDGE, south),
            np.full(DENSIFICATION_POINTS_PER_EDGE, north),
        ]
        + [
            south + t * (north - south)
            for t in (edge, np.flip(edge))
        ]
    )

    try:
        transformer = pyproj.Transformer.from_crs(
            "EPSG:4326", f"{authority}:{code}", always_xy=True
        )
        xs, ys = transformer.transform(lons, lats, errcheck=True)
    except pyproj.exceptions.ProjError:
        return None

    if not np.all(np.isfinite(xs)) or not np.all(np.isfinite(ys)):
        return None

    return (float(xs.min()), float(ys.min()), float(xs.max()), float(ys.max()))


def in_greenwich_degrees(row: dict, proj: pyproj.CRS) -> bool:
    """Whether the coordinates of a geographic CRS are the WGS 84 degrees of its area of use.

    Not for other units, e.g. grad, and other prime meridians, e.g. Paris: their bounds must be
    projected.
    """
    return row["unit"] == "deg" and proj.prime_meridian.longitude == 0


def axis_order(proj: pyproj.CRS) -> str | None:
    """`EastNorth` or `NorthEast` if the first two axes of the horizontal CRS point that way.

    The same rules as `ProjJsonCrs::axis_order` of the server: the horizontal CRS is the first
    component of a compound CRS and the source of a bound CRS. `None` for other directions, e.g.
    south.
    """
    json = proj.to_json_dict()
    while True:
        if json.get("components"):
            json = json["components"][0]
        elif json.get("source_crs"):
            json = json["source_crs"]
        else:
            break
    axes = json.get("coordinate_system", {}).get("axis") or []
    directions = tuple(a.get("direction") for a in axes[:2])
    return {("east", "north"): "EastNorth", ("north", "east"): "NorthEast"}.get(directions)


def fmt_bounds(
    bounds: tuple[float, float, float, float] | None, decimals: int
) -> str:
    """Format as `[...]` (or `None`) with a fixed number of decimals."""
    if bounds is None:
        return "None"
    return "[" + ", ".join(f"{b:.{decimals}f}" for b in bounds) + "]"


def database_versions(db: sqlite3.Connection, authority: str) -> str:
    """The versions of PROJ and of the database of `authority` that `proj.db` was built from."""
    metadata = dict(db.execute("SELECT key, value FROM metadata").fetchall())
    return (
        f"PROJ {metadata['PROJ.VERSION']}, {authority} {metadata[f'{authority}.VERSION']} "
        f"({metadata[f'{authority}.DATE']})"
    )


def render(authority: str, versions: str, rows: list[dict]) -> str:
    lines = [
        f"// Generated by `scripts/generate_registry.py {authority}`, do not edit by hand.",
        f"// From the `proj.db` of {versions}.",
        "",
        "build_registry! {",
    ]
    for r in rows:
        sep = "|"
        lines.append(
            f'    {authority}_{r["code"]}{sep}{r["code"]}{sep}"{r["name"]}"{sep}'
            f'{r["crs_type"]}{sep}"{r["unit"]}"{sep}{r["meters_per_unit"]!r}{sep}'
            f'{fmt_bounds(r["wgs84"], 2)}{sep}'
            f'{"Some(" + fmt_bounds(r["native_bounds"], 3) + ")" if r["native_bounds"] is not None else "None"}{sep}'
            f'{"Some(" + r["axis_order"] + ")" if r["axis_order"] is not None else "None"}{sep}'
        )
    lines.append("}")
    return "\n".join(lines)


def main() -> None:
    db = sqlite3.connect(PROJ_DB)
    versions = database_versions(db, AUTHORITY)
    rows = load_crs(db, AUTHORITY)

    n_with_aou = 0
    n_with_projected = 0
    for r in rows:
        try:
            proj = pyproj.CRS.from_authority(AUTHORITY, r["code"])
        except pyproj.exceptions.ProjError:
            r["wgs84"] = None
            r["native_bounds"] = None
            r["axis_order"] = None
            continue

        if r["crs_type"] == "Geographic2d":
            if r["radians_per_unit"] is None:
                r["radians_per_unit"], r["unit"] = angular_unit(proj)
            r["meters_per_unit"] = r["semi_major_m"] * r["radians_per_unit"]
        elif r["meters_per_unit"] is None:
            r["meters_per_unit"], r["unit"] = linear_unit(proj)
        r["axis_order"] = axis_order(proj)
        r["wgs84"] = area_of_use(proj)
        if r["wgs84"] is not None:
            n_with_aou += 1
            if r["crs_type"] == "Projected" or not in_greenwich_degrees(r, proj):
                r["native_bounds"] = projected_bounds(AUTHORITY, r["code"], r["wgs84"])
                if r["native_bounds"] is not None:
                    n_with_projected += 1
            else:
                r["native_bounds"] = list(r["wgs84"])
        else:
            r["native_bounds"] = None

    # the registry needs an area of use per entry
    no_aou = sum(1 for r in rows if r["wgs84"] is None)
    rows = [r for r in rows if r["wgs84"] is not None]

    with open(OUTPUT, "w", encoding="utf-8") as f:
        f.write(render(AUTHORITY, versions, rows) + "\n")

    print(
        f"wrote {len(rows)} CRS to {OUTPUT} "
        f"({n_with_aou} with area of use, {n_with_projected} projected with native bounds, "
        f"{no_aou} without area of use left out)"
    )


if __name__ == "__main__":
    main()