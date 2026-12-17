#!/bin/python3

"""
Post-processing of generated code.
"""

import sys
from pathlib import Path
from collections.abc import Generator
from textwrap import dedent, indent
from util import FileModifier, modify_files

INDENT = "    "
HALF_INDENT = "  "

RUST_DIR = Path("rust")
APIS_DIR = Path("src/apis")
# the free-form query object `bindings` as one query parameter, see `exploded_query_object_rs`
BINDINGS_QUERY = '("bindings",'


def file_modifications() -> Generator[tuple[Path, FileModifier], None, None]:
    """Return a generator of file paths and their corresponding modification functions."""

    yield Path("Cargo.toml"), cargo_toml
    yield Path("src/models/default.rs"), default_rs
    yield Path("src/models/geospatial_data_data_type.rs"), data_type_rs
    yield Path("src/models/tile_set_data_type.rs"), data_type_rs
    # also has `param.*` bindings, see `exploded_query_object_rs`
    yield Path("src/apis/ogcwfs_api.rs"), ogcwfs_api_rs
    yield Path("src/models/spatial_partition2_d.rs"), spatial_partition2_d_rs
    # the query parameter `spatialBounds` of the vector stream
    yield Path("src/models/bounding_box2_d.rs"), bounding_box2_d_rs
    # all other APIs with `param.*` bindings of processing graph parameters
    for api in sorted((RUST_DIR / APIS_DIR).glob("*_api.rs")):
        if api.name == "ogcwfs_api.rs":
            continue
        if BINDINGS_QUERY in api.read_text(encoding="utf-8"):
            yield APIS_DIR / api.name, exploded_query_object_rs


def main():
    """Main function to perform file modifications."""
    modify_files(
        file_modifications(),
        RUST_DIR,
        RUST_DIR / "diffs",
    )
    check_no_unpatched_bindings()


def check_no_unpatched_bindings():
    """Fail if any API still serializes `bindings` as one JSON query parameter."""
    unpatched = [
        str(api)
        for api in sorted((RUST_DIR / APIS_DIR).glob("*.rs"))
        if BINDINGS_QUERY in api.read_text(encoding="utf-8")
    ]
    if unpatched:
        sys.exit(
            "The `bindings` query parameter is not exploded into `param.*` in: "
            + ", ".join(unpatched)
        )


def spatial_resolution_rs(file_contents: list[str]) -> Generator[str, None, None]:
    """Modify the spatial_resolution.rs file."""
    for line in file_contents:
        yield line

    yield dedent("""\
        impl std::fmt::Display for SpatialResolution {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{},{}", self.x, self.y)
            }
        }
        """)


def spatial_partition2_d_rs(file_contents: list[str]) -> Generator[str, None, None]:
    """Modify the SpatialPartition2D.rs file."""
    for line in file_contents:
        yield line

    yield dedent("""\
        impl std::fmt::Display for SpatialPartition2D {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(
                    f,
                    "{xmin},{ymin},{xmax},{ymax}",
                    xmin = self.upper_left_coordinate.x,
                    ymin = self.lower_right_coordinate.y,
                    xmax = self.lower_right_coordinate.x,
                    ymax = self.upper_left_coordinate.y
                )
            }
        }
        """)


def bounding_box2_d_rs(file_contents: list[str]) -> Generator[str, None, None]:
    """Modify the bounding_box2_d.rs file: format it as `minx,miny,maxx,maxy`."""
    for line in file_contents:
        yield line

    yield dedent("""\
        impl std::fmt::Display for BoundingBox2D {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(
                    f,
                    "{xmin},{ymin},{xmax},{ymax}",
                    xmin = self.lower_left_coordinate.x,
                    ymin = self.lower_left_coordinate.y,
                    xmax = self.upper_right_coordinate.x,
                    ymax = self.upper_right_coordinate.y
                )
            }
        }
        """)


def uploads_api_rs(file_contents: list[str]) -> Generator[str, None, None]:
    """Modify the uploads_api.rs file."""
    for line in file_contents:
        dedented_line = dedent(line)

        if dedented_line.startswith(
            'multipart_form = multipart_form.file("files[]", '
            "p_form_files_left_square_bracket_right_square_bracket.as_os_str()).await?;"
        ):
            line = indent(
                "for form_file in p_form_files_left_square_bracket_right_square_bracket {\n",
                INDENT,
            )
            line += indent(
                'multipart_form = multipart_form.file("files[]", form_file).await?;\n',
                2 * INDENT,
            )
            line += indent("}\n", INDENT)

        yield line


def exploded_query_object_rs(
    file_contents: list[str],
) -> Generator[str, None, None]:
    """
    Serialize the free-form query object `bindings` (`style: form`, `explode: true`) as one
    query parameter per entry, e.g. `param.threshold=5`, instead of one JSON parameter `bindings`.
    """
    for line in file_contents:
        dedented_line = dedent(line)

        if dedented_line.startswith(
            'req_builder = req_builder.query(&[("bindings", &serde_json::to_string(param_value)?)]);'
        ):
            line = line.replace(
                '&[("bindings", &serde_json::to_string(param_value)?)]', "param_value"
            )

        yield line


def ogcwms_api_rs(file_contents: list[str]) -> Generator[str, None, None]:
    """Modify the ogcwms_api.rs file."""
    for line in file_contents:
        dedented_line = dedent(line)

        if dedented_line.startswith(
            'let uri_str = format!("{}/wms/{processingGraph}?request=GetLegendGraphic"'
        ):
            line = indent(
                """\
                let uri_str = format!(
                    "{}/wms/{processingGraph}?request={request}&version={version}&service={service}&layer={layer}",
                    configuration.base_path,
                    processingGraph = crate::apis::urlencode(p_path_processing_graph),
                    version = p_path_version.to_string(),
                    service = p_path_service.to_string(),
                    request = p_path_request.to_string(),
                    layer = crate::apis::urlencode(p_path_layer)
                );
            """,
                INDENT,
            )
        elif dedented_line.startswith(
            'let uri_str = format!("{}/wms/{processingGraph}?request=GetCapabilities"'
        ):
            line = indent(
                """\
                let uri_str = format!(
                    "{}/wms/{processingGraph}?request={request}&service={service}&version={version}&format={format}",
                    configuration.base_path,
                    processingGraph = crate::apis::urlencode(p_path_processing_graph),
                    version = p_path_version.unwrap().to_string(),
                    service = p_path_service.to_string(),
                    request = p_path_request.to_string(),
                    format = p_path_format.unwrap().to_string()
                );
            """,
                INDENT,
            )

        yield line


def ogcwfs_api_rs(file_contents: list[str]) -> Generator[str, None, None]:
    """Modify the ogcwfs_api.rs file."""
    for line in exploded_query_object_rs(file_contents):
        dedented_line = dedent(line)

        if dedented_line.startswith("pub async fn wfs_handler"):
            position = line.find(") -> Result")
            line = (
                line[:position]
                + ", computation_id: Option<&mut String>"
                + line[position:]
            )
        elif dedented_line.startswith("let content_type = super::"):
            line += (
                "\n"
                + indent(
                    "set_computation_id_from_response(&resp, computation_id);",
                    INDENT,
                )
                + "\n"
            )

        yield line

    yield (
        dedent(
            """
        fn set_computation_id_from_response(resp: &reqwest::Response, computation_id: Option<&mut String>) {
            let Some(computation_id) = computation_id else {
                return;
            };

            let Some(computation_id_header) = resp.headers().get("x-computation-id") else {
                return;
            };

            let Ok(computation_id_str) = computation_id_header.to_str() else {
                return;
            };
            
            *computation_id = computation_id_str.to_string();
        }
        """,
        ).strip()
        + "\n"
    )


def cargo_toml(file_contents: list[str]) -> Generator[str, None, None]:
    """
    Allow the missing lints inheritance, since the client is a path dependency of the backend
    workspace without being a member of it.
    """
    yield from file_contents
    yield dedent(
        """
        [lints.cargo]
        missing_lints_inheritance = "allow"
        """
    )


def default_rs(file_contents: list[str]) -> Generator[str, None, None]:
    """Modify the default.rs file."""
    for line in file_contents:
        if line.startswith("impl Default for Type {"):
            line = "impl std::default::Default for Type {\n"

        yield line


def data_type_rs(
    file_contents: list[str],
) -> Generator[str, None, None]:
    """Modify the geospatial_data_data_type.rs and tile_set_data_type.rs files."""
    already_found_string = False
    for line in file_contents:
        dedented_line = dedent(line)

        if dedented_line.startswith("String(String),"):
            if already_found_string:
                continue  # don't yield again
            already_found_string = True

        yield line


if __name__ == "__main__":
    main()
