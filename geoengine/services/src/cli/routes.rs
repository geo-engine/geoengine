#![allow(clippy::print_stdout)] // okay in CLI

use crate::api::apidoc::{ApiSpecs, api_specs};
use clap::Parser;
use geoengine_operators::util::spawn_blocking;
use utoipa::openapi::OpenApi;

/// Outputs an overview of all API routes
#[derive(Debug, Parser)]
pub struct RoutesOverview;

/// Outputs one line per API route to `STDOUT`: method, path and operation, aligned in columns.
///
/// No field contains spaces, so the columns can be split at whitespace.
pub async fn output_routes_overview(_params: RoutesOverview) -> Result<(), anyhow::Error> {
    let overview = spawn_blocking(|| routes_overview(&api_specs())).await?;
    print!("{overview}");
    Ok(())
}

/// One route of the API, as documented in its OpenAPI spec.
#[derive(Debug, PartialEq)]
struct Route<'a> {
    method: &'static str,
    path: &'a str,
    operation: &'a str,
}

const HEADER: Route<'static> = Route {
    method: "method",
    path: "path",
    operation: "operation",
};

/// The routes of the main API and of EBV, sorted by path.
fn routes_overview(ApiSpecs { openapi, ebv }: &ApiSpecs) -> String {
    let mut routes = routes_of(openapi).chain(routes_of(ebv)).collect::<Vec<_>>();
    // stable, so the methods of a path keep their order
    routes.sort_by_key(|route| route.path);
    format_routes(&routes)
}

fn routes_of(spec: &OpenApi) -> impl Iterator<Item = Route<'_>> {
    spec.paths.paths.iter().flat_map(|(path, item)| {
        [
            ("GET", &item.get),
            ("PUT", &item.put),
            ("POST", &item.post),
            ("DELETE", &item.delete),
            ("OPTIONS", &item.options),
            ("HEAD", &item.head),
            ("PATCH", &item.patch),
            ("TRACE", &item.trace),
        ]
        .into_iter()
        .filter_map(move |(method, operation)| {
            operation.as_ref().map(|operation| Route {
                method,
                path,
                operation: operation.operation_id.as_deref().unwrap_or("-"),
            })
        })
    })
}

/// Pads the method to 8 characters and the path to the longest path plus 2, so the columns align.
fn format_routes(routes: &[Route]) -> String {
    let path_width = routes
        .iter()
        .chain([&HEADER])
        .map(|route| route.path.len())
        .max()
        .unwrap_or_default()
        + 2;

    [&HEADER]
        .into_iter()
        .chain(routes)
        .map(
            |Route {
                 method,
                 path,
                 operation,
             }| format!("{method:<8}{path:<path_width$}{operation}\n"),
        )
        .collect::<Vec<_>>()
        .concat()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::test_util::{cargo_bin_str, workspace_dir};
    use std::process::{Command, Stdio};

    #[test]
    fn it_aligns_the_columns() {
        let routes = [
            Route {
                method: "GET",
                path: "/a",
                operation: "get_a",
            },
            Route {
                method: "DELETE",
                path: "/a/{id}/long",
                operation: "delete_a",
            },
        ];

        assert_eq!(
            format_routes(&routes),
            "\
method  path          operation
GET     /a            get_a
DELETE  /a/{id}/long  delete_a
"
        );
    }

    #[test]
    fn it_lists_the_routes_of_the_api_and_of_ebv() {
        let overview = routes_overview(&api_specs());

        let rows = overview
            .lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>())
            .collect::<Vec<_>>();

        assert_eq!(rows[0], ["method", "path", "operation"]);
        assert!(rows.iter().all(|row| row.len() == 3), "{overview}");
        assert!(rows.contains(&vec!["GET", "/dataset/volumes", "list_volumes_handler"]));
        assert!(rows.contains(&vec!["PUT", "/ebv/overviews/all", "create_overviews"]));

        let paths = rows[1..].iter().map(|row| row[1]).collect::<Vec<_>>();
        assert!(paths.is_sorted(), "{overview}");
        assert!(overview.lines().all(|line| line.trim_end() == line));
    }

    #[test]
    fn it_outputs_the_routes() {
        let cli_result = Command::new(cargo_bin_str("geoengine-cli"))
            .arg("routes")
            .current_dir(workspace_dir())
            .stdout(Stdio::piped())
            .output()
            .unwrap();

        assert!(
            cli_result.status.success(),
            "failed to run CLI: {cli_result:?}",
        );

        let overview = String::from_utf8(cli_result.stdout).unwrap();
        let header = overview.lines().next().unwrap_or_default();
        assert_eq!(
            header.split_whitespace().collect::<Vec<_>>(),
            ["method", "path", "operation"]
        );
        assert!(overview.lines().count() > 100, "{overview}");
    }
}
