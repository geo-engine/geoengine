# Geo Engine – Backend

This directory contains the Geo Engine backend service:
a Rust-based API server that implements the project's geospatial data APIs, data management, and core processing logic.

## Quick Overview

- Language: Rust
- Build tool: `cargo` (part of the Rust toolchain)
- Purpose: serve geospatial APIs, data processing, and storage integration

## Requirements

- Install Rust (stable toolchain) and `cargo` — see <https://rustup.rs/>
- GDAL (>= 3.8.4) and its development headers (`libgdal-dev` on Debian/Ubuntu)
- Proj (>= 9.4) and its development headers (`libproj-dev` on Debian/Ubuntu)
- A PostgreSQL database (if using the PostGIS extension for geospatial storage)

You may want to use our [Development Container](https://quay.io/repository/geoengine/devcontainer) for a pre-configured environment with all dependencies.

## Build & Run (local)

`just backend run` — builds and runs the backend server with development configuration.
See `just backend build` for just building without running.

Create `Settings.toml` or environment variables (database connection, bind address, API keys) as required by your environment.
Cf. [Settings-default.toml](Settings-default.toml) for all available configuration options.
To read another file instead of `Settings.toml`, set `GEOENGINE_SETTINGS_FILE` to its path, absolute or relative to the working directory.

### Auth delegation

With auth delegation, signed-in OIDC users access external data with their own credentials instead of the provider's account.
Configure TED once in `Settings.toml` and list the approved STAC origin and S3 endpoint pairs. Delegation uses the existing `[oidc].issuer` and checks that the session was issued by it.

```toml
[[auth_delegation.stac.destinations]]
stac_origin = "https://catalog.example"
s3_endpoint = "https://storage.example"
s3_buckets = ["eodata"]

[auth_delegation.ted]
credentials_url = "https://ted.example/api/v1/credentials"
requested_grant_duration_seconds = 3600
grant_renewal_margin_seconds = 300
```

Geo Engine automatically delegates access for signed-in OIDC users when both of the provider's existing URLs match the same approved pair. Add a destination entry for each pair and list the buckets that may use delegated credentials. Providers outside the list and anonymous sessions continue to use their configured STAC authentication and S3 credentials. For a provider that matches a pair, upstream reads of users with a local login or a login from another issuer fail, so that they do not use the provider's account. The optional deployment-wide `[auth_delegation.ted].roles` list scopes TED grants.

Signed-in and anonymous callers who pass Geo Engine’s access checks can share completed raster results according to the existing cache settings. S3 reads for an approved destination use the shared GDAL pool. Identical concurrent GDAL reads and successful file headers and blocks are shared per upstream account: a signed-in user’s across their sessions and renewed credentials, and anonymous callers’ among them. So one account’s S3 rate limit neither delays nor notifies other accounts. Identical concurrent reads use the first caller’s credentials; if such a read fails, callers with other credentials of the account read once more with their own. Completed STAC searches and aggregations are shared by all users of a provider, also under delegation: the first caller's search uses their STAC quota, and later callers reuse its result. Concurrent identical searches are deduplicated per upstream account in the same way as S3 reads, so one account's STAC rate limit or rejected token neither delays nor fails other accounts. Empty searches and aggregations of a delegated provider are not kept, so that one account's empty answer hides no items from others, and users whose upstream reads fail read no cached searches either. Cacheable HTTP responses retain Geo Engine’s private cache policy.

Sessions are not tied to an issuer, so after changing `[oidc].issuer`, clear the existing sessions and let users sign in again. Before enabling a destination in production, verify the login client's bearer audiences and TED entitlement (`eodata-access-ted`) in staging. Deployments that require S3 endpoint confinement can restrict worker egress. GDAL handles redirects through its direct S3 client. Geo Engine requests a grant lifetime of `requested_grant_duration_seconds` (one hour by default), uses the expiration that TED returns, and renews grants with less than `grant_renewal_margin_seconds` remaining (five minutes by default) when preparing source loading information or probing a file. The margin must be less than `requested_grant_duration_seconds`, and TED grants with less validity than the margin are rejected. A single source query that takes longer than the margin can outlast the grant selected for it.

## Tests & Formatting

- Format code: `just backend fmt`
- Run Clippy lints: `just backend lint`
- Run unit and integration tests: `just backend test`

## API Specification

The OpenAPI specification for the public API is available at the repository
root: [openapi.json](../openapi.json).

## Development Notes

- Use `RUST_LOG` to control runtime logging verbosity (e.g. `RUST_LOG=debug`).
- Many common development tasks are exposed via the top-level `justfile`.

## Updating Rust and Dependencies

To update Rust to the latest stable version, do the following steps, accompanied by helper commands:

1. Update Rust toolchain:

```bash
just backend update-step1-rust
```

Then go and run:

```bash
just backend lint-clippy --fix
```

Fix any issues that arise from the update.
Then, run:

```bash
just backend lint-rustfmt --write
```

Run tests and fix any issues that arise from the update:

```bash
just backend test
```

Commit the changes.

1. Update dependencies:

First, run:

```bash
just backend update-step2-minor-dependencies
```

Then go and run:

```bash
just backend lint-clippy
```

Fix any issues that arise from the updates.

Then, see if major versions need to be updated.
Manually update the `Cargo.toml` files to the latest versions of dependencies.
Then, run clippy again and fix any issues.

Run tests and fix any issues that arise from the update:

```bash
just backend test
```

Commit the changes.

1. Aftermath:

First, run:

```bash
just backend update-step3-aftermath
```

Then go and run:

```bash
just backend lint
```

Fix any issues that arise from the updates.

Commit the changes.

## Troubleshooting

### Lints

#### Rust Code

Please run Clippy with
`cargo clippy --all-targets --all-features`
before creating a pull request.

#### SQL Files

We use [SQLFluff](https://sqlfluff.com/) to lint our SQL files.

You can install it with `pip install sqlfluff`.

To lint all SQL files, run `sqlfluff lint`.
This will also be checked in our CI.

There is a [VSCode extension available](https://marketplace.visualstudio.com/items?itemName=dorzey.vscode-sqlfluff).
This helps to format the files.

### Testing

Please provide tests with all new features and run
`cargo test`
before creating a pull request.

Edit `Settings-test.toml` for environment-specific test parameters.

#### PostgreSQL

For running the PostgreSQL tests, you need to have it installed.
Furthermore, you need to create a default user `geoengine` with the password `geoengine`.

```bash
postgres psql --host=localhost --user=geoengine << EOF
\set AUTOCOMMIT on
CREATE USER geoengine WITH PASSWORD 'geoengine' CREATEDB;
CREATE DATABASE geoengine OWNER geoengine;
\c geoengine
CREATE EXTENSION postgis;
EOF
```

During development, you can use the following setting in your `Settings.toml` to clean the database on server startup:

```toml
[postgres]
clear_database_on_start = true
```

##### NFDI / GFBio

For running the NFDI/GFBio ABCD data providers (`GfbioAbcdDataProviderDefinition` and `GfbioCollectionsDataProviderDefinition`) during development, you need to integrate the test data like this:

```bash
# delete existing data
psql --host=localhost --user=geoengine --dbname=geoengine -c \
  "DROP SCHEMA IF EXISTS abcd CASCADE;"

# insert data
cat test_data/gfbio/init_test_data.sql test_data/gfbio/test_data.sql | \
  psql --host=localhost --user=geoengine --dbname=geoengine --single-transaction --file -
```

##### GBIF

For running the GBIF data provider (`GbifDataProviderDefinition`) during development, you need to integrate the test data like this:

```bash
# delete existing data
psql --host=localhost --user=geoengine --dbname=geoengine -c \
  "DROP SCHEMA IF EXISTS gbif CASCADE;"

# insert data
cat test_data/gbif/init_test_data.sql test_data/gbif/test_data.sql | \
  psql --host=localhost --user=geoengine --dbname=geoengine --single-transaction --file -
```

### OpenAPI spec

The file [`openapi.json`](../openapi.json) contains the OpenAPI specification for the Geo Engine API.
It is generated by using this CLI command:

```bash
cargo run --bin geoengine-cli -- openapi > openapi.json
```

Our CI checks if the OpenAPI spec is up to date.

### Benchmarks

For performance-critical features, we aim to provide benchmarks in the `benches` directory.
If you plan on optimizing a feature of Geo Engine, please confirm it this way.

- `datatypes/benches`: raster grid operations, projections and vector collections.
- `operators/benches`: `ci_operators` (raster vector join, tracked by the `cb.yml` CI workflow) and `no_data_tiles`.
- `services/benches`: `stac_grid` and `query_pipelines`.
  `query_pipelines` times WMS `GetMap` requests for typical processing graphs through the full app, so it covers code across all crates.
  It needs the Postgres from `Settings-default.toml` and must run from `geoengine/`:

  ```bash
  cargo bench --profile bench -p geoengine-services --bench query_pipelines
  ```

To compare build settings such as LTO or codegen units, save a criterion baseline with one build and compare the other against it.
The output hash that `query_pipelines` prints per case must be the same for both builds.

```bash
CARGO_PROFILE_BENCH_LTO=fat CARGO_PROFILE_BENCH_CODEGEN_UNITS=16 \
  cargo bench --profile bench -p geoengine-services --bench query_pipelines -- --save-baseline fat
cargo bench --profile bench -p geoengine-services --bench query_pipelines -- --baseline fat
```

The runs are sequential, so keep the machine idle: load changes between them show up as differences of a few percent.

### Runtime metrics

Build with `--features runtime-metrics` to log Tokio runtime metrics (worker busy ratio, global queue depth, …) every second at target `runtime_metrics`.
Poll counts, local queue depths and blocking pool metrics also need the `tokio_unstable` cfg.
`RUSTFLAGS` replaces the rustflags from `.cargo/config.toml`, so repeat them:

```bash
RUSTFLAGS="--cfg tokio_unstable -C link-arg=-fuse-ld=lld" cargo run --release --features runtime-metrics --bin geoengine-server
```

### Expression dependencies

We use the [`expression/deps-workspace`](expression/deps-workspace) crate to manage dependencies for compiling expressions at runtime.
This ensures that it is compatible with Geo Engine when linking against it.

It is important to keep the dependencies in sync with the Geo Engine dependencies.
You can verify this by running the `check-expression-deps` test of the [`geoengine-expression`] crate.

```bash
cargo test --package geoengine-expression --test check-expression-deps
```

To update the expression dependencies, you can use the [`update-expression-deps.rs`](.scripts/update-expression-deps.rs) script located in the [`.scripts`](.scripts) directory.
This script helps to keep the dependencies in sync and up to date.
Run it with:

```bash
chmod +x .scripts/update-expression-deps.rs

./.scripts/update-expression-deps.rs
```

### Running out of memory map areas

Problem: When running Geo Engine or its tests you encounter one of the following (or similar) errors:

- `Cannot allocate Memory (OS Error 12)`
- `Os { code: 11, kind: WouldBlock, message: "Resource temporarily unavailable" }`

Solution: Adjust the system's `max_map_count` parameter:

- Temporary configuration:
  - `sudo sysctl -w vm.max_map_count=262144`
- Permanent configuration:
  - Add the following line to /etc/sysctl.d/local.conf
    - `vm.max_map_count=262144`
  - Reload the system config:
    - `sudo sysctl --system`
