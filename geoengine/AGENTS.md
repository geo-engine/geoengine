# AGENTS.md: Backend (Rust)

Backend-specific guidance.
Repo-wide context (generated-code chain, PR rules) is in the root `AGENTS.md`.

Requires GDAL ≥ 3.8.4, PROJ ≥ 9.4 (dev headers), and PostgreSQL with PostGIS.
Run cargo commands from this directory.
The `just` recipes below are written for the repo root.
Inside this directory, drop the module prefix (`just test` instead of `just backend test`).

## Commands

- Build: `just backend build`.
  Run the server: `just backend run`.
  This also builds the `gdalsource-process` binary the server needs.
- Lint: `just backend lint` (rustfmt check + Cargo.toml format check + clippy + sqlfluff + cargo-deny).
  CI-strict clippy: `just backend lint-clippy --deny-warnings`.
  - Format: `just backend lint-rustfmt --write`.
  - Cargo.toml: `just backend lint-toml --write` (taplo, configured in `.taplo.toml`).
    Every dependency is one line, and dependency tables are sorted alphabetically.
  - SQL only: `just backend lint-sql`.
  - Dependencies: `just backend lint-deny [checks]` (cargo-deny, configured in `deny.toml`): security advisories, licenses, duplicate versions and sources.
    Allow a new license or git source only if it is compatible, and ignore an advisory only with a `reason`.
- Before committing: `just ci backend` runs the same install → lint → build → test sequence as CI.
- Tests: `just backend test [filter]`.
  Per crate: `just backend test-services <filter>`, `test-operators`, `test-datatypes`, `test-macros`, `test-raster-reader` (lib tests only), `test-error` (`error` with the compile-fail tests of the derive, plus the lib tests of `macros`).
  The raster reader's test in `src/gdal_corpus.rs` (filter `gdal_corpus`) compares it with GDAL on test files of GDAL's own tests (`raster-reader/test_data/gdal_autotest/`, with a list of what is expected of each file).
  Integration tests live in `server` and `operators`: `cargo test -p geoengine-server --test integration`.
  - Doctests: `just backend test-doc`.
  - Single test, e.g.: `cargo test -p geoengine-operators --lib -- processing::expression::tests::it_works --nocapture`
  - GDAL reads in tests run in the `gdalsource-process` binary.
    `cargo test` on the whole workspace builds it, because cargo builds a package's binaries for its integration tests; `operators/tests/integration/gdalsource_process.rs` fails if that stops.
    `test-operators` and `test-services` build it first; with `--lib` or only `-p geoengine-services`, run `cargo build --bin gdalsource-process` first, since a stale binary makes GDAL tests fail in misleading ways.
  - New integration tests go into `tests/integration/` as a module of its `main.rs`, not as a new file directly in `tests/`: each file there becomes its own test binary that links the whole library again.
    Only a test that needs a process of its own (process-wide env vars, global GDAL state that other tests in the binary use in-process) gets its own file.
- Expression deps sync check: `cargo test --package geoengine-expression --test check-expression-deps`
- After API-visible changes: `just backend generate-openapi-spec`, then `just api-clients build` (see root `AGENTS.md`).

Tests that touch the database need a local Postgres user/db `geoengine`/`geoengine` with PostGIS (see `README.md`).
Test config lives in `Settings-test.toml`, and each test gets its own temporary schema.
Test fixtures (rasters, vectors, provider and layer definitions, mocked HTTP responses) are in `test_data/` in this directory, not the repo-root `test-data/`.
Runtime config is `Settings-default.toml`, overridden by `Settings.toml` and `GEOENGINE__SECTION__KEY` env vars.
If you hit `OS Error 12` / `WouldBlock`, propose to the user to increase `vm.max_map_count`.

## Running a clean instance for manual testing

`just backend run` starts a server on `localhost:3030` (API under `/api`, initial user `admin@localhost`/`adminadmin`).
The server reads `Settings-default.toml` and `Settings.toml` from this directory; `GEOENGINE_SETTINGS_FILE=<file>` reads that file instead of `Settings.toml`.
`Settings-test.toml` is only used by `cargo test`.
To get a fresh instance in its own schema that does not touch the user's data, override the settings with env vars:

```bash
GEOENGINE__POSTGRES__SCHEMA=agent GEOENGINE__POSTGRES__CLEAR_DATABASE_ON_START=true just backend run
```

Every start drops and recreates the `agent` schema, so restart the server before each test run and do not rely on data from earlier runs.
The server refuses to start if `clear_database_on_start` is `true` for a schema that was created with `false`, so never point it at the user's schema.
If port 3030 is taken, also set `GEOENGINE__WEB__BIND_ADDRESS=127.0.0.1:3031` (the UI's `local` proxy expects 3030).

## Crate architecture

Core layering: `server` depends on `services`, which depends on `operators`, which depends on `datatypes`; lower crates never depend on higher ones.
`server` only holds the `geoengine-server` and `geoengine-cli` binaries, their integration tests and the build-info `build.rs`, so a new commit does not recompile `services`.
Supporting crates: `expression` (used by `operators` and `services`), `macros` (used by `services` and `error`), `crs-constants` (used by `datatypes` and `raster-reader`), `raster-reader` (used by `operators`) and `error` (used by `datatypes`, `expression`, `operators`, `services` and `server`).

- **`datatypes`**: primitives (time intervals, bounding boxes, spatial references), feature collections (Arrow-backed), raster tiles/grids, plots.
- **`operators`**: the processing engine.
  `engine/` defines the operator lifecycle: serializable operator definitions (`RasterOperator`/`VectorOperator`/`PlotOperator`, combined in `TypedOperator`) are initialized against an `ExecutionContext` (which yields result descriptors) and then produce query processors that return async streams of tiles or feature chunks.
  Operators implement the `RasterOperator`/`VectorOperator`/`PlotOperator` traits and are listed in the enums `TypedRasterOperator`/`TypedVectorOperator`/`TypedPlotOperator` (`engine/typed_operators.rs`), which handle (de)serialization.
  A new operator needs a variant there; `.typed()` converts an operator into its enum.
  Variant names are the serialized `type` tags, which are persisted and hashed into processing graph ids, so never rename them.
  Implementations live in `source/` (GDAL, OGR, CSV), `processing/`, `plot/` and `adapters/` (stream combinators).
  There is also `cache/` and `machine_learning/` (the `Onnx` operator, which sends its tiles to the inference worker).
  The server does not link ONNX Runtime.
  GDAL reads must run out-of-process through the `gdalsource-process` binary (`src/bin/`), managed by a process pool (`[gdal_process_pool]` settings).
- **`expression`**: user expressions are compiled to Rust **at runtime** and dynamically linked.
  `expression/deps-workspace` pins the dependencies for that compilation and must stay in sync with the workspace (`geo`, `geo-types`, …).
  Update it with `.scripts/update-expression-deps.rs`.
  `expression/build.rs` builds these dependencies once into `$OUT_DIR/expression-deps`, so at runtime the server only needs `rustc` of the toolchain in `rust-toolchain.toml`, not `cargo`.
  A deployment copies this directory with `just backend export-expression-deps <dir>` and sets `[expression] dependencies_path`; dev runs and tests use the one in the build directory.
- **`services`**: the axum server.
  - `api/handlers/`: REST endpoints.
    `api/ogc/`: WMS/WFS/WCS and OGC API.
    A handler's route (method and path) comes only from its `#[utoipa::path]` attribute.
    Register a new endpoint by listing the handler in its module's `init_*_routes` with `routes!` (`util/server.rs`); utoipa-axum builds the router and its OpenAPI path from it.
    Give every handler a tag: a deployment switches routes off by tag or path in `[web.routes]` (`util/route_filter.rs`), and a route without a tag cannot be allowed by tag.
    `api/apidoc.rs`: the base of the OpenAPI document (info, security, extra schemas); schemas used by handlers are collected automatically.
  - `api/model/`: **API-facing types, kept separate from internal `datatypes`/`operators` types**, with `From`/`TryFrom` conversions both ways.
    `api/model/processing_graphs/` mirrors every operator as an API type, declared with `#[api_operator]`, and `back_conversion/` maps them back.
    Exposing a new operator means adding it on both sides.
    The doc comments on these types become the operator pages on the website (generated from `openapi.json`, see `www/AGENTS.md`).
  - `contexts/`: `PostgresContext`/session handling and `migrations/`.
  - `datasets/` (internal datasets, uploads, `external/` data providers), `layers/` (layer collections, provider registry), `processing_graphs/`, `projects/`, `permissions/`, `users/` (incl. OIDC), `quota/`, `tasks/`, `machine_learning/`.
- **`macros`** (`geoengine-macros`): `#[ge_context::test]` spins up a DB-backed app/context for service tests, with options like `user = "admin"`, `test_execution = "serial"`, `tiling_spec = …`.
  Also `#[api_operator]` and `#[type_tag]` for OpenAPI-friendly tagged types, and the derive of `ClassifiedError` (`classified_error/`), which is used through `error`.
- **`inference-worker`** (`geoengine-inference-worker`): a separate binary that loads and runs the ONNX models with `ort`.
  The server pushes models to it and sends tiles over a subset of the KServe v2 REST protocol (`[inference_worker]` settings).
  It depends on no other Geo Engine crate; `operators` and `services` use it only in tests (`test_worker`, feature `test-util`).
- **`crs-constants`**: zero-dependency static CRS metadata (area of use, unit, axis order) for EPSG and ESRI codes, generated from PROJ's database by `scripts/generate_registry.py`.
- **`raster-reader`** (`geoengine-raster-reader`): reads whole blocks of remote tiled TIFF (COG or not) and JPEG 2000 files without GDAL, in the server process.
  Of the other Geo Engine crates it depends only on `crs-constants`, and not on GDAL (only its tests compare against GDAL).
  A byte source on `object_store` downloads ranges once for concurrent reads, caches them in chunks and limits the connections per host; `async-tiff` reads TIFF files; JPEG 2000 tiles are cut out by the crate's own index and decoded by `j2k-native` (Rust); files it refuses (regions of interest, quantized 5/3, and the 9/7 wavelet unless `[raster.native_reader.jp2] wavelet_9_7`) go to GDAL.
  Its modules follow the layers: `bytes/` (locations, stores, byte source), `tiff/` and `jpeg2000/` (one format each, index and decode), `raster/` (the header and pixels a read returns), `store.rs` (the entry point).
  `operators` adapts it in `source/native_read/` (the reader; `routing.rs`: which files it reads; `conversion.rs`: grids and properties as the workers build them) as one of the two readers of block reads (their shared types: `source/level_reader.rs`); the other is the GDAL workers, and `gdal_read/level_readers.rs` picks one per file.
  What both readers share is not owned by either: the header cache (in `RasterIo`, which the application context creates once, with the native reader and the raster cache, and hands out as `QueryContext::raster_io` and `GeoEngineDb::raster_io`; one `clear` for all three) and the read status listener (`source/read_status.rs`) are handed to `LevelReaders` when it is built from the query context, and block reads report `LevelReadError`, in which an error of the workers stays what it was (`Workers`).
  It is off unless `[raster.native_reader] formats` lists a format.
  Its rule: a file is read as GDAL reads it, or left to GDAL, never read differently.
  So a change to what it reads needs a test that compares with the GDAL workers (`assert_reads_as_gdal` in `source/native_read/tests.rs`, or the crate's `assert_equal_to_gdal`), and a GDAL option it should follow is added to `followed` in `routing.rs`.
- **`error`** (`geoengine-error`): the lowest crate, depending only on `macros` among the Geo Engine crates.
  It holds the classification of errors (`ClassifiedError`, `ErrorKind`, …), `ErrorReport` and `ErrorSource`, and re-exports the derive of `ClassifiedError` from `macros`.

## Processing internals

- **Raster tile order**: every raster stream has the same fixed order and no gaps.
  Operators must expect this order from their inputs and produce it themselves.
  Tiles are ordered by time first, then by tile position, then by band.
  So the stream delivers all tiles of one time slice before the next one starts, and all bands of one tile position before the next position starts:
  1. **Time**: ascending, without gaps (the end of one slice is the start of the next).
     Sources fill gaps with no-data slices.
  2. **Tile position**: all tiles that intersect the query's spatial bounds, row by row from the upper-left tile (x runs fastest, then y).
     Tiles without data are emitted as empty tiles.
  3. **Band**: one tile per selected band, ascending by band number.
     `BandSelection` is a sorted set, so the order in which a query lists its bands does not matter.
     Only sources define a band order (plus the input order of `RasterStacker`, which appends the bands of its inputs).
     Operators that select bands, such as `BandFilter`, treat the selection as a set and keep the native order.

  Example with 2 time slices, 2×2 tiles and bands `[0, 1]`: `t0 (0,0) b0`, `t0 (0,0) b1`, `t0 (0,1) b0`, `t0 (0,1) b1`, `t0 (1,0) b0`, …, `t1 (1,1) b1`.

- **Sub-queries**: raster operators that need a different input region per output tile (reprojection, interpolation, downsampling, neighborhood aggregate) use `RasterSubQueryAdapter`, which issues one sub-query per output tile and folds the results.
  Reuse it rather than writing your own tile loop.
- **Cache**: when `[cache] enabled` is set, every operator in a graph is wrapped in a cache operator, not only the output.
  Results must therefore be deterministic for a given query, and operators must propagate the `cache_hint` of their input tiles and chunks.
- **Threads**: run CPU-heavy work on the shared thread pool from `ctx.thread_pool()`.
  Never block the async runtime, and do not create your own thread pools.
- **GDAL**: GDAL runs in separate `gdalsource-process` worker processes, so GDAL state such as config options does not carry over from the server process.
  Pass it with the dataset parameters (`gdal_config_options`).

## Database migrations

Migrations are in `services/src/contexts/migrations/` as `migration_NNNN_<name>.rs` (+ `.sql`).
A new migration must:

- implement `Migration` with `prev_version`/`version`,
- be registered in `all_migrations()` in `mod.rs`,
- be reflected in `current_schema.sql`, which fresh databases use directly.

Tests compare the migrated schema with the current schema.
Migrations run automatically when the server starts, so there is no manual migration step.
The full step-by-step procedure, including pitfalls, is the `new-migration` skill in `.agents/skills/new-migration/SKILL.md` at the repo root.

## SQL

SQL lives in the migrations and in `test_data/` (e.g. GBIF/GFBio fixtures).
It is PostgreSQL and is linted with sqlfluff (`.sqlfluff`, jinja templater):

- Keywords in uppercase (`SELECT`, `FROM`, `WHERE`); table and column names in lowercase.
- A few non-reserved PostgreSQL keywords (`name`, `data`, `location`, …) are allowed as identifiers; the list is in `.sqlfluff`.

## Conventions

- Workspace clippy is `pedantic` plus `unwrap_used`, `print_stdout`/`print_stderr` and `dbg_macro` warnings.
  No `unwrap()`/`expect()` in production code: functions that can fail return `Result` and propagate with `?`.
  Errors use `snafu` underneath `#[classified_error]` (see "Errors").
- `expect` is for tests, or where an error is truly impossible.
  Its message says why the value should be Ok, e.g. `.expect("env variable IMPORTANT_PATH should be set by wrapper_script.sh")`.
- Test function names start with `it_`.
- Log with `tracing` macros (`tracing::debug!`, …) and add context as structured fields.
  `dbg!` is for local debugging only.
- Serde JSON uses `#[serde(rename_all = "camelCase")]`.
- Public items get `///` docs.
  Update `README.md` when adding developer-facing setup steps.

### Errors

These rules apply to new code; existing errors are migrated step by step.

- Add no `From` impl and no `no_context` variant for errors from foreign crates.
  Add context with `.context(...)` at the call site, naming the action and the affected values (path, address, id).
- Every variant has a `display` text that describes only its own level.
  It must not embed `{source}`, since the report assembles the chain.
- Do not turn an underlying cause into a `reason: String` variant; keep it as `source`.
- Errors belong to the module or operator where they arise; the crate-level enums only bundle them.
- Log errors at the boundary (request, task, startup), not additionally along the way.
- Every error is an enum variant, also in API handlers.
  `anyhow` is only for the CLI, `build.rs` and tests.
- Render errors for logs and humans with `ErrorReport` from `geoengine_error`.
  It walks the `source()` chain and prints one level per line, or all levels in one line with `single_line()`.
- Every error type is declared with `#[classified_error]` from `geoengine_error`, which derives `Debug`, `Snafu` and `ClassifiedError`.
  Every variant has an `#[error(...)]` attribute with its classification (kind, transience and the visibility of its message), then its display text and the format arguments; a variant without one does not compile:

  ```rust
  #[classified_error]
  pub enum DatasetError {
      #[error(not_found, "Dataset with name '{name}' does not exist or is not accessible")]
      UnknownDatasetName { name: String },

      #[error(wrapping, "Cannot load the dataset")]
      Load { #[source(from(GdalError, Box::new))] source: Box<GdalError> },

      #[error(transparent)]
      Db { source: DbError },
  }
  ```

  Context selectors are `pub(crate)` and named like their variant, without a suffix (`UnknownDatasetName { name }.fail()`); `#[classified_error(visibility = pub, module = name, debug = false)]` change that.
  The selector of a struct error has the suffix `Context` (`ParseError` has `ParseContext`, `Canceled` has `CanceledContext`), since without a suffix it could be named like the struct.
  Write no `#[derive(Snafu)]`, `#[snafu(...)]` or `#[classify(...)]` in application code: `#[error(transparent)]`, `no_context` in `#[error(...)]` and `#[source]`, `#[source(false)]`, `#[source(from(T, f))]` on fields replace the `snafu` attributes.
  Only a type that implements `Display` and `Error` by hand, without `snafu`, derives `ClassifiedError` directly with `#[classify(...)]`.
  The forms of the classification are a kind (`invalid_input`, `not_found`, `unauthenticated`, `permission_denied`, `conflict`, `external`, `internal`, `cancelled`) with modifiers (`transient`, `internal_message`, `public_message`, `transience = path`), `wrapping` for variants that delegate to their source (`label` if their display text only names the category of the source, e.g. `Expression error` or `Cannot parse expression`, so that API responses leave it out and only the log shows it), `caused_by` and `embedding` for variants with a kind of their own over a classified source, `recover(Type, …)` or `recover_with = path` for boxed sources (with `fallback(...)` for `wrapping` and `label`), and the escape hatch `with = path` for a classification that depends on the source at run time.
  The rules and an example of each form are in the crate docs of `error/src/lib.rs`.
  `#[classified_error(strict)]` checks the display rules above at compile time; enable it on enums that follow them.
  Startup errors that live only in a binary and never reach an API response or a retry decision (`ServerError` and `LoggingError` of `geoengine-server`) are exempt.

- API error responses are RFC 9457 problem details (`ProblemDetails`), built in one place from the classification (`services/src/util/problem.rs`): the status from the kind, the type from the name of the variant that decides the classification, `detail` and `causes` from the public levels.
  An error type of a handler implements axum's `IntoResponse` with `problem_response_error!(MyError);` and never builds a response or a status itself.
  The middleware `error_boundary` adds the request id, renders the problem details and logs the error with its full chain.
- A resource on which the user has no permission at all is answered exactly like one that does not exist (`404`, same type and text: "does not exist or is not accessible"), so that a response never reveals whether it exists; `403` only tells someone who may read a resource that the operation needs more permission.
