# AGENTS.md

This file provides guidance to AI coding agents (Claude Code, Codex, OpenCode & GitHub Copilot) when working with code in this repository.

## What Geo Engine is

A server for processing and visualizing geospatial data, with native time-series support and stream processing for large datasets.

- **Users and interfaces**: data scientists use the `geoengine` Python library (often in Jupyter).
  Domain users use the UI apps: `gis` for exploring and analysing data, VAT (a flavor of `gis` for NFDI4Biodiversity), and `eodyssey`.
  Admins use `manager`.
  External GIS clients use OGC services (OGC API Tiles, WMS, WFS, WCS).
  All of these go through the REST API.
- **Data**: raster and vector data, read through GDAL/OGR.
  It comes from internal datasets, user uploads and external data providers (STAC, GBIF, Pangaea, NetCDF-CF/EBV, …).
  Layers and layer collections organize it for browsing.
- **Processing engine**: the core of Geo Engine.
  It loads, processes, combines and outputs both raster and vector data.
  A processing graph is a JSON tree of operators.
  Its leaves are _source operators_: they have no inputs and load the data that a data id refers to.
  All other operators are _processing operators_ and take one or more operators as inputs.
- **Queries and streams**: a processing graph is evaluated lazily.
  Nothing is computed until a query arrives.
  Every operator, sources included, is queried with a query rectangle (spatial bounds, time interval, and the bands or columns to return) and answers with a stream: rasters as tiles, vectors as Arrow feature collections in chunks.
  The tile size (`[raster.tiling_specification]`, 512×512 pixels by default) and the target chunk size (`[query_context] chunk_byte_size`) are fixed for the whole runtime of the server.
  A vector chunk can be smaller than the target, e.g. the last one of a stream.
- **Assumptions and constraints**:
  - Every raster tile and feature has a time interval, stored in milliseconds and half-open `[start, end)`.
    Time is never optional.
  - Data must never be loaded into memory as a whole.
    Operators work on streams and keep only a bounded number of tiles or chunks in memory to produce their next output.
  - An operator may query several inputs at the same time, and query an input several times with different query rectangles, when it needs them to produce its output.
  - Raster streams have a fixed order (time, then tile position, then band) and no gaps.
    The details are in `geoengine/AGENTS.md` under "Raster tile order".
  - Operators with several inputs require the same spatial reference.
    Reprojection is an explicit operator, not an implicit conversion.
  - The processing graph id is a UUID v5 hash of the processing graph, so registering the same processing graph twice yields the same id.
    A processing graph is never changed in place.
  - Access is controlled by `Read`/`Owner` permissions on layers, collections, projects, datasets, ML models and providers.
    Besides registered and OIDC users there are anonymous users (`POST /anonymous`, enabled by default via `[session] anonymous_access`), so features must not assume a user with an email or password.
    Quotas are optional (`[quota]` in `geoengine/Settings-default.toml`).
  - Types are persisted in PostgreSQL (processing graphs, provider and dataset definitions, symbologies).
    Changing them requires a migration (see the `new-migration` skill).

## Repository layout

A monorepo with five projects.
Each has its own `justfile`, which the root `justfile` mounts as a `just` module:

| Directory      | just module   | What it is                                                                                                  |
| -------------- | ------------- | ----------------------------------------------------------------------------------------------------------- |
| `geoengine/`   | `backend`     | Rust Cargo workspace: the Geo Engine server, CLI and core libraries                                         |
| `api-clients/` | `api-clients` | Python, Rust and TypeScript clients **generated** from `openapi.json`                                       |
| `python/`      | `python`      | `geoengine` Python library, built on the generated Python API client                                        |
| `ui/`          | `ui`          | Angular workspace: the `common` and `core` libraries plus apps (gis with its VAT flavor, eodyssey, manager) |
| `www/`         | `www`         | Astro website and docs, including operator/plot docs (`www/src/content/docs/docs/`)                         |

Each project directory has its own `AGENTS.md` with that project's commands, architecture and conventions.
Read it before working in that project.

Run recipes from the repo root as `just <module> <recipe>`, e.g. `just backend test`, or `just backend::test`.
`just` lists everything.
Top-level `just install|build|lint|test|run` fan out to all modules.
`just ci <module>` reproduces a project's CI pipeline (install → lint → build → test).

## Generated-code chain (important)

The Rust server is the single source of truth for the API:

1. Rust handlers/types annotated with `utoipa` → `just backend generate-openapi-spec` writes `/openapi.json` (via `geoengine-cli openapi`) and `/api-routes.txt`, an overview of all routes (via `geoengine-cli routes`).
2. `just api-clients build` regenerates `api-clients/{python,rust,typescript}` from it with openapi-generator, plus post-processing scripts in `api-clients/.generation/`.
3. `python/` installs `api-clients/python` in editable mode.
   `ui/` npm-links `api-clients/typescript` as `@geoengine/api-client` (`just ui install` sets this up).

CI (`just repo lint-generated-code`) regenerates the spec, clients and www, then fails on any git diff.
**After any API-visible backend change, regenerate `openapi.json` and the API clients and commit them.**
Never hand-edit `openapi.json` or the files in `api-clients/*/`.

Versions are kept consistent across Cargo, `python/pyproject.toml`, `api-clients/.generation/config.ini` and `ui/package.json`.
You can bump them all with `just repo increase-version-number`.

## Repo-wide lint

`just repo lint` checks prettier formatting of Markdown/JSON and justfiles, version consistency, and generated-code freshness.
Fix formatting with `just format --write`.

## Agent skills

Reusable step-by-step procedures live in `.agents/skills/<name>/SKILL.md` (Agent Skills format: `name` and `description` frontmatter).
Codex, OpenCode and GitHub Copilot read them from there.
Claude Code only reads `.claude/skills/`, which is a symlink to `.agents/skills/`, so a new skill only needs to be added to `.agents/skills/`.

- `new-migration`: add a database migration to the backend.
- `update-dependencies`: update the dependencies of all projects as a stack of PRs, one per project.

## Testing new features

Besides automated tests, try new features against a running instance where that makes sense:

- Backend: start a clean instance with `just backend run` and restart it before each test run.
  How to give it its own, freshly cleared database schema is described in `geoengine/AGENTS.md`.
- UI: where it makes sense, test UI changes in the browser against a live backend, not only with unit tests.
  Use `just ui run <project>` with a local `just backend run`, or `--type=nightly` if the change needs no backend changes (see `ui/AGENTS.md`).

## Writing for people

Write texts for people in plain language, whether in English or in German, by the principles of ISO 24495-1:2023 (German edition: DIN ISO 24495-1, "Einfache Sprache"): relevant, findable, understandable, usable.
This covers chat replies, PR descriptions, review comments and replies, issues, Trello cards and comments, the docs in `www/`, and code comments, doc comments and docstrings.
Apply it to text you write or change anyway; do not rewrite existing text just for this.

- Write for a reader who has not followed your work: explain working labels, and do not point to earlier chat.
- Start with what the reader needs most: the result, the decision or the question.
- Use short sentences and active voice.
- Break up long passages: a table for comparisons, a numbered list for steps, bullets for parallel points, a short paragraph for reasoning.
  Add descriptive headings to longer texts.
  Leave short texts and code comments as brief, plain prose.
- Add a diagram where it explains more than text would, e.g. for flows, architecture or relationships.
  Use Mermaid where it is rendered: on GitHub and in `www/`, including the doc comments that become `www/` pages.
- Use the established technical terms, and explain those the reader may not know.
- Keep what was done separate from what is only proposed, and ask for one decision at a time.
- Leave out what the reader does not need, but never facts, risks or limitations that matter.

## PRs and commits

Branch as `feat/<desc>` or `fix/<desc>`.
PR titles follow conventional commits, `type(scope): description`, with scopes `backend`, `ui`, `python`, `api-client` or `www`; this is enforced by CI.
Changelog is generated with git-cliff.
Keep unrelated changes in separate PRs.
The PR description says how to test the change, the expected behavior, and any configuration changes.

### Addressing review comments

After the first review, merge `main` instead of rebasing or force-pushing, so commit links in replies stay valid (PRs are squashed anyway).
Make one commit per comment that needs a code change (closely related ones may share one), and reply with the commit and a short note.

In PR comments and descriptions, link commits of the PR as `[<short sha>](https://github.com/geo-engine/geoengine/pull/<PR>/commits/<full sha>)`, never as a bare hash.
GitHub links a bare hash to `/commit/<sha>`, and comments made there do not show up in the PR.
