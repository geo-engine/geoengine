# AGENTS.md: UI (Angular)

UI-specific guidance.
Repo-wide context (generated-code chain, PR rules) is in the root `AGENTS.md`.
Inside this directory, drop the module prefix from the `just` recipes below (`just build gis` instead of `just ui build gis`).

## Commands

- Install: `just ui install`.
  It also npm-links `../api-clients/typescript` as `@geoengine/api-client`, so rerun it after regenerating the API clients.
- Run: `just ui run [project] [--type=local|nightly|staging|production]`.
  The default project is `gis`.
    - `local` proxies `/api` to a backend on `localhost:3030` (start it with `just backend run`).
    - `nightly` proxies to the hosted nightly backend, so no local backend is needed (`gis`, `manager`).
    - `staging` and `production` proxy to the hosted backends of `eodyssey` and `vat`, which have no nightly.
- Build: `just ui build <project>` (e.g. `gis`, `eodyssey`, `core`, `common`).
  Building `core` or `common` writes to `dist/`; delete that output afterwards (see below).
- Lint: `just ui lint [--project=gis] [--fix]` (prettier + eslint)
- Test: `just ui test [--project=gis] [--include=<path>] [--ci] [filter]` (vitest). By default tests run in jsdom. `--ci` runs them in headless Chromium via Playwright, as CI does. Use it when a test passes locally but fails in CI.
- Integration tests: `just ui test-integration [--prebuilt] [--filter=<regex>]` runs the `*.integration.spec.ts` files against a real Geo Engine, which `testing/geoengine-test-instance.ts` builds with cargo (skip with `--prebuilt`) and starts on a free port, in a schema of its own with the data of `geoengine/test_data`.
  It needs the PostgreSQL of the development setup and `psql`, which drops the schema afterwards.
  One server serves the tests of all projects: `testing/with-geoengine.ts` starts it and passes its URL in `GEOENGINE_TEST_API_URL`; without that variable, the global setup of the test run starts one itself.
  The tests share the server and its database, so give everything they create unique names.
  Combine related cases into one test along a flow of the app (e.g. register, wrong password, login, restart) instead of many small ones.
  `just ui test` leaves these files out.
  Their coverage goes to `coverage/<project>-integration`, next to that of the unit tests in `coverage/<project>`; CI combines all of them into one report for Coveralls.
  Use them for services that talk to the backend, e.g. the `ProjectService`; the tests reach the backend with `fetch` (`provideHttpClient(withFetch())`), since the XHR of jsdom would need CORS headers.
- Compare screenshots: `just ui compare-screenshots <app>... [--base=<ref>]` takes screenshots of the working tree and of a git ref (default `main`) side by side, e.g. for the description of a PR that changes the look (see `docs/screenshots.md`). Don't commit the images.
  `node scripts/screenshots.mjs --base <url> --out <dir> --prefix <name> <flows.json>` takes screenshots of a single served app.
- Docs screenshots: `docs/screenshots.md` shows images from `just ui test-screenshots [app]` (compares) and `just ui update-screenshots [app] [--force]` (rewrites only visibly changed images, all with `--force`).
  Both need the backend of `just ui screenshot-backend` (test data plus the EOdyssey catalogue in `e2e/backend`), and nothing else: the test aborts requests to external servers and uses the local basemap of `projects/common/assets/fallback-base-layer`. After a visible UI change, run `update-screenshots` and commit the changed images.

## Structure

- `projects/common` and `projects/core` are libraries consumed by the apps as `@geoengine/common` / `@geoengine/core`. The apps are `gis`, `eodyssey` and `manager`.
- VAT is a flavor of `gis` (the GIS with its own branding and additions): `just ui build vat` and `just ui run vat` use the `vat` configuration of the `gis` project.
  Its build configuration replaces `projects/gis/src/app/flavor.ts` with `projects/gis/src/flavors/vat/vat-flavor.ts` and sets its own styles and assets, so none of its code ends up in the plain GIS.
  All flavors share `projects/gis/src/index.html`; a flavor sets the logo and colors of its loading screen with the `loader` mixin (`projects/gis/src/loader.scss`) in its styles.
  Extend the GIS for VAT through the `AppFlavor` interface (`projects/gis/src/app/app-flavor.ts`) instead of copying GIS code.
- EOdyssey has no project: it keeps its time and projection in `MapStateService` and lint keeps `ProjectService` out of it.
  Parts of core that both apps use, like the map and the footprints, inject the narrow `MapState` instead of `ProjectService`; the GIS provides it with `{provide: MapState, useExisting: ProjectService}`.
- Panels, sheet contents and operator dialogs load on demand: open them through `LAZY_PANELS` (`projects/core/src/lib/panel/lazy-panels.ts`) or a `lazyComponent(() => import(…))`, not by importing the component.
  Export a component from `projects/core/src/index.ts` only if an app uses it directly; a barrel export pulls it into the first bundle of every app.
- `projects/attic` holds legacy dashboards. They are not built, linted or tested; don't change them (see its README).
- `tsconfig.json` resolves the libraries from `./dist/<lib>` **before** `./projects/<lib>/src`. **Don't leave built `dist/common` or `dist/core` behind**: the apps would compile against stale builds instead of the sources. Only `just ui install` and `just ui run` remove them, so delete them yourself after building a library. Don't build `common` into `dist/` to make another build pass.
- Every app includes the global styles `projects/common/styles/fonts.css` (Poppins, Noto Sans for the basemap labels and Material Icons from npm) and, if it uses `core`, `projects/core/styles/core.css` (styles of OpenLayers and vis-timeline) in the `styles` of its build in `angular.json`.
- Before writing a new component, service or style, check whether `common` or `core` already provides it. Put code shared between apps there rather than in an app.

## Conventions

- TypeScript is strict.
  Give every function parameter and return value an explicit type; ESLint makes missing return types an error.
  Avoid `any`.
- ESLint also requires the `geoengine` prefix on component and directive selectors, warns when signals could replace other state, and makes floating promises an error.
- Add `*.spec.ts` unit tests next to new or changed logic (services, pipes, utilities).
  If the logic depends on what the backend answers, add a `*.integration.spec.ts` next to it as well.
- Interactive elements must work with the keyboard and have accessible names (`aria-label`, `<label>`, or visible text).
