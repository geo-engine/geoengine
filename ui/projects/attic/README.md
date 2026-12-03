# Attic

Apps that are no longer maintained, but kept for reference.

The code here is **not built, linted or tested**: the apps are not registered in `angular.json`, have no npm scripts and are not part of CI.
Since `common` and `core` keep changing, the code will stop compiling over time.
Do not fix it here, and do not add new code to it.

| App                     | Title                                  |
| ----------------------- | -------------------------------------- |
| `data-atlas`            | TerraNova Data Atlas                   |
| `ebv-analyzer`          | EBV Analyzer                           |
| `ecometrics`            | Ecometrics                             |
| `esg-indicator-service` | ESG Indicator Service                  |
| `nfdi-portal-demo`      | Portaldemonstrator - NFDI4BioDiversity |

The former `gfbio` dashboard is not here: it is now VAT, a flavor of the GIS (`projects/gis/src/flavors/vat`).

## Reviving an app

1. Move its folder back to `projects/dashboards/<app>`, where its `tsconfig.*.json` and `angular-project.json` expect it, and move its `proxy-*.json` back to `ui/`.
2. Add the entry from its `angular-project.json` to the `projects` of `angular.json`.
3. Add npm scripts (`build-prod:<app>`, `serve:<app>:local`) and the app to `UI_APPS` in `.github/workflows/ci.yml`.
4. Replace the stylesheets from `projects/common/assets/fonts` in its `angular-project.json` with `projects/common/styles/fonts.css`; the fonts now come from npm.
5. Fix what no longer compiles against the current `common` and `core`.
