# Screenshots

Screenshots of the apps, to see at a glance that they look right.
`just ui test-screenshots [app]` compares the apps with these images, and `just ui update-screenshots [app]` updates them (see [Updating](#updating)).

## GIS

| Loading                                 | Start                               | Layer added                                     |
| --------------------------------------- | ----------------------------------- | ----------------------------------------------- |
| ![Loading](screenshots/gis/loading.jpg) | ![Start](screenshots/gis/start.jpg) | ![Layer added](screenshots/gis/layer-added.jpg) |

## VAT

| Loading                                 | Splash                                | Start                               |
| --------------------------------------- | ------------------------------------- | ----------------------------------- |
| ![Loading](screenshots/vat/loading.jpg) | ![Splash](screenshots/vat/splash.jpg) | ![Start](screenshots/vat/start.jpg) |

| Layer added                                     | Help                              |
| ----------------------------------------------- | --------------------------------- |
| ![Layer added](screenshots/vat/layer-added.jpg) | ![Help](screenshots/vat/help.jpg) |

## EOdyssey

| Loading                                      | Start                                    | Preset applied                                             |
| -------------------------------------------- | ---------------------------------------- | ---------------------------------------------------------- |
| ![Loading](screenshots/eodyssey/loading.jpg) | ![Start](screenshots/eodyssey/start.jpg) | ![Preset applied](screenshots/eodyssey/preset-applied.jpg) |

## Updating

The flows that lead to each screenshot are in `e2e/screenshot-flows/<app>.json`, the test in `e2e/screenshots.spec.ts`.

- All apps run against a clean local backend with the test data of `geoengine/test_data` and an EOdyssey catalogue (`e2e/backend`): start it with `just ui screenshot-backend`.
  It uses its own database schema `screenshots`, which is cleared on every start.
  The dev server of the app is started on its own port (4301–4303) unless it is already running.
- The apps need no external server: the test aborts every request that doesn't go to the dev server, and the map shows the land of Natural Earth that comes with the UI (`projects/common/assets/fallback-base-layer/ne_50m_land.fgb`) instead of the basemap of basemap.geoengine.io.
- `test-screenshots` only compares and fails on visible differences.
- `update-screenshots` only rewrites images that differ visibly and adds missing ones.
  Images within the tolerance stay unchanged, so a different JPEG encoder or minor anti-aliasing do not create new files.
  `--force` rewrites all of them, e.g. after changing the viewport or the tolerance.
- Check the changed images in the diff of the PR.
- The job `ui / test` of the CI compares them in the devcontainer.
  Screenshots taken on another Linux machine match there, because:
    - the lock file pins Playwright and so the build of Chromium
    - all texts use the fonts from npm (Poppins, Material Icons) instead of system fonts
    - the screenshots wait until these fonts are loaded
    - headless Chromium renders in software
    - the apps get a fixed `assets/config.json` from the test instead of a local one

    On macOS or Windows, Chromium renders text differently: update the screenshots in the devcontainer there.

- If the CI fails, the report of each app is in the artifact `ui-screenshot-report-…` (`playwright-report/<app>`), with the expected, actual and diff image.
