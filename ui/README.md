[![CI](https://github.com/geo-engine/geoengine/actions/workflows/ci.yml/badge.svg?event=merge_group)](https://github.com/geo-engine/geoengine/actions/workflows/ci.yml?query=event%3Amerge_group)

# Geo Engine UI

This directory contains the official UI of Geo Engine.
It is a web application that is built via Node.js.
You can serve it via any HTTP server, e.g. Apache.

## Requirements

You need to have [Node.js](https://nodejs.org), npm and [just](https://just.systems) installed:

- Node.js `^22.22.3`, `^24.15.0` or `>=26.0.0`, as required by Angular,
- npm 11 or newer, since older versions cannot read the lockfile.

You can check this by running `node -v` and `npm -v` in a terminal or console window.

### Ubuntu 22.04 LTS and higher

```sh
curl -fsSL https://deb.nodesource.com/setup_24.x | sudo -E bash -
sudo apt-get install -y nodejs
```

## How to build

Run the commands from the root of the repository.
`just ui install` installs the dependencies and links the TypeScript API client in `api-clients/typescript`.
Run it again after you regenerated the API clients.

### Production

```sh
just ui install
just ui build gis
```

Instead of `gis`, you can build `vat`, `eodyssey` or `manager`.
You can find the output in the `dist` directory.

### Development Live Server

You have to choose the app to use and the backend to proxy the API to.
For instance, here is what you need to do to run the GIS app with a locally running Geo Engine backend (`just backend run`):

```sh
just ui install
just ui run gis
```

Instead of `--type=local` (the default), you can use `--type=nightly` (the hosted nightly backend, for `gis` and `manager`), or `--type=staging` and `--type=production` (for `eodyssey` and `vat`).
When the server is started, you can visit `http://localhost:4200/`.

#### `dist` folder

If the `dist` folder contains a `common` or `core` folder, they will be used during compilation instead of the sources.
`just ui build common` and `just ui build core` create them, and `just ui install` and `just ui run` remove them.
Otherwise, make sure that they do not exist during development:

```sh
rm -r dist/common dist/core
rm -r .angular/cache
```

### Apps

- The default app is the GIS app. It is located in `projects/gis`.
- VAT is a flavor of the GIS (`ng build gis --configuration vat`, `just ui build vat`, `just ui run vat`).
  Its additions are in `projects/gis/src/flavors/vat`.
- `projects/eodyssey` and `projects/manager` are the other maintained apps.
- `projects/attic` holds legacy dashboards that are no longer built or tested.

[Screenshots](docs/screenshots.md) show the loading screen and a few views of each app.

## Configuration

Under `assets/config.json` can be an (optional) configuration file.
You can override any of these default settings by specifying them.

```
    API_URL: '/api',
    WMS: {
        VERSION: '1.3.0',
        FORMAT: 'image/png',
    },
    WFS: {
        VERSION: '2.0.0',
        FORMAT: 'application/json',
    },
    WCS: {
        SERVICE: 'WCS',
        VERSION: '2.0.1',
    },
    DELAYS: {
        LOADING: {
            MIN: 500,
        },
        TOOLTIP: 400,
        DEBOUNCE: 400,
        STORAGE_DEBOUNCE: 1500,
        GUEST_LOGIN_HINT: 5000,
    },
    PROJECT: 'GFBio',
    DEFAULTS: {
        PROJECT: {
            NAME: 'Default',
            TIME: {
                start: '2014-04-01T12:00:00.000Z',
                end: '2014-05-01T12:00:00.000Z'
            },
            TIMESTEP: '1 month',
            PROJECTION: 'EPSG:4326',
        },
    },
    MAP: {
        BACKGROUND_LAYER: 'eumetview',
        BACKGROUND_LAYER_URL: '',
        HOSTED_BACKGROUND_SERVICE: '/mapcache/',
        HOSTED_BACKGROUND_LAYER_NAME: 'osm',
        HOSTED_BACKGROUND_SERVICE_VERSION: '1.1.1',
        REFRESH_LAYERS_ON_CHANGE: false,
    },
    TIME: {
        ALLOW_RANGES: true,
    }
```

Note:

- For dates before the year 0, 6-digit years must be specified., e.g. '-001000-01-01T12:00:00.000Z'

_TODO: specify the options of each parameter in a tabular form._

### API keys for basemaps

The vector tile basemaps of `basemap.geoengine.io` take an API key in `API_KEY`, which is sent as `key=` with the tile and style requests.
Overture Lite needs one (`API_KEY_REQUIRED`) and is not offered without it.
Natural Earth still works without one for now, but will need one in the future, so set it already.
If the default basemap needs a key that is not set, the UI offers and shows the local `Natural Earth Land (local)` instead.
Set the keys per deployment in `assets/config.json`; the other basemap settings stay as they are:

```json
{
    "MAP": {
        "BASEMAPS": {
            "Natural Earth Countries 10m": {"API_KEY": "<key>"},
            "Overture Lite": {"API_KEY": "<key>"}
        }
    }
}
```

The key is visible to the users of the UI, e.g. in the network requests of the browser.
It only identifies the deployment to the tile server, so never commit a real key.

### Unreachable basemaps

If the server of the selected basemap cannot be reached, the map shows the next basemap of `MAP.BASEMAPS` that is available in the projection, starting again from the top at the end of the list.
If none can be reached, it shows the local `Natural Earth Land (local)`.
A basemap counts as unreachable if its style or all of its first tiles fail to load, or take longer than `DELAYS.BASEMAP_TIMEOUT` milliseconds (10000 by default).
The selection of the user is kept: the map tries it again after a reload, or with "Try again" in the basemap selection.

## Code-Style and CI

We format our code with [prettier](https://prettier.io/) and lint our code with [ESLint](https://eslint.org/).
This is also checked in our CI process.

You can check your PR beforehand by calling `just ui lint`, and fix the formatting and some lints with `just ui lint --fix`.

## Testing

Run tests with `just ui test`.
They run in jsdom.
`just ui test --ci` runs them in a headless Chromium, as the CI does, which `just ui install` installs via Playwright.

## Troubleshooting

### Header Fields/Request URI length

Problem: Requests fail with HTTP Error 431 `Request Header Fields Too Large`.

Solution: Increase the maximum header size using the `--max-http-header-size=` argument of `node`.
