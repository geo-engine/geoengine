// Takes screenshots of a running UI app with Playwright, e.g. to compare a styling change with `main`.
//
// Usage (from `ui/`, with the app served, e.g. by `just ui run gis`):
//
//     node scripts/screenshots.mjs --base http://localhost:4200/ --out /tmp/shots --prefix m3 scripts/screenshots-gis.json
//
// The flows file maps a screenshot name to the steps that lead there; its format is described in `e2e/screenshot-flows.ts`.
// The flows of the screenshots in the docs (`e2e/screenshot-flows/<app>.json`) work here as well.
// The screenshot is written to `<out>/<prefix>-<name>.png`.
// Flows can be filtered with `--only name1,name2`.

import {mkdir, readFile} from 'node:fs/promises';
import {join} from 'node:path';
import {parseArgs} from 'node:util';
import {chromium} from '@playwright/test';
import {runFlow} from '../e2e/screenshot-flows.ts';

const {values, positionals} = parseArgs({
    allowPositionals: true,
    options: {
        base: {type: 'string', default: 'http://localhost:4200/'},
        out: {type: 'string', default: 'screenshots'},
        prefix: {type: 'string', default: 'shot'},
        only: {type: 'string'},
        width: {type: 'string', default: '1440'},
        height: {type: 'string', default: '900'},
        wait: {type: 'string', default: '1500'},
    },
});

if (positionals.length !== 1) {
    console.error('Usage: node scripts/screenshots.mjs [--base URL] [--out DIR] [--prefix NAME] [--only a,b] <flows.json>');
    process.exit(2);
}

const flows = JSON.parse(await readFile(positionals[0], 'utf8'));
const only = values.only ? new Set(values.only.split(',')) : undefined;
await mkdir(values.out, {recursive: true});

const browser = await chromium.launch();
let failures = 0;

for (const [name, flow] of Object.entries(flows)) {
    if (only && !only.has(name)) {
        continue;
    }

    const page = await browser.newPage({viewport: {width: Number(values.width), height: Number(values.height)}});
    page.on('pageerror', (error) => console.warn(`${name}: page error: ${error.message}`));

    const result = await runFlow(page, values.base, flow, Number(values.wait));
    for (const failure of result.failures) {
        failures++;
        console.warn(`${name}: ${failure}`);
    }

    const path = join(values.out, `${values.prefix}-${name}.png`);
    await page.screenshot({path, mask: [...result.mask]});
    console.log(path);
    await page.close();
}

await browser.close();
process.exitCode = failures > 0 ? 1 : 0;
