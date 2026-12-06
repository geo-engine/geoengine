import {readFileSync, readdirSync} from 'node:fs';
import {basename, join} from 'node:path';
import {Locator, Page, expect, test} from '@playwright/test';
import {Flows, runFlow} from './screenshot-flows';

/** JPEG keeps the raster layers small; at this quality, text and UI still look right. */
const JPEG_QUALITY = 85;

/** How often to take a screenshot while waiting for the page to stop changing. */
const MAX_STABLE_ATTEMPTS = 10;

const flowsDir = join(__dirname, 'screenshot-flows');

const LOCAL_BASEMAP = 'Natural Earth Land (local)';

/** The defaults of the apps, but with the basemap that comes with the UI instead of one from basemap.geoengine.io. */
const SCREENSHOT_CONFIG = {
    MAP: {
        BASEMAPS: {
            [LOCAL_BASEMAP]: {
                TYPE: 'FGB',
                URL: 'assets/fallback-base-layer/ne_50m_land.fgb',
                ATTRIBUTION: 'Made with Natural Earth.',
            },
        },
        DEFAULT_BASEMAP: LOCAL_BASEMAP,
    },
};

/**
 * Takes JPEG screenshots until two in a row are equal, like `toHaveScreenshot` does for PNG.
 * Chromium encodes equal pixels into equal bytes, so comparing the buffers is enough.
 */
async function stableScreenshot(page: Page, mask: ReadonlyArray<Locator>): Promise<Buffer> {
    const take = (): Promise<Buffer> =>
        page.screenshot({type: 'jpeg', quality: JPEG_QUALITY, animations: 'disabled', caret: 'hide', mask: [...mask]});

    // the fonts come from npm, so they are the same everywhere, unlike the system fonts that are shown until they are loaded
    await page.evaluate(async () => {
        await document.fonts.ready;
    });

    let previous = await take();
    for (let attempt = 1; attempt < MAX_STABLE_ATTEMPTS; attempt++) {
        await page.waitForTimeout(500);
        const current = await take();
        if (current.equals(previous)) {
            return current;
        }
        previous = current;
    }
    throw new Error(`the page did not become stable within ${MAX_STABLE_ATTEMPTS} screenshots`);
}

// one file per app, e.g. `gis.json`; the project of `playwright.config.ts` selects its app by tag
for (const file of readdirSync(flowsDir).filter((name) => name.endsWith('.json'))) {
    const app = basename(file, '.json');
    const flows = JSON.parse(readFileSync(join(flowsDir, file), 'utf8')) as Flows;

    test.describe(app, {tag: `@${app}`}, () => {
        for (const [name, flow] of Object.entries(flows)) {
            test(name, async ({page, baseURL}) => {
                // the screenshots must not depend on external servers, so a request to one fails the test;
                // the local backend is allowed on its own port, since some of its URLs point to it directly
                const appHostname = new URL(baseURL ?? '/').hostname;
                const blockedRequests: Array<string> = [];
                await page.route(
                    (url) => url.hostname !== appHostname,
                    async (route) => {
                        blockedRequests.push(route.request().url());
                        await route.abort('blockedbyclient');
                    },
                );
                // a fixed config instead of a local `assets/config.json` (ignored by git), so that the apps look the same everywhere
                await page.route('**/assets/config.json', (route) => route.fulfill({json: SCREENSHOT_CONFIG}));
                // no fixed clock: OpenLayers fades in tiles over time, so they would stay invisible
                const {failures, mask} = await runFlow(page, baseURL ?? '/', flow);
                expect(failures, 'all steps of the flow succeed').toEqual([]);
                expect(blockedRequests, 'no requests to other hosts than the app').toEqual([]);

                expect(await stableScreenshot(page, mask)).toMatchSnapshot(`${name}.jpg`);
            });
        }
    });
}
