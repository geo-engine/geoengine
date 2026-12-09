// Flows that click through a served app before a screenshot is taken.
// Used by `screenshots.spec.ts` (screenshots of the docs, compared with tolerance) and `scripts/screenshots.mjs` (ad-hoc screenshots).
//
// A flows file maps a screenshot name to a flow.
// A flow is a list of steps, or an object with these optional fields:
//
//   - `steps`: the steps, run in order after the page has loaded
//   - `block`: URL patterns whose requests never get a response, e.g. `**/main*.js` to keep the loading screen
//   - `localStorage`: entries set before the app starts, e.g. to turn off a splash dialog
//   - `mask`: locators of areas with changing content that the screenshot covers with a box
//   - `time`: the time the app starts at, e.g. `2026-04-01T12:00:00Z` for an app that shows today's date; the clock keeps running
//
// A step is a Playwright locator that is clicked, `{"fill": "<locator>", "value": "<text>"}` to type into a field,
// or `{"wait": <milliseconds>}` to wait, e.g. for map tiles that take long to compute.
// Every flow starts on a fresh page.
//
// This file uses only erasable TypeScript, so that Node can run it directly.

import type {Locator, Page} from '@playwright/test';

export type FlowStep = string | {readonly fill: string; readonly value: string} | {readonly wait: number};

export interface FlowOptions {
    readonly steps?: ReadonlyArray<FlowStep>;
    readonly block?: ReadonlyArray<string>;
    readonly localStorage?: Readonly<Record<string, string>>;
    readonly mask?: ReadonlyArray<string>;
    readonly time?: string;
}

export type Flow = ReadonlyArray<FlowStep> | FlowOptions;

export type Flows = Readonly<Record<string, Flow>>;

export interface FlowResult {
    /** The steps that failed, with their error. */
    readonly failures: ReadonlyArray<string>;
    /** The areas the screenshot should cover. */
    readonly mask: ReadonlyArray<Locator>;
}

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
 * Makes `page` independent of everything but the app at `baseUrl` and its local backend:
 * requests to other hosts fail, and the app gets a fixed config instead of a local `assets/config.json` (ignored by git).
 *
 * @returns the URLs of the blocked requests, filled while the page runs
 */
export async function isolatePage(page: Page, baseUrl: string): Promise<ReadonlyArray<string>> {
    // the local backend is allowed on its own port, since some of its URLs point to it directly
    const appHostname = new URL(baseUrl).hostname;
    const blockedRequests: Array<string> = [];
    await page.route(
        (url) => url.hostname !== appHostname,
        async (route) => {
            blockedRequests.push(route.request().url());
            await route.abort('blockedbyclient');
        },
    );
    await page.route('**/assets/config.json', (route) => route.fulfill({json: SCREENSHOT_CONFIG}));
    return blockedRequests;
}

/** Waits this long after loading the page and after every step, so that the app settles. */
export const DEFAULT_WAIT_MS = 1500;

function flowOptions(flow: Flow): FlowOptions {
    return Array.isArray(flow) ? {steps: flow as ReadonlyArray<FlowStep>} : (flow as FlowOptions);
}

/** Opens `baseUrl` on `page` and runs the steps of `flow`. */
export async function runFlow(page: Page, baseUrl: string, flow: Flow, waitMs: number = DEFAULT_WAIT_MS): Promise<FlowResult> {
    const {steps = [], block = [], localStorage = {}, mask = [], time} = flowOptions(flow);

    if (time !== undefined) {
        await page.clock.install({time});
    }

    for (const pattern of block) {
        // never answering keeps the request pending, e.g. so that the app never starts
        await page.route(pattern, () => undefined);
    }

    if (Object.keys(localStorage).length > 0) {
        await page.addInitScript((entries: Record<string, string>) => {
            for (const [key, value] of Object.entries(entries)) {
                window.localStorage.setItem(key, value);
            }
        }, localStorage);
    }

    // a blocked request keeps the network busy, so only wait for the response of the page itself then
    await page.goto(baseUrl, {waitUntil: block.length > 0 ? 'commit' : 'networkidle'});
    await page.waitForTimeout(waitMs);

    const failures: Array<string> = [];
    for (const step of steps) {
        try {
            if (typeof step === 'string') {
                await page.locator(step).first().click({timeout: 5000});
            } else if ('wait' in step) {
                await page.waitForTimeout(step.wait);
            } else {
                await page.locator(step.fill).first().fill(step.value, {timeout: 5000});
            }
            if (block.length === 0) {
                // best effort, e.g. for map tiles; an app that keeps polling never becomes idle
                await page.waitForLoadState('networkidle', {timeout: 10000}).catch(() => undefined);
            }
            await page.waitForTimeout(waitMs);
        } catch (error) {
            failures.push(`step ${JSON.stringify(step)} failed: ${(error as Error).message.split('\n')[0]}`);
        }
    }

    return {failures, mask: mask.map((locator) => page.locator(locator))};
}
