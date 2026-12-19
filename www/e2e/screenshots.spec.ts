import {type Page, expect, test} from '@playwright/test';

/**
 * The pages to compare: the landing page, the start of the docs, and a generated docs page that has every kind of
 * content the generator writes (a Mermaid chart, tables and a JSON example).
 * The docs sidebar scrolls on its own, so a docs page is only as long as its content.
 */
const PAGES = {
    'landing-page': '/',
    docs: '/docs/',
    'docs-plot': '/docs/plots/featureattributevaluesovertime/',
};

/** JPEG keeps the long screenshots small; at this quality, text still looks right. */
const JPEG_QUALITY = 85;

/** How often to take a screenshot while waiting for the page to stop changing. */
const MAX_STABLE_ATTEMPTS = 10;

/**
 * Takes JPEG screenshots of the whole page until two in a row are equal, like `toHaveScreenshot` does for PNG.
 * Chromium encodes equal pixels into equal bytes, so comparing the buffers is enough.
 */
async function stableScreenshot(page: Page): Promise<Buffer> {
    const take = (): Promise<Buffer> =>
        page.screenshot({
            type: 'jpeg',
            quality: JPEG_QUALITY,
            // the pages are meant to be scrolled, so the whole page is compared and not only the first screen
            fullPage: true,
            animations: 'disabled',
            caret: 'hide',
            // the build writes the current year into the footer
            mask: [page.getByText(/© \d{4} Geo Engine GmbH/)],
        });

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

for (const [name, path] of Object.entries(PAGES)) {
    test(name, async ({page, baseURL}) => {
        // the screenshots must not depend on external servers, so a request to one fails the test
        const siteHostname = new URL(baseURL ?? '/').hostname;
        const blockedRequests: Array<string> = [];
        await page.route(
            (url) => url.protocol.startsWith('http') && url.hostname !== siteHostname,
            async (route) => {
                blockedRequests.push(route.request().url());
                await route.abort('blockedbyclient');
            },
        );

        await page.goto(path, {waitUntil: 'networkidle'});

        expect(await stableScreenshot(page)).toMatchSnapshot(`${name}.jpg`);
        expect(blockedRequests, 'no requests to other hosts than the site').toEqual([]);
    });
}
