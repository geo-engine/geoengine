import {defineConfig, devices} from '@playwright/test';

/**
 * Screenshots of the website, compared with the committed images in `docs/screenshots`.
 * They show whether the site still looks right, e.g. after a dependency update; the build alone does not show this.
 *
 * Runs against the preview of the build output, so `just build` must run first.
 * Use `just test-screenshots` to compare and `just update-screenshots` to update changed images.
 */

// not Astro's default port 4321 of `just run`, so the dev server or an older preview can keep running
const PORT = 4322;
const baseURL = `http://localhost:${PORT}/`;

export default defineConfig({
    testDir: './e2e',
    snapshotPathTemplate: '{testDir}/../docs/screenshots/{arg}{ext}',
    fullyParallel: false,
    workers: 1,
    forbidOnly: !!process.env['CI'],
    reporter: [['list'], ['html', {open: 'never'}]],
    expect: {
        toMatchSnapshot: {
            // fresh screenshots match the stored ones within the color tolerance per pixel (`threshold`);
            // the few pixels allowed here absorb anti-aliasing, while a changed layout or text already fails
            maxDiffPixels: 100,
        },
    },
    use: {
        baseURL,
        trace: 'retain-on-failure',
    },
    projects: [
        {
            name: 'chromium',
            use: {
                ...devices['Desktop Chrome'],
                viewport: {width: 1440, height: 900},
                deviceScaleFactor: 1,
                locale: 'en-US',
                timezoneId: 'UTC',
                colorScheme: 'light',
            },
        },
    ],
    // always start a fresh preview of the current build: reusing a server on the port could test another version of the site
    webServer: {
        // `--ignore-lock` keeps the server in the foreground, where Playwright can stop it; Astro moves it to the background when it detects an AI agent
        command: `npx astro preview --port ${PORT} --ignore-lock`,
        url: baseURL,
        reuseExistingServer: false,
    },
});
