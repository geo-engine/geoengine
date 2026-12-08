import {defineConfig, devices} from '@playwright/test';

/**
 * Screenshots of the apps for the docs (`docs/screenshots.md`), compared with the committed images.
 *
 * Runs for one app at a time, set by `SCREENSHOT_APP` (default `gis`), since every app needs its own dev server.
 * Use `just ui test-screenshots [app]` to compare and `just ui update-screenshots [app]` to update changed images.
 */

interface ScreenshotApp {
    /** Arguments of `ng` that serve the app against the local backend of `just ui screenshot-backend`. */
    readonly ngArgs: string;
    readonly port: number;
}

const APPS: Readonly<Record<string, ScreenshotApp>> = {
    gis: {
        ngArgs: 'serve gis --configuration development --proxy-config proxy-local.conf.json',
        port: 4301,
    },
    vat: {
        ngArgs: 'serve gis --configuration vat --proxy-config proxy-local.conf.json',
        port: 4302,
    },
    eodyssey: {
        ngArgs: 'serve eodyssey --configuration development --proxy-config proxy-local.conf.json',
        port: 4303,
    },
};

const appName = process.env['SCREENSHOT_APP'] ?? 'gis';
const app = APPS[appName];
if (!app) {
    throw new Error(`Unknown SCREENSHOT_APP "${appName}", expected one of ${Object.keys(APPS).join(', ')}`);
}
const baseURL = `http://localhost:${app.port}/`;

export default defineConfig({
    testDir: './e2e',
    snapshotPathTemplate: '{testDir}/../docs/screenshots/{projectName}/{arg}{ext}',
    fullyParallel: false,
    workers: 1,
    forbidOnly: !!process.env['CI'],
    // one folder per app, since every app runs on its own
    reporter: [['list'], ['html', {open: 'never', outputFolder: `playwright-report/${appName}`}]],
    outputDir: `test-results/${appName}`,
    timeout: 120_000,
    expect: {
        toMatchSnapshot: {
            // fresh screenshots match the stored ones within the color tolerance per pixel (`threshold`);
            // the few pixels allowed here absorb anti-aliasing, while a changed button or text already fails
            maxDiffPixels: 100,
        },
    },
    use: {
        baseURL,
        trace: 'retain-on-failure',
    },
    projects: [
        {
            name: appName,
            grep: new RegExp(`@${appName}\\b`),
            use: {
                ...devices['Desktop Chrome'],
                viewport: {width: 1440, height: 900},
                deviceScaleFactor: 1,
                locale: 'en-US',
                timezoneId: 'UTC',
                colorScheme: 'dark',
            },
        },
    ],
    webServer: {
        command: `node --dns-result-order ipv4first ./node_modules/@angular/cli/bin/ng ${app.ngArgs} --port ${app.port}`,
        url: baseURL,
        reuseExistingServer: !process.env['CI'],
        timeout: 300_000,
    },
});
