import {defineConfig, devices} from '@playwright/test';
import {SCREENSHOT_APPS, SCREENSHOT_BROWSER, serveCommand} from './e2e/screenshot-apps';

/**
 * Screenshots of the apps for the docs (`docs/screenshots.md`), compared with the committed images.
 *
 * Runs for one app at a time, set by `SCREENSHOT_APP` (default `gis`), since every app needs its own dev server.
 * Use `just ui test-screenshots [app]` to compare and `just ui update-screenshots [app]` to update changed images.
 */

const appName = process.env['SCREENSHOT_APP'] ?? 'gis';
const app = SCREENSHOT_APPS[appName];
if (!app) {
    throw new Error(`Unknown SCREENSHOT_APP "${appName}", expected one of ${Object.keys(SCREENSHOT_APPS).join(', ')}`);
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
                ...SCREENSHOT_BROWSER,
            },
        },
    ],
    webServer: {
        command: serveCommand(app),
        url: baseURL,
        reuseExistingServer: !process.env['CI'],
        timeout: 300_000,
    },
});
