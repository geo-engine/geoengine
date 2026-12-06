// The apps that have screenshots, and how to serve them against the local backend of `just ui screenshot-backend`.
// Used by `playwright.config.ts` (screenshots of the docs) and `scripts/compare-screenshots.mjs`.
//
// This file uses only erasable TypeScript, so that Node can run it directly.

export interface ScreenshotApp {
    /** Arguments of `ng` that serve the app. */
    readonly ngArgs: string;
    readonly port: number;
}

export const SCREENSHOT_APPS: Readonly<Record<string, ScreenshotApp>> = {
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

/** The browser of the screenshots, so that they look the same on every machine. */
export const SCREENSHOT_BROWSER = {
    viewport: {width: 1440, height: 900},
    deviceScaleFactor: 1,
    locale: 'en-US',
    timezoneId: 'UTC',
    colorScheme: 'dark',
} as const;

/** The command that serves `app` on `port`, run in the `ui` directory. */
export function serveCommand(app: ScreenshotApp, port: number = app.port): string {
    return `node --dns-result-order ipv4first ./node_modules/@angular/cli/bin/ng ${app.ngArgs} --port ${port}`;
}
