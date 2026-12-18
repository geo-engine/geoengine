// Compares screenshots of apps between the working tree and a git ref, e.g. to show a visual change in the description of a PR.
// Needs the backend of `just ui screenshot-backend`. Usually started with `just ui compare-screenshots <app>... [--base=<ref>]`.
//
//     node scripts/compare-screenshots.mjs [--base main] [--out screenshot-comparison] [--only name1,name2] <app>...
//
// The ref is checked out into one temporary git worktree. Both trees of all apps are served at the same time, so that they
// compile in parallel.
// Both run the flows of the working tree: those of the docs screenshots (`e2e/screenshot-flows/<app>.json`) and,
// if there is one, the longer list of `scripts/screenshots-<app>.json`, which are not checked in CI.
// The pages are isolated from external servers like the docs screenshots.
//
// `--only` takes the named screenshots of every app that has them.
// Writes `<out>/<app>/<name>.png` with the ref on the left and the working tree on the right, the single images in
// `<out>/<app>/base` and `<out>/<app>/current`, and an `index.html` that shows all pairs.

import {spawn, spawnSync} from 'node:child_process';
import {existsSync, mkdtempSync, symlinkSync} from 'node:fs';
import {mkdir, readFile, writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join, resolve} from 'node:path';
import {parseArgs} from 'node:util';
import {chromium} from '@playwright/test';
import {SCREENSHOT_APPS, SCREENSHOT_BROWSER, serveCommand} from '../e2e/screenshot-apps.ts';
import {isolatePage, runFlow} from '../e2e/screenshot-flows.ts';

/** The servers of the comparison run next to those of `just ui test-screenshots`, on these offsets of its ports. */
const BASE_PORT_OFFSET = 100;
const CURRENT_PORT_OFFSET = 200;

/** How long a dev server may take to compile the app before the comparison gives up. */
const SERVER_TIMEOUT_MS = 300_000;

const {values, positionals} = parseArgs({
    allowPositionals: true,
    options: {
        base: {type: 'string', default: 'main'},
        out: {type: 'string', default: 'screenshot-comparison'},
        only: {type: 'string'},
    },
});

const appNames = [...new Set(positionals)];
if (appNames.length === 0 || appNames.some((name) => !SCREENSHOT_APPS[name])) {
    console.error(`Usage: node scripts/compare-screenshots.mjs [--base REF] [--out DIR] [--only a,b] <${Object.keys(SCREENSHOT_APPS).join('|')}>...`);
    process.exit(2);
}

const uiDir = resolve(import.meta.dirname, '..');
const only = values.only ? new Set(values.only.split(',')) : undefined;

// a server that already runs on one of the ports would be compared instead of the tree
for (const name of appNames) {
    const {port} = SCREENSHOT_APPS[name];
    for (const serverPort of [port + BASE_PORT_OFFSET, port + CURRENT_PORT_OFFSET]) {
        if (await isServing(`http://localhost:${serverPort}/`)) {
            console.error(`Port ${serverPort} is in use. Stop the server that runs on it first.`);
            process.exit(1);
        }
    }
}

const servers = [];
let browser;
let worktree;
// `finally` does not run when the script is interrupted, but the servers run in their own process groups
for (const signal of ['SIGINT', 'SIGTERM']) {
    process.once(signal, async () => {
        await cleanUp();
        process.exit(signal === 'SIGINT' ? 130 : 143);
    });
}
try {
    worktree = addWorktree(values.base);
    symlinkSync(join(uiDir, 'node_modules'), join(worktree, 'ui', 'node_modules'), 'dir');

    const comparisons = appNames.map((name) => {
        const app = SCREENSHOT_APPS[name];
        return {
            name,
            baseUrl: startServer(app, join(worktree, 'ui'), app.port + BASE_PORT_OFFSET),
            currentUrl: startServer(app, uiDir, app.port + CURRENT_PORT_OFFSET),
        };
    });
    await Promise.all(comparisons.flatMap(({baseUrl, currentUrl}) => [waitForServer(baseUrl), waitForServer(currentUrl)]));
    browser = await chromium.launch();

    for (const comparison of comparisons) {
        await compareApp(comparison);
    }
} finally {
    await cleanUp();
}

/** Stops the browser and the servers and removes the worktree, once. */
async function cleanUp() {
    const currentBrowser = browser;
    const currentWorktree = worktree;
    browser = worktree = undefined;
    await currentBrowser?.close();
    for (const server of servers.splice(0)) {
        try {
            // the server runs in its own process group, which includes the processes that `ng` starts
            process.kill(-server.pid, 'SIGTERM');
        } catch {
            // already stopped
        }
    }
    if (currentWorktree) {
        spawnSync('git', ['worktree', 'remove', '--force', currentWorktree], {cwd: uiDir, stdio: 'inherit'});
    }
}

/** Takes the screenshots of one app with both trees and writes the pairs and their `index.html`. */
async function compareApp({name: appName, baseUrl, currentUrl}) {
    const outDir = resolve(values.out, appName);
    const flows = await readFlows(appName);
    const names = Object.keys(flows).filter((name) => !only || only.has(name));
    await mkdir(join(outDir, 'base'), {recursive: true});
    await mkdir(join(outDir, 'current'), {recursive: true});

    for (const name of names) {
        await screenshot(baseUrl, flows[name], name, join(outDir, 'base', `${name}.png`));
        await screenshot(currentUrl, flows[name], name, join(outDir, 'current', `${name}.png`));
        await composePair(outDir, name);
        console.log(join(outDir, `${name}.png`));
    }
    await writeIndex(outDir, appName, names);
    console.log(`Open ${join(outDir, 'index.html')} to see all pairs.`);
}

/** The flows of the docs screenshots, extended and overridden by those of `scripts/screenshots-<app>.json`. */
async function readFlows(appName) {
    const docsFlows = JSON.parse(await readFile(join(uiDir, 'e2e', 'screenshot-flows', `${appName}.json`), 'utf8'));
    const extraFile = join(uiDir, 'scripts', `screenshots-${appName}.json`);
    const extraFlows = existsSync(extraFile) ? JSON.parse(await readFile(extraFile, 'utf8')) : {};
    return {...docsFlows, ...extraFlows};
}

/** Checks out `ref` into a new temporary worktree. */
function addWorktree(ref) {
    const dir = mkdtempSync(join(tmpdir(), 'geoengine-compare-screenshots-'));
    const result = spawnSync('git', ['worktree', 'add', '--detach', dir, ref], {cwd: uiDir, stdio: 'inherit'});
    if (result.status !== 0) {
        throw new Error(`Cannot check out ${ref} into a worktree`);
    }
    return dir;
}

function startServer(app, dir, port) {
    const server = spawn(serveCommand(app, port), {cwd: dir, shell: true, detached: true, stdio: 'ignore'});
    servers.push(server);
    return `http://localhost:${port}/`;
}

async function isServing(url) {
    try {
        return (await fetch(url)).ok;
    } catch {
        return false;
    }
}

async function waitForServer(url) {
    const deadline = Date.now() + SERVER_TIMEOUT_MS;
    while (Date.now() < deadline) {
        if (servers.some((server) => server.exitCode !== null)) {
            throw new Error(`a dev server stopped before ${url} was ready`);
        }
        if (await isServing(url)) {
            return;
        }
        await new Promise((done) => setTimeout(done, 1000));
    }
    throw new Error(`${url} did not start within ${SERVER_TIMEOUT_MS / 1000} s`);
}

async function screenshot(url, flow, name, path) {
    const page = await browser.newPage(SCREENSHOT_BROWSER);
    try {
        const blockedRequests = await isolatePage(page, url);
        const {failures, mask} = await runFlow(page, url, flow);
        for (const problem of [...failures, ...blockedRequests.map((request) => `blocked request to ${request}`)]) {
            console.warn(`${name} (${url}): ${problem}`);
        }
        await page.evaluate(async () => {
            await document.fonts.ready;
        });
        await page.screenshot({path, animations: 'disabled', caret: 'hide', mask: [...mask]});
    } finally {
        await page.close();
    }
}

/** Puts both screenshots side by side, each with a caption, with the browser instead of an image library. */
async function composePair(outDir, name) {
    const {width, height} = SCREENSHOT_BROWSER.viewport;
    const captionHeight = 32;
    const image = async (side) => `data:image/png;base64,${(await readFile(join(outDir, side, `${name}.png`))).toString('base64')}`;
    const page = await browser.newPage({viewport: {width: 2 * width, height: height + captionHeight}, deviceScaleFactor: 1});
    try {
        await page.setContent(`
            <style>
                body { margin: 0; display: flex; font: 16px sans-serif; }
                figure { margin: 0; }
                figcaption { height: ${captionHeight}px; line-height: ${captionHeight}px; padding-left: 8px; background: #eee; }
                img { display: block; }
            </style>
            <figure><figcaption>${values.base}</figcaption><img src="${await image('base')}"></figure>
            <figure><figcaption>working tree</figcaption><img src="${await image('current')}"></figure>
        `);
        await page.screenshot({path: join(outDir, `${name}.png`)});
    } finally {
        await page.close();
    }
}

async function writeIndex(outDir, appName, names) {
    const sections = names.map((name) => `<h2>${name}</h2><img src="${name}.png" alt="${name}">`).join('\n');
    await writeFile(
        join(outDir, 'index.html'),
        `<!doctype html><title>${appName}: ${values.base} vs. working tree</title>
        <style>body { font-family: sans-serif; } img { max-width: 100%; border: 1px solid #ccc; }</style>
        <h1>${appName}: ${values.base} (left) vs. working tree (right)</h1>
        ${sections}`,
    );
}
