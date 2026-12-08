// Sets the `<title>` of a built `index.html`, e.g. for a flavor of the GIS, which shares the `index.html` of the GIS.
// The app sets the title of its configuration (`BRANDING.PAGE_TITLE`) once it runs; this one is shown until then,
// and to clients that don't run JavaScript, e.g. link previews.
//
// Usage: node scripts/set-page-title.mjs <index.html> <title>

import {readFile, writeFile} from 'node:fs/promises';

const [file, title] = process.argv.slice(2);
if (!file || !title) {
    console.error('Usage: node scripts/set-page-title.mjs <index.html> <title>');
    process.exit(1);
}

const escaped = title.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
const html = await readFile(file, 'utf8');
const pattern = /<title>[^<]*<\/title>/;
if (!pattern.test(html)) {
    console.error(`No <title> in ${file}`);
    process.exit(1);
}
await writeFile(file, html.replace(pattern, `<title>${escaped}</title>`));
