/**
 * The attribution of a basemap (`ATTRIBUTION` in the config) may contain HTML, e.g., a link to the license.
 * The map renders it as HTML, the layer list needs its text or HTML that is safe for `[innerHTML]`.
 */

/** The text of `attribution` without its HTML tags, for places that show one line of text, e.g., a tooltip */
export function attributionText(attribution: string): string {
    const body = parseAttribution(attribution);
    return (body.textContent ?? '').replace(/\s+/g, ' ').trim();
}

/**
 * `attribution` as HTML whose links open in a new tab, so that they do not leave the app.
 * Bind it with `[innerHTML]`, which removes unsafe markup.
 */
export function attributionHtml(attribution: string): string {
    const body = parseAttribution(attribution);
    for (const link of Array.from(body.querySelectorAll('a'))) {
        link.target = '_blank';
        link.rel = 'noopener noreferrer';
    }
    return body.innerHTML;
}

/** `DOMParser` neither runs scripts nor loads resources of the parsed document */
function parseAttribution(attribution: string): HTMLElement {
    return new DOMParser().parseFromString(attribution, 'text/html').body;
}
