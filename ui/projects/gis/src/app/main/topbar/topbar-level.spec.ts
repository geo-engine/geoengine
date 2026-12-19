import {describe, expect, it} from 'vitest';
import {TopbarLevel, nextTopbarLevel} from './topbar-level';

describe('nextTopbarLevel', () => {
    it('keeps the level if the content fits', () => {
        expect(nextTopbarLevel(TopbarLevel.Labelled, 1440, 1200, new Map())).toBe(TopbarLevel.Labelled);
    });

    it('becomes more compact if the content overflows', () => {
        expect(nextTopbarLevel(TopbarLevel.Labelled, 1024, 1300, new Map())).toBe(TopbarLevel.SearchIcon);
        expect(nextTopbarLevel(TopbarLevel.SearchIcon, 800, 900, new Map())).toBe(TopbarLevel.Icons);
        expect(nextTopbarLevel(TopbarLevel.Icons, 400, 900, new Map())).toBe(TopbarLevel.Menu);
        expect(nextTopbarLevel(TopbarLevel.Menu, 400, 600, new Map())).toBe(TopbarLevel.Minimal);
    });

    it('stays at the most compact level', () => {
        expect(nextTopbarLevel(TopbarLevel.Minimal, 300, 400, new Map())).toBe(TopbarLevel.Minimal);
    });

    it('goes back once the top bar is as wide as the less compact level needed', () => {
        const requiredWidths = new Map([[TopbarLevel.Labelled, 1300]]);
        expect(nextTopbarLevel(TopbarLevel.SearchIcon, 1299, 1000, requiredWidths)).toBe(TopbarLevel.SearchIcon);
        expect(nextTopbarLevel(TopbarLevel.SearchIcon, 1300, 1000, requiredWidths)).toBe(TopbarLevel.Labelled);
    });
});
