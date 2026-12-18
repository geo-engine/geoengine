import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {addCitationToMapImage, goldenRatioSides} from './map-image-export';

const MAP_IMAGE = 'data:image/png;base64,raw';
const LOGO_URL = 'assets/logo.svg';
const BROKEN_LOGO_URL = 'assets/broken.svg';

/** The natural sizes of the mocked images by their `src`. */
const IMAGE_SIZES: Record<string, [number, number]> = {
    [MAP_IMAGE]: [800, 600],
    [LOGO_URL]: [400, 100],
};

/** Mocks the canvas and `Image`, and returns the spies of the drawing calls. */
function mockCanvas(): {
    fillText: ReturnType<typeof vi.fn>;
    roundRect: ReturnType<typeof vi.fn>;
    fill: ReturnType<typeof vi.fn>;
    drawImage: ReturnType<typeof vi.fn>;
} {
    const fillText = vi.fn();
    const roundRect = vi.fn();
    const fill = vi.fn();
    const drawImage = vi.fn();
    const measureText = vi.fn((value: string) => ({width: value.length * 10}));

    const canvas = {
        width: 0,
        height: 0,
        getContext: vi.fn(() => ({
            drawImage,
            fillText,
            measureText,
            font: '',
            fillStyle: '',
            textBaseline: '',
            beginPath: vi.fn(),
            roundRect,
            fill,
        })),
        toDataURL: vi.fn(() => 'data:image/png;base64,captioned'),
    };

    const originalCreateElement = document.createElement.bind(document);
    vi.spyOn(document, 'createElement').mockImplementation((tagName: string, options?: ElementCreationOptions) => {
        if (tagName === 'canvas') {
            return canvas as unknown as HTMLCanvasElement;
        }

        return originalCreateElement(tagName, options);
    });

    class MockImage {
        public naturalWidth = 0;
        public naturalHeight = 0;
        public onload: (() => void) | null = null;
        public onerror: (() => void) | null = null;
        private _src = '';

        set src(value: string) {
            this._src = value;
            const size = IMAGE_SIZES[value];
            if (!size) {
                this.onerror?.();
                return;
            }
            [this.naturalWidth, this.naturalHeight] = size;
            this.onload?.();
        }

        get src(): string {
            return this._src;
        }
    }

    vi.stubGlobal('Image', MockImage);

    return {fillText, roundRect, fill, drawImage};
}

describe('addCitationToMapImage', () => {
    beforeEach(() => {
        vi.restoreAllMocks();
    });

    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('adds the selected data source citation to the exported PNG', async () => {
        const {fillText, roundRect, fill, drawImage} = mockCanvas();

        const result = await addCitationToMapImage(MAP_IMAGE, 'Copernicus Sentinel data [Year]');

        expect(result).toBe('data:image/png;base64,captioned');
        expect(drawImage).toHaveBeenCalledTimes(1);
        expect(fillText).toHaveBeenCalledWith(
            'Copernicus Sentinel data [Year]',
            expect.any(Number),
            expect.any(Number),
            expect.any(Number),
        );
        // the box ends in the bottom right corner of the 800×600 image
        const [boxX, boxY, boxWidth, boxHeight] = roundRect.mock.calls[0] as number[];
        expect(boxX + boxWidth).toBeCloseTo(800);
        expect(boxY + boxHeight).toBeCloseTo(600);
        expect(fill.mock.invocationCallOrder[0]).toBeLessThan(fillText.mock.invocationCallOrder[0]);
    });

    it('draws the logo left of the citation inside the box', async () => {
        const {fillText, roundRect, fill, drawImage} = mockCanvas();

        await addCitationToMapImage(MAP_IMAGE, 'Copernicus Sentinel data [Year]', LOGO_URL);

        const [boxX, boxY, boxWidth, boxHeight] = roundRect.mock.calls[0] as number[];
        expect(boxX + boxWidth).toBeCloseTo(800);
        expect(boxY + boxHeight).toBeCloseTo(600);

        expect(drawImage).toHaveBeenCalledTimes(2);
        const [, logoX, logoY, logoWidth, logoHeight] = drawImage.mock.calls[1] as [unknown, number, number, number, number];
        // the logo keeps its aspect ratio and lies inside the box, over its background
        expect(logoWidth / logoHeight).toBeCloseTo(4);
        expect(logoX).toBeGreaterThan(boxX);
        expect(logoY).toBeGreaterThan(boxY);
        expect(logoY + logoHeight).toBeLessThan(boxY + boxHeight);
        expect(fill.mock.invocationCallOrder[0]).toBeLessThan(drawImage.mock.invocationCallOrder[1]);
        // the text starts right of the logo
        const [, textX] = fillText.mock.calls[0] as [string, number];
        expect(textX).toBeGreaterThan(logoX + logoWidth);
    });

    it('draws the citation without the logo if the logo fails to load', async () => {
        const {fillText, roundRect, drawImage} = mockCanvas();

        const result = await addCitationToMapImage(MAP_IMAGE, 'Copernicus Sentinel data [Year]', BROKEN_LOGO_URL);

        expect(result).toBe('data:image/png;base64,captioned');
        expect(drawImage).toHaveBeenCalledTimes(1);
        expect(roundRect).toHaveBeenCalledTimes(1);
        expect(fillText).toHaveBeenCalledTimes(1);
    });

    it('draws the logo if there is no citation', async () => {
        const {fillText, roundRect, drawImage} = mockCanvas();

        const result = await addCitationToMapImage(MAP_IMAGE, '', LOGO_URL);

        expect(result).toBe('data:image/png;base64,captioned');
        expect(roundRect).toHaveBeenCalledTimes(1);
        expect(drawImage).toHaveBeenCalledTimes(2);
        expect(fillText).not.toHaveBeenCalled();
    });

    it('returns the map image unchanged without citation and logo', async () => {
        mockCanvas();

        expect(await addCitationToMapImage(MAP_IMAGE, '')).toBe(MAP_IMAGE);
        expect(await addCitationToMapImage(MAP_IMAGE, '', BROKEN_LOGO_URL)).toBe(MAP_IMAGE);
    });
});

describe('goldenRatioSides', () => {
    it('calculates golden ratio sides', () => {
        const totalWidth = 1000;
        const [a, b] = goldenRatioSides(totalWidth);
        expect(a + b).toBeCloseTo(totalWidth);
        expect(a).toBeGreaterThan(b);
        expect(a / b).toBeCloseTo((1 + Math.sqrt(5)) / 2, 5);
    });
});
