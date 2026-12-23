import {TestBed} from '@angular/core/testing';
import {beforeEach, describe, expect, it, vi} from 'vitest';
import {NotificationService} from '@geoengine/common';
import {MapContainerComponent} from '../map-container/map-container.component';
import {mapImageDownload, mapImageFilename} from './map-image';

describe('mapImageFilename', () => {
    it('combines the date of the time and the name', () => {
        expect(mapImageFilename('2014-04-01T12:00:00.000Z', 'Vegetation Hessen 2024')).toBe('2014-04-01_Vegetation_Hessen_2024.png');
    });

    it('falls back to a name without a usable one', () => {
        expect(mapImageFilename('2014-04-01T12:00:00.000Z', undefined)).toBe('2014-04-01_map.png');
        expect(mapImageFilename('2014-04-01T12:00:00.000Z', '???')).toBe('2014-04-01_map.png');
        expect(mapImageFilename('2014-04-01T12:00:00.000Z', '', 'eodyssey-map')).toBe('2014-04-01_eodyssey-map.png');
    });

    it('collapses runs of separators and trims them', () => {
        expect(mapImageFilename('2014-04-01T12:00:00.000Z', '__My  __ Project__')).toBe('2014-04-01_My_Project.png');
        expect(mapImageFilename('2014-04-01T12:00:00.000Z', `a${'_'.repeat(100_000)}b`)).toBe('2014-04-01_a_b.png');
    });
});

describe('mapImageDownload', () => {
    let notificationService: {errorOf: ReturnType<typeof vi.fn>};

    beforeEach(() => {
        notificationService = {errorOf: vi.fn()};
        TestBed.configureTestingModule({providers: [{provide: NotificationService, useValue: notificationService}]});
    });

    function mapWithImage(mapAsImage: () => Promise<string>): MapContainerComponent {
        return {mapAsImage} as unknown as MapContainerComponent;
    }

    it('downloads the decorated image of the map and is loading meanwhile', async () => {
        const download = TestBed.runInInjectionContext(() => mapImageDownload());
        const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => undefined);
        let resolveImage: (image: string) => void = () => undefined;
        const map = mapWithImage(() => new Promise((resolve) => (resolveImage = resolve)));

        const downloading = download.download(map, 'map.png', (image) => Promise.resolve(`${image}+citation`));
        expect(download.loading()).toBe(true);
        resolveImage('data:image/png;base64,raw');
        await downloading;

        expect(download.loading()).toBe(false);
        const link = click.mock.contexts[0] as HTMLAnchorElement;
        expect(link.download).toBe('map.png');
        expect(link.href).toBe('data:image/png;base64,raw+citation');
    });

    it('creates one image at a time', async () => {
        const download = TestBed.runInInjectionContext(() => mapImageDownload());
        const mapAsImage = vi.fn(() => new Promise<string>(() => undefined));
        const map = mapWithImage(mapAsImage);

        void download.download(map, 'map.png');
        await download.download(map, 'map.png');

        expect(mapAsImage).toHaveBeenCalledTimes(1);
    });

    it('notifies the user if the image cannot be created', async () => {
        const download = TestBed.runInInjectionContext(() => mapImageDownload());

        await download.download(
            mapWithImage(() => Promise.reject(new Error('tainted canvas'))),
            'map.png',
        );

        expect(notificationService.errorOf).toHaveBeenCalledWith(
            new Error('tainted canvas'),
            'Unknown error',
            'The map image could not be created',
        );
        expect(download.loading()).toBe(false);
    });
});
