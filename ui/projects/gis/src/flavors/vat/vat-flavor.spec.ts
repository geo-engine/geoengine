import {TestBed} from '@angular/core/testing';
import {MatDialog} from '@angular/material/dialog';
import {ActivatedRoute, convertToParamMap, Params} from '@angular/router';
import {of} from 'rxjs';
import {describe, expect, it, vi} from 'vitest';
import {LayersService, UserService} from '@geoengine/common';
import {GfBioCollectionDialogComponent} from './gfbio-collection/gfbio-collection-dialog.component';
import {SplashDialogComponent} from './splash-dialog/splash-dialog.component';
import {APP_FLAVOR, VatConfig} from './vat-flavor';

describe('VAT flavor', () => {
    function initialize(
        queryParams: Params,
        splashSetting: string | null,
        config: VatConfig = APP_FLAVOR.flavorConfigDefaults,
    ): {open: ReturnType<typeof vi.fn>; getLayerCollectionItems: ReturnType<typeof vi.fn>} {
        const open = vi.fn();
        const getLayerCollectionItems = vi.fn().mockResolvedValue({items: []});

        TestBed.configureTestingModule({
            providers: [
                {provide: ActivatedRoute, useValue: {queryParamMap: of(convertToParamMap(queryParams))}},
                {provide: MatDialog, useValue: {open}},
                {provide: LayersService, useValue: {getLayerCollectionItems}},
                {provide: UserService, useValue: {getSettingFromLocalStorage: vi.fn().mockReturnValue(splashSetting)}},
            ],
        });

        const initializeFlavor = APP_FLAVOR.initialize;
        expect(initializeFlavor).toBeDefined();
        TestBed.runInInjectionContext(() => initializeFlavor?.(config));

        return {open, getLayerCollectionItems};
    }

    it('opens the GFBio collection of the query parameter', async () => {
        const {open, getLayerCollectionItems} = initialize({collectionId: 'abc'}, null);

        await vi.waitFor(() => expect(open).toHaveBeenCalledOnce());
        expect(getLayerCollectionItems).toHaveBeenCalledWith('f64e2d5b-3b80-476a-83f5-c330956b2909', 'collections/abc');
        expect(open).toHaveBeenCalledWith(GfBioCollectionDialogComponent, {data: {result: {items: []}}});
    });

    it('opens the GFBio collection from the data connector of the configuration', async () => {
        const {open, getLayerCollectionItems} = initialize({collectionId: 'abc'}, null, {
            GFBIO_COLLECTIONS: {DATA_CONNECTOR_ID: 'other-id'},
        });

        await vi.waitFor(() => expect(open).toHaveBeenCalledOnce());
        expect(getLayerCollectionItems).toHaveBeenCalledWith('other-id', 'collections/abc');
    });

    it('shows the splash dialog without a collection', async () => {
        const {open, getLayerCollectionItems} = initialize({}, null);

        await vi.waitFor(() => expect(open).toHaveBeenCalledOnce());
        expect(open).toHaveBeenCalledWith(SplashDialogComponent, {});
        expect(getLayerCollectionItems).not.toHaveBeenCalled();
    });

    it('does not show the splash dialog if the user turned it off', async () => {
        const {open} = initialize({}, 'false');

        // let the query parameters be handled
        await new Promise((resolve) => setTimeout(resolve));
        expect(open).not.toHaveBeenCalled();
    });

    it('hides the tasks and adds a help button', () => {
        expect(APP_FLAVOR.configDefaults).toMatchObject({COMPONENTS: {TASKS: {AVAILABLE: false}}});
        expect(APP_FLAVOR.additionalNavigationButtons.map((button) => button.tooltip)).toEqual(['Help']);
    });
});
