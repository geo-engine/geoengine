import {TestBed} from '@angular/core/testing';
import {MatDialog} from '@angular/material/dialog';
import {ActivatedRoute, convertToParamMap, Params} from '@angular/router';
import {of} from 'rxjs';
import {describe, expect, it, vi} from 'vitest';
import {LayersService, NotificationService, UserService} from '@geoengine/common';
import {GfBioCollectionDialogComponent} from './gfbio-collection/gfbio-collection-dialog.component';
import {SplashDialogComponent} from './splash-dialog/splash-dialog.component';
import {APP_FLAVOR, VatConfig} from './vat-flavor';

describe('VAT flavor', () => {
    function initialize(
        queryParams: Params,
        splashSetting: string | null,
        config: VatConfig = APP_FLAVOR.flavorConfigDefaults,
        getLayerCollectionItems: ReturnType<typeof vi.fn> = vi.fn().mockResolvedValue({items: []}),
    ): {open: ReturnType<typeof vi.fn>; getLayerCollectionItems: ReturnType<typeof vi.fn>; error: ReturnType<typeof vi.fn>} {
        const open = vi.fn();
        const error = vi.fn();

        TestBed.configureTestingModule({
            providers: [
                {provide: ActivatedRoute, useValue: {queryParamMap: of(convertToParamMap(queryParams))}},
                {provide: MatDialog, useValue: {open}},
                {provide: LayersService, useValue: {getLayerCollectionItems}},
                {provide: UserService, useValue: {getSettingFromLocalStorage: vi.fn().mockReturnValue(splashSetting)}},
                {provide: NotificationService, useValue: {error}},
            ],
        });

        const initializeFlavor = APP_FLAVOR.initialize;
        expect(initializeFlavor).toBeDefined();
        TestBed.runInInjectionContext(() => initializeFlavor?.(config));
        expect(open).not.toHaveBeenCalled(); // the dialogs wait for the view to be rendered
        TestBed.tick();

        return {open, getLayerCollectionItems, error};
    }

    it('opens the GFBio collection of the query parameter', async () => {
        const {open, getLayerCollectionItems} = initialize({collectionId: 'abc'}, null);

        await vi.waitFor(() => expect(open).toHaveBeenCalledOnce());
        expect(getLayerCollectionItems).toHaveBeenCalledWith('f64e2d5b-3b80-476a-83f5-c330956b2909', 'collections/abc');
        expect(open).toHaveBeenCalledWith(GfBioCollectionDialogComponent, {data: {result: {items: []}}, maxWidth: '80vw'});
    });

    it('opens the GFBio collection from the data connector of the configuration', async () => {
        const {open, getLayerCollectionItems} = initialize({collectionId: 'abc'}, null, {
            GFBIO_COLLECTIONS: {DATA_CONNECTOR_ID: 'other-id'},
        });

        await vi.waitFor(() => expect(open).toHaveBeenCalledOnce());
        expect(getLayerCollectionItems).toHaveBeenCalledWith('other-id', 'collections/abc');
    });

    it('shows an error if the GFBio collection cannot be loaded', async () => {
        const failingRequest = vi.fn().mockRejectedValue(new Error('not found'));
        const {open, error} = initialize({collectionId: 'abc'}, null, APP_FLAVOR.flavorConfigDefaults, failingRequest);

        await vi.waitFor(() => expect(error).toHaveBeenCalledOnce());
        expect(error).toHaveBeenCalledWith('Could not open the GFBio collection abc: not found');
        expect(open).not.toHaveBeenCalled();
    });

    it('shows the splash dialog without a collection', async () => {
        const {open, getLayerCollectionItems} = initialize({}, null);

        await vi.waitFor(() => expect(open).toHaveBeenCalledOnce());
        expect(open).toHaveBeenCalledWith(SplashDialogComponent, {maxWidth: '80vw'});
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
