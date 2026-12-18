import {TestBed} from '@angular/core/testing';
import {describe, expect, it, vi} from 'vitest';
import {LayerCollection} from '@geoengine/api-client';
import {LayersService} from '../layers.service';
import {LayerCollectionListComponent} from './layer-collection-list.component';

describe('LayerCollectionListComponent', () => {
    const collection: LayerCollection = {
        id: {providerId: 'b9e0e7c2-4f2a-4e3d-9c8a-2e7f5b1a6d3f', collectionId: 'type=projects'},
        name: 'WildLIVE! Projects',
        description: 'Access to the WildLIVE! portal as alice.',
        items: [],
        properties: [],
    };

    const getLayerCollectionItems = vi.fn().mockResolvedValue(collection);

    function createList(showDescription: boolean): ReturnType<typeof TestBed.createComponent<LayerCollectionListComponent>> {
        getLayerCollectionItems.mockClear();
        TestBed.configureTestingModule({
            providers: [
                {
                    provide: LayersService,
                    useValue: {
                        getLayerCollectionItems,
                        getRootLayerCollectionItems: vi.fn().mockResolvedValue({...collection, description: 'Root'}),
                    },
                },
            ],
        });

        const fixture = TestBed.createComponent(LayerCollectionListComponent);
        fixture.componentRef.setInput('collection', collection.id);
        fixture.componentRef.setInput('showDescription', showDescription);
        fixture.detectChanges();

        return fixture;
    }

    function shownDescription(fixture: ReturnType<typeof TestBed.createComponent<LayerCollectionListComponent>>): string | undefined {
        fixture.detectChanges();
        return (fixture.nativeElement as HTMLElement).querySelector('.collection-description')?.textContent?.trim();
    }

    it('shows the description of the collection', async () => {
        const fixture = createList(true);

        await vi.waitFor(() => expect(shownDescription(fixture)).toEqual('Access to the WildLIVE! portal as alice.'));
    });

    it('expands and collapses a long description', async () => {
        const fixture = createList(true);
        await vi.waitFor(() => expect(shownDescription(fixture)).toContain('alice'));

        const element = fixture.nativeElement as HTMLElement;
        expect(element.querySelector('.toggle')).toBeNull();

        // jsdom does not lay out the text, so tell the list what the browser measures for a long one
        fixture.componentInstance.descriptionOverflows.set(true);
        fixture.detectChanges();

        const toggle = (): HTMLButtonElement => element.querySelector<HTMLButtonElement>('.toggle')!;
        expect(toggle().textContent?.trim()).toEqual('More');
        expect(toggle().getAttribute('aria-expanded')).toEqual('false');
        expect(element.querySelector('.collection-description')?.classList).toContain('overflows');

        toggle().click();
        fixture.detectChanges();

        expect(toggle().textContent?.trim()).toEqual('Less');
        expect(toggle().getAttribute('aria-expanded')).toEqual('true');
        expect(element.querySelector('.collection-description')?.classList).toContain('expanded');
        expect(element.querySelector('.collection-description')?.classList).not.toContain('overflows');

        toggle().click();
        fixture.detectChanges();

        expect(toggle().textContent?.trim()).toEqual('More');
    });

    it('hides the description unless asked to show it', async () => {
        const fixture = createList(false);

        await vi.waitFor(() => expect(getLayerCollectionItems).toHaveBeenCalled());

        expect(shownDescription(fixture)).toBeUndefined();
    });
});
