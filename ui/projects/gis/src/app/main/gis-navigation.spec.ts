import {ApplicationRef, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {beforeEach, describe, expect, it, vi} from 'vitest';
import {LayerCollection} from '@geoengine/api-client';
import {LayersService, UserService} from '@geoengine/common';
import {DEFAULT_CORE_CONFIG, LayoutService, NavigationButton, ProjectService, TaskListComponent} from '@geoengine/core';
import {AppConfig} from '../app-config.service';
import {GisNavigation, gisNavigation} from './gis-navigation';

describe('the navigation of the GIS', () => {
    const sessionToken = signal<string | undefined>(undefined);
    const projectName = signal<string | undefined>(undefined);

    let getRootLayerCollectionItems: ReturnType<typeof vi.fn>;

    beforeEach(() => {
        sessionToken.set(undefined);
        projectName.set(undefined);
        // one page of root collections, then an empty one
        getRootLayerCollectionItems = vi.fn((offset: number) =>
            Promise.resolve({
                items: offset === 0 ? [{id: {providerId: 'p', collectionId: 'c'}, name: 'Collection'}] : [],
            } as LayerCollection),
        );
    });

    function navigation(tasks = true): GisNavigation {
        TestBed.configureTestingModule({
            providers: [
                {
                    provide: AppConfig,
                    useValue: {...DEFAULT_CORE_CONFIG, COMPONENTS: {TASKS: {AVAILABLE: tasks}}},
                },
                {provide: UserService, useValue: {sessionToken, isGuestUser: signal(true)}},
                {provide: LayersService, useValue: {getRootLayerCollectionItems}},
                {provide: ProjectService, useValue: {name: projectName}},
                {provide: LayoutService, useValue: {}},
            ],
        });
        return TestBed.runInInjectionContext(() => gisNavigation());
    }

    async function settle(): Promise<void> {
        await TestBed.inject(ApplicationRef).whenStable();
    }

    function dataButton(nav: GisNavigation): NavigationButton {
        return nav.toolButtons()[0];
    }

    it('shows a loading data button until the collections of the session are loaded, and loads them again for a new session', async () => {
        const nav = navigation();
        await settle();

        expect(dataButton(nav).icon.type).toBe('loading');
        expect(getRootLayerCollectionItems).not.toHaveBeenCalled();

        sessionToken.set('first session');
        await settle();

        expect(nav.addDataConfig()).toBeDefined();
        expect(dataButton(nav).icon).toEqual({type: 'icon', name: 'add_circle'});
        expect(getRootLayerCollectionItems).toHaveBeenCalledTimes(2);

        sessionToken.set('second session');
        expect(dataButton(nav).icon.type).toBe('loading');
        await settle();

        expect(dataButton(nav).icon.type).toBe('icon');
        expect(getRootLayerCollectionItems).toHaveBeenCalledTimes(4);
    });

    it('offers the tasks only if the configuration makes them available', () => {
        const hasTasks = (nav: GisNavigation): boolean =>
            nav.utilityButtons.some((button) => button.panelConfig?.component === TaskListComponent);

        expect(hasTasks(navigation(true))).toBe(true);
        TestBed.resetTestingModule();
        expect(hasTasks(navigation(false))).toBe(false);
    });

    it('names the project in the tooltip of the workspace', () => {
        const tooltip = navigation().accountButtons[0].tooltip;
        const text = (): string => (typeof tooltip === 'string' ? tooltip : tooltip());

        expect(text()).toBe('Workspace');
        projectName.set('Ports');
        expect(text()).toBe('Workspace: Ports');
    });
});
