import {signal, WritableSignal} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {beforeEach, describe, expect, it} from 'vitest';
import {DataSourceNavigation} from '../app-config-structure';
import {APP_CONFIG_DEFAULTS, AppConfig} from '../app-config.service';
import {DataSourceNavigationComponent} from './data-source-navigation.component';
import type {DataSourceCategory, DataSourceDefinition} from './data-sources';
import {EOdysseyLayerService} from './layers.service';

function sources(count: number): DataSourceDefinition[] {
    return Array.from({length: count}, (_, index) => ({key: `source-${index}`, name: `Source ${index}`, variants: [], citation: ''}));
}

describe('DataSourceNavigationComponent', () => {
    let fixture: ComponentFixture<DataSourceNavigationComponent>;
    let categories: WritableSignal<DataSourceCategory[]>;
    let selectedDataSource: WritableSignal<DataSourceDefinition | undefined>;

    async function render(sourceCount: number, navigation: Partial<DataSourceNavigation> = {}): Promise<void> {
        const category: DataSourceCategory = {key: 'clms', name: 'CLMS', sources: sources(sourceCount)};
        categories = signal([category]);
        selectedDataSource = signal(undefined);

        await TestBed.configureTestingModule({
            imports: [DataSourceNavigationComponent],
            providers: [
                {
                    provide: EOdysseyLayerService,
                    useValue: {
                        categories,
                        selectedCategory: signal(category),
                        selectedDataSource,
                        catalogueLoading: signal(false),
                        setSelectedCategory: (): void => undefined,
                        setSelectedDataSource: (): void => undefined,
                    },
                },
                {
                    provide: AppConfig,
                    useValue: {DATA_SOURCE_NAVIGATION: {...APP_CONFIG_DEFAULTS.DATA_SOURCE_NAVIGATION, ...navigation}},
                },
            ],
        }).compileComponents();

        fixture = TestBed.createComponent(DataSourceNavigationComponent);
        fixture.detectChanges();
        await fixture.whenStable();
    }

    function host(): HTMLElement {
        return fixture.nativeElement as HTMLElement;
    }

    function optionNames(): string[] {
        return Array.from(host().querySelectorAll('mat-list-option')).map((option) => option.textContent.trim());
    }

    function toggleButton(): HTMLButtonElement | null {
        return host().querySelector<HTMLButtonElement>('button.toggle-sources');
    }

    async function clickToggle(): Promise<void> {
        toggleButton()?.click();
        TestBed.tick();
        await fixture.whenStable();
    }

    beforeEach(() => {
        TestBed.resetTestingModule();
    });

    it('shows short lists completely without a button', async () => {
        await render(7);

        expect(optionNames()).toHaveLength(7);
        expect(toggleButton()).toBeNull();
    });

    it('shortens long lists and expands and collapses them with the button', async () => {
        await render(8);

        expect(optionNames()).toEqual(['Source 0', 'Source 1', 'Source 2', 'Source 3', 'Source 4']);
        expect(toggleButton()?.textContent).toContain('Show all 8');
        expect(toggleButton()?.getAttribute('aria-expanded')).toBe('false');
        expect(toggleButton()?.getAttribute('aria-controls')).toBe(host().querySelector('mat-selection-list')?.id);

        await clickToggle();

        expect(optionNames()).toHaveLength(8);
        expect(toggleButton()?.textContent).toContain('Show fewer');
        expect(toggleButton()?.getAttribute('aria-expanded')).toBe('true');
        expect(document.activeElement?.textContent.trim()).toBe('Source 5');

        await clickToggle();

        expect(optionNames()).toHaveLength(5);
        expect(toggleButton()?.textContent).toContain('Show all 8');
    });

    it('keeps the list expanded while a data source beyond the shortened list is selected', async () => {
        await render(10);

        selectedDataSource.set(categories()[0].sources[7]);
        fixture.detectChanges();
        await fixture.whenStable();

        expect(optionNames()).toHaveLength(10);
        expect(toggleButton()).toBeNull();
    });

    it('uses the limits of the config', async () => {
        await render(4, {VISIBLE_SOURCES: 2, MIN_HIDDEN_SOURCES: 2});

        expect(optionNames()).toEqual(['Source 0', 'Source 1']);
        expect(toggleButton()?.textContent).toContain('Show all 4');
    });
});
