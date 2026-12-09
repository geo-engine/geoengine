import {afterNextRender, ChangeDetectionStrategy, Component, computed, ElementRef, inject, Injector, signal} from '@angular/core';
import {MatButtonModule} from '@angular/material/button';
import {MatExpansionModule} from '@angular/material/expansion';
import {MatIconModule} from '@angular/material/icon';
import {MatListModule} from '@angular/material/list';
import {MatTooltipModule} from '@angular/material/tooltip';
import {AppConfig} from '../app-config.service';
import type {DataSourceCategory, DataSourceDefinition} from './data-sources';
import {EOdysseyLayerService} from './layers.service';

/** What the button below a long list of data sources does, if it is shown. */
export type SourceListToggle = 'showAll' | 'showFewer';

/** A category with the data sources its list shows. */
export interface NavigationCategory {
    readonly category: DataSourceCategory;
    readonly visibleSources: readonly DataSourceDefinition[];
    readonly toggle: SourceListToggle | undefined;
}

@Component({
    selector: 'geoengine-data-source-navigation',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatButtonModule, MatExpansionModule, MatIconModule, MatListModule, MatTooltipModule],
    template: `
        <mat-accordion displayMode="flat" [multi]="false" [attr.aria-busy]="layers.catalogueLoading()">
            @for (entry of navigationCategories(); track entry.category.key) {
                @let category = entry.category;
                @let listId = 'geoengine-data-source-list-' + $index;
                <mat-expansion-panel
                    [expanded]="layers.selectedCategory()?.key === category.key"
                    (opened)="layers.setSelectedCategory(category.key)"
                >
                    <mat-expansion-panel-header>
                        <mat-panel-title>{{ category.name }}</mat-panel-title>
                    </mat-expansion-panel-header>
                    <mat-selection-list
                        [id]="listId"
                        color="primary"
                        [multiple]="false"
                        [attr.aria-label]="category.name + ' data sources'"
                        (selectionChange)="selectSource($event.options)"
                    >
                        @for (source of entry.visibleSources; track source.key) {
                            <!-- options added by "Show all" have no tabindex otherwise, so they could not get the focus -->
                            <mat-list-option
                                tabindex="-1"
                                [value]="source.key"
                                [selected]="layers.selectedDataSource()?.key === source.key"
                                [matTooltip]="source.name"
                            >
                                <span matListItemTitle>{{ source.name }}</span>
                            </mat-list-option>
                        }
                    </mat-selection-list>
                    @if (entry.toggle) {
                        <button
                            mat-button
                            type="button"
                            class="toggle-sources"
                            [attr.aria-expanded]="entry.toggle === 'showFewer'"
                            [attr.aria-controls]="listId"
                            (click)="toggleSources(category.key, listId)"
                        >
                            <mat-icon>{{ entry.toggle === 'showAll' ? 'expand_more' : 'expand_less' }}</mat-icon>
                            {{ entry.toggle === 'showAll' ? 'Show all ' + category.sources.length : 'Show fewer' }}
                        </button>
                    }
                    @if (!category.sources.length) {
                        <p role="status">No data sources are available in this category.</p>
                    }
                </mat-expansion-panel>
            }
        </mat-accordion>
    `,
    styles: `
        :host {
            display: block;
            min-width: 0;
        }

        mat-accordion {
            display: block;
            overflow: hidden;
            border: 1px solid var(--geoengine-divider-color);
            border-radius: 0.5rem;

            --mat-expansion-container-shape: 0;
            --mat-expansion-container-elevation-shadow: none;
            --mat-expansion-header-collapsed-state-height: 48px;
            --mat-expansion-header-expanded-state-height: 48px;
            --mat-expansion-header-hover-state-layer-color: color-mix(
                in srgb,
                var(--geoengine-primary-color) 8%,
                var(--geoengine-card-background-color)
            );
            --mat-expansion-header-focus-state-layer-color: color-mix(
                in srgb,
                var(--geoengine-primary-color) 10%,
                var(--geoengine-card-background-color)
            );
        }

        mat-expansion-panel + mat-expansion-panel {
            border-top: 1px solid var(--geoengine-divider-color);
        }

        mat-expansion-panel-header {
            padding: 0 0.75rem;
            background: color-mix(in srgb, var(--geoengine-primary-color) 4%, var(--geoengine-card-background-color));

            &.mat-expanded {
                border-bottom: 1px solid var(--geoengine-divider-color);
                box-shadow: inset 3px 0 var(--geoengine-primary-color);

                --mat-expansion-header-text-color: var(--geoengine-primary-color);
                --mat-expansion-header-indicator-color: var(--geoengine-primary-color);
            }

            &.mat-expanded,
            &.mat-expanded:hover,
            &.mat-expanded:focus {
                background: color-mix(in srgb, var(--geoengine-primary-color) 12%, var(--geoengine-card-background-color));
            }

            &:focus-visible {
                outline: 2px solid var(--geoengine-primary-color);
                outline-offset: -3px;
            }
        }

        mat-panel-title {
            font-size: 0.85rem;
            font-weight: 600;
        }

        mat-selection-list {
            padding: 0;
        }

        mat-list-option {
            height: auto;
            min-height: 3rem;
            border-radius: 0.25rem;
            padding: 0.5rem;
            --mat-list-list-item-label-text-size: 0.85rem;
            --mat-list-list-item-label-text-line-height: 1.5;

            &[aria-selected='true'] {
                background: color-mix(in srgb, var(--geoengine-primary-color) 7%, var(--geoengine-card-background-color));
            }

            &:focus-visible {
                outline: 2px solid var(--geoengine-primary-color);
                outline-offset: -2px;
            }

            span {
                display: -webkit-box !important;
                -webkit-line-clamp: 2;
                -webkit-box-orient: vertical;
                overflow: hidden;
                white-space: normal !important;
            }
        }

        .toggle-sources {
            width: 100%;
            justify-content: flex-start;
            padding-inline: 0.5rem;
            font-size: 0.85rem;
            --mat-button-text-label-text-color: var(--geoengine-primary-color);

            &:focus-visible {
                outline: 2px solid var(--geoengine-primary-color);
                outline-offset: -2px;
            }
        }

        p {
            margin: 0;
            padding: 0.5rem;
            font-size: 0.85rem;
            color: var(--geoengine-foreground-secondary-text-color);
        }

        :host ::ng-deep .mat-expansion-panel-body {
            padding: 0.25rem;
        }

        :host ::ng-deep mat-list-option .mdc-list-item__end {
            margin-inline-start: 0.5rem;
            margin-inline-end: 0.25rem;
        }

        :host ::ng-deep mat-list-option .mdc-radio {
            padding: 0;
        }
    `,
})
export class DataSourceNavigationComponent {
    readonly layers = inject(EOdysseyLayerService);
    private readonly config = inject(AppConfig);
    private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
    private readonly injector = inject(Injector);

    /** The keys of the categories whose long list of data sources the user expanded. */
    private readonly expandedCategories = signal<ReadonlySet<string>>(new Set());

    readonly navigationCategories = computed<NavigationCategory[]>(() => {
        const {VISIBLE_SOURCES, MIN_HIDDEN_SOURCES} = this.config.DATA_SOURCE_NAVIGATION;
        const expandedCategories = this.expandedCategories();
        const selectedKey = this.layers.selectedDataSource()?.key;

        return this.layers.categories().map((category): NavigationCategory => {
            if (category.sources.length < VISIBLE_SOURCES + MIN_HIDDEN_SOURCES) {
                return {category, visibleSources: category.sources, toggle: undefined};
            }
            // collapsing must not hide the selected data source
            if (category.sources.findIndex((source) => source.key === selectedKey) >= VISIBLE_SOURCES) {
                return {category, visibleSources: category.sources, toggle: undefined};
            }
            if (expandedCategories.has(category.key)) {
                return {category, visibleSources: category.sources, toggle: 'showFewer'};
            }
            return {category, visibleSources: category.sources.slice(0, VISIBLE_SOURCES), toggle: 'showAll'};
        });
    });

    toggleSources(categoryKey: string, listId: string): void {
        const expanded = new Set(this.expandedCategories());
        if (expanded.delete(categoryKey)) {
            this.expandedCategories.set(expanded);
            return;
        }
        this.expandedCategories.set(expanded.add(categoryKey));

        // continue with the first data source that was hidden, e.g. when navigating with the keyboard
        afterNextRender(
            () => {
                const options = this.host.nativeElement.querySelectorAll<HTMLElement>(`#${listId} mat-list-option`);
                Array.from(options).at(this.config.DATA_SOURCE_NAVIGATION.VISIBLE_SOURCES)?.focus();
            },
            {injector: this.injector},
        );
    }

    selectSource(options: readonly {value: string}[]): void {
        const key = options[0]?.value;
        if (key) this.layers.setSelectedDataSource(key);
    }
}
