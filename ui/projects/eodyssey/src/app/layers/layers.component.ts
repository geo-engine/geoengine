import {A11yModule} from '@angular/cdk/a11y';
import {ChangeDetectionStrategy, Component, DestroyRef, computed, effect, inject, linkedSignal, resource, untracked} from '@angular/core';
import {MatButtonModule} from '@angular/material/button';
import {MatCalendarView, MatDatepicker, MatDatepickerInputEvent, MatDatepickerModule} from '@angular/material/datepicker';
import {MatFormFieldModule} from '@angular/material/form-field';
import {MatIconModule} from '@angular/material/icon';
import {MatInputModule} from '@angular/material/input';
import {MatListModule} from '@angular/material/list';
import {MatProgressBarModule} from '@angular/material/progress-bar';
import {MatProgressSpinnerModule} from '@angular/material/progress-spinner';
import {MatSelectModule} from '@angular/material/select';
import {MatSlideToggleModule} from '@angular/material/slide-toggle';
import {MatSliderModule} from '@angular/material/slider';
import {MatTooltipModule} from '@angular/material/tooltip';
import {TimeStepFootprintStatus} from '@geoengine/api-client';
import {LayersService, RasterColorizer, RasterLayer, RasterLayerMetadata, RasterSymbology, Time} from '@geoengine/common';
import {FootprintCalendarHeaderComponent, FootprintsService, RasterLegendComponent, stepContains} from '@geoengine/core';
import {MapStateService} from '../map-state.service';
import {cloudCoverOf, NO_CLOUD_COVER_FILTER, parseCloudCover} from './cloud-cover';
import {DataSourceNavigationComponent} from './data-source-navigation.component';
import {formatDate} from './format-date';
import {EOdysseyLayerService} from './layers.service';

/** The dates the strip below the date shows. */
const STRIP_DATES = 15;

@Component({
    selector: 'geoengine-layers',
    changeDetection: ChangeDetectionStrategy.OnPush,
    template: `
        @if (eodysseyLayerService.catalogueError(); as error) {
            <div class="catalogue-notice" role="alert">
                <p class="catalogue-message catalogue-error">{{ error }}</p>
                <button mat-stroked-button type="button" (click)="eodysseyLayerService.retryCatalogue()">Retry</button>
            </div>
        } @else if (!eodysseyLayerService.catalogueLoading() && eodysseyLayerService.categories().length === 0) {
            <div class="catalogue-notice" role="status">
                <p class="catalogue-message">No data sources are available for this configuration.</p>
                <button mat-stroked-button type="button" (click)="eodysseyLayerService.retryCatalogue()">Retry</button>
            </div>
        }

        <section class="panel-section" aria-labelledby="data-source-heading">
            <h2 id="data-source-heading">Data Source</h2>
            @if (eodysseyLayerService.catalogueLoading()) {
                <div class="catalogue-loading" role="status">
                    <mat-spinner diameter="24" aria-label="Loading data sources" />
                    <span>Loading data sources…</span>
                </div>
            }
            <geoengine-data-source-navigation />
        </section>
        <mat-divider />

        @if (eodysseyLayerService.currentVariants().length > 1) {
            <section class="panel-section" aria-labelledby="region-heading">
                <h2 id="region-heading">Region</h2>
                <div class="region-row">
                    <mat-form-field appearance="outline" subscriptSizing="dynamic" class="region-select">
                        <mat-label>Available region</mat-label>
                        <mat-select
                            panelWidth="320px"
                            [value]="eodysseyLayerService.selectedVariant().key"
                            (selectionChange)="eodysseyLayerService.setSelectedVariant($event.value)"
                        >
                            @for (variant of eodysseyLayerService.sortedVariants(); track variant.key) {
                                <mat-option [value]="variant.key">{{ variant.name }} ({{ variant.crs }})</mat-option>
                            }
                        </mat-select>
                    </mat-form-field>
                    @if (eodysseyLayerService.hasCoverageVariants()) {
                        <button
                            mat-stroked-button
                            type="button"
                            class="map-center-action"
                            aria-label="Select region at map center"
                            aria-describedby="map-center-hint"
                            [disabled]="!eodysseyLayerService.mapCenterVariantKey()"
                            (click)="eodysseyLayerService.selectMapCenterVariant()"
                        >
                            <mat-icon>my_location</mat-icon>
                            Map center
                        </button>
                    }
                </div>
                @if (eodysseyLayerService.hasCoverageVariants()) {
                    <p id="map-center-hint" class="catalogue-message">Choose the region covering the center of the map.</p>
                    @if (eodysseyLayerService.mapCenterSelectionMessage(); as message) {
                        <p class="catalogue-message" role="status">{{ message }}</p>
                    }
                } @else {
                    <p class="catalogue-message" role="status">Map-center selection is unavailable for this source.</p>
                }
            </section>
            <mat-divider />
        }

        <section class="panel-section time-selection" aria-labelledby="time-heading">
            <h2 id="time-heading">Date</h2>
            <div class="time-controls">
                <input
                    matInput
                    [matDatepicker]="picker"
                    tabindex="-1"
                    aria-label="Selected date"
                    [value]="currentDate()"
                    [matDatepickerFilter]="footprintsService.dateFilter"
                    (dateChange)="setDate($event)"
                />
                <button mat-stroked-button type="button" (click)="picker.open()" class="calendar-open" aria-label="Choose date">
                    <mat-icon>event</mat-icon>
                    {{ formattedTime() }}
                </button>
                <mat-datepicker
                    #picker
                    [startView]="footprintsService.calendarStartView()"
                    (monthSelected)="selectCoarseUnit($event, 'year', picker)"
                    (yearSelected)="selectCoarseUnit($event, 'multi-year', picker)"
                    [dateClass]="footprintsService.dateClass"
                    [calendarHeaderComponent]="footprintCalendarHeader"
                />
            </div>
            @if (eodysseyLayerService.selectedPresetDeclaresCloudCover()) {
                <!-- filters the dates and the data alike; 100 % filters nothing -->
                <div class="cloud-cover" role="group" aria-labelledby="cloud-cover-label">
                    <span id="cloud-cover-label" class="cloud-cover-label">Max. cloud cover</span>
                    <mat-slider class="cloud-cover-slider" min="0" [max]="noCloudCoverFilter" step="1">
                        <input
                            matSliderThumb
                            aria-label="Maximum cloud cover in percent"
                            [value]="eodysseyLayerService.maxCloudCoverInput()"
                            (input)="slideCloudCover($event)"
                        />
                    </mat-slider>
                    <mat-form-field appearance="outline" subscriptSizing="dynamic" class="cloud-cover-value">
                        <input
                            matInput
                            type="number"
                            min="0"
                            [max]="noCloudCoverFilter"
                            step="any"
                            aria-label="Maximum cloud cover in percent"
                            [value]="eodysseyLayerService.maxCloudCoverInput()"
                            (input)="typeCloudCover($event)"
                            (keydown.enter)="enterCloudCover($event)"
                            (blur)="enterCloudCover($event)"
                        />
                        <span matTextSuffix>%</span>
                    </mat-form-field>
                </div>
            }
            @if (strip(); as ticks) {
                <!-- the strip keeps its place while dates load, so the panel below it does not move -->
                @if (ticks.length || footprintsService.isLoading()) {
                    <div
                        class="date-strip"
                        [class.strip-stale]="footprintsService.datesStale()"
                        role="group"
                        aria-label="Dates around the selected date"
                        [attr.aria-busy]="footprintsService.isLoading()"
                    >
                        @for (tick of ticks; track tick.start) {
                            <!-- one bar is in the tab order, the arrow keys go to the others -->
                            <button
                                type="button"
                                [attr.tabindex]="$index === stripTabIndex() ? 0 : -1"
                                (keydown.arrowleft)="focusTick($event, -1)"
                                (keydown.arrowright)="focusTick($event, 1)"
                                class="tick"
                                [class.tick-data]="tick.status === 'data'"
                                [class.tick-unknown]="tick.status === 'unknown'"
                                [class.tick-selected]="tick.isSelected"
                                [attr.aria-label]="tick.label"
                                [attr.aria-current]="tick.isSelected ? 'date' : null"
                                [matTooltip]="tick.label"
                                (click)="selectTime(tick.start)"
                            ></button>
                        }
                        @if (footprintsService.isLoading()) {
                            <mat-progress-bar class="strip-loading" mode="query" aria-label="Loading the dates" />
                        }
                    </div>
                    <!-- why the map shows nothing, and the way out, is told on the map, see MainComponent.mapNotice -->
                    @if (eodysseyLayerService.selectedPreset(); as preset) {
                        <p class="catalogue-message dates-of">
                            Dates with scenes in this view for {{ preset.displayName }}{{ cloudCoverNote() }}
                        </p>
                    }
                }
            }
            <div class="time-jumps">
                <button mat-stroked-button type="button" class="time-backwards" [disabled]="!backwards()?.time" (click)="timeBackwards()">
                    <mat-icon>navigate_before</mat-icon>
                    {{ backwards()?.label }}
                </button>
                <button mat-stroked-button type="button" class="time-forward" [disabled]="!forward()?.time" (click)="timeForward()">
                    {{ forward()?.label }}
                    <mat-icon iconPositionEnd>navigate_next</mat-icon>
                </button>
            </div>
            @if (footprintsService.tooLarge()) {
                <p class="catalogue-message" role="status">Zoom in to see the dates with data.</p>
            }
            @if (footprintsService.datesFailed()) {
                <div role="alert">
                    <p class="catalogue-message catalogue-error">Could not load the dates of this view.</p>
                    <button mat-stroked-button type="button" class="retry-dates" (click)="footprintsService.retryDates()">Retry</button>
                </div>
            }
        </section>
        <mat-divider />
        <section class="panel-section" aria-labelledby="availability-heading">
            <div class="availability-heading">
                <h2 id="availability-heading">Data availability</h2>
                <mat-slide-toggle
                    class="availability-toggle"
                    labelPosition="before"
                    [checked]="availabilityShown()"
                    (change)="availabilityShown.set($event.checked)"
                >
                    Show on map
                </mat-slide-toggle>
            </div>
            @if (eodysseyLayerService.selectedPreset(); as preset) {
                <p class="coverage-status">
                    <span class="stripe-swatch" [class.light-swatch]="shown() === 'preset'" aria-hidden="true"></span>
                    Scenes of {{ preset.displayName }} on {{ formattedTime() }}
                </p>
            }
            @if (availabilityShown()) {
                @if (status(); as status) {
                    <p class="coverage-status" [class.coverage-stale]="footprintsService.overlayLoading()" role="status">
                        <span class="status-dot" [class]="'status-' + status.kind" aria-hidden="true"></span>
                        {{ status.text }}
                    </p>
                }
            }
        </section>
        <mat-divider />

        <section class="panel-section" aria-labelledby="presets-heading">
            <h2 id="presets-heading">Visualization</h2>
            @if (eodysseyLayerService.catalogueLoading() || eodysseyLayerService.variantLoading()) {
                <div class="catalogue-loading" role="status">
                    <mat-spinner diameter="24" aria-label="Loading visualization presets" />
                    <span>Loading visualization presets…</span>
                </div>
            }
            @if (eodysseyLayerService.variantError(); as error) {
                <div role="alert">
                    <p class="catalogue-message catalogue-error">{{ error }}</p>
                    <button mat-stroked-button type="button" class="retry-variant" (click)="eodysseyLayerService.retryVariant()">
                        Retry
                    </button>
                </div>
            }
            <mat-nav-list
                class="visualization-presets"
                [attr.aria-busy]="eodysseyLayerService.catalogueLoading() || eodysseyLayerService.variantLoading()"
            >
                @for (preset of eodysseyLayerService.currentPresets(); track preset.key) {
                    <mat-list-item
                        [activated]="preset === shownPreset()"
                        [class.preset-active]="preset === shownPreset()"
                        [attr.aria-current]="preset === shownPreset() ? 'true' : null"
                        (click)="show(preset.key)"
                        [matTooltip]="preset.displayName"
                        matTooltipPosition="right"
                        [style.backgroundImage]="'linear-gradient(transparent, rgba(0, 0, 0, 0.65)), url(' + preset.backgroundImage + ')'"
                    >
                        <span matListItemTitle>{{ preset.displayName }}</span>
                        @if (preset === shownPreset()) {
                            <span matListItemMeta class="preset-selected-indicator" aria-hidden="true">
                                <mat-icon>check</mat-icon>
                            </span>
                        }
                    </mat-list-item>
                }
                <mat-list-item
                    class="preset-none"
                    [activated]="shown() === 'none'"
                    [class.preset-active]="shown() === 'none'"
                    [attr.aria-current]="shown() === 'none' ? 'true' : null"
                    (click)="show()"
                >
                    <span matListItemTitle>None</span>
                    @if (shown() === 'none') {
                        <span matListItemMeta class="preset-selected-indicator" aria-hidden="true">
                            <mat-icon>check</mat-icon>
                        </span>
                    }
                </mat-list-item>
            </mat-nav-list>
        </section>

        <!-- last, because a legend can be long -->
        @if (isLegendVisible()) {
            <mat-divider />
            <section class="panel-section legend" aria-labelledby="legend-heading">
                <h2 id="legend-heading">Legend</h2>
                @if (legendLayer.isLoading()) {
                    <mat-progress-spinner mode="indeterminate" diameter="32" />
                } @else if (legendLayer.status() === 'error') {
                    <span class="legend-error">Failed to load legend</span>
                } @else if (legend(); as legend) {
                    <span class="legend-layer-name" [matTooltip]="legend.layer.name">{{ legend.layer.name }}</span>
                    <geoengine-raster-legend [layer]="legend.layer" [metadata]="legend.metadata" />
                }
            </section>
        }
    `,
    styles: [
        `
            $text1: 1rem;
            $text2: 0.85rem;

            :host {
                display: block;
                min-width: 0;
                padding: 1rem 0.5rem;
                color: var(--mat-sys-on-surface);

                --mat-button-outlined-label-text-tracking: normal;
            }

            .panel-section {
                display: flex;
                flex-direction: column;
                gap: 0.75rem;
                min-width: 0;
            }

            h2 {
                margin: 0;
                font-size: $text1;
                line-height: 1.5;
                font-weight: 600;
            }

            mat-divider {
                margin: 1.25rem 0;
            }

            .catalogue-notice {
                margin-bottom: 1rem;

                button {
                    margin-top: 0.5rem;
                }
            }

            .retry-variant {
                margin-top: 0.5rem;
            }

            .catalogue-message {
                margin: 0;
                font-size: $text2;
                line-height: 1.5;
                color: var(--mat-sys-on-surface-variant);
            }

            .stripe-swatch {
                flex: none;
                width: 0.9rem;
                height: 0.9rem;
                border: 1px solid var(--mat-sys-tertiary);
                background: repeating-linear-gradient(
                    45deg,
                    var(--mat-sys-tertiary) 0 2px,
                    color-mix(in srgb, var(--mat-sys-tertiary) 32%, transparent) 2px 5px
                );
            }

            // over imagery the map draws the boxes with faint stripes and no fill
            .stripe-swatch.light-swatch {
                background: repeating-linear-gradient(
                    45deg,
                    color-mix(in srgb, var(--mat-sys-tertiary) 85%, transparent) 0 2px,
                    transparent 2px 5px
                );
            }

            .availability-heading {
                display: flex;
                flex-wrap: wrap;
                align-items: center;
                justify-content: space-between;
                gap: 0.5rem;

                h2 {
                    margin: 0;
                }
            }

            .coverage-status {
                display: flex;
                align-items: center;
                gap: 0.5rem;
                margin: 0;
                font-size: $text2;
                line-height: 1.5;

                // the answer of the view before, while the one of the moved view loads
                &.coverage-stale {
                    opacity: 0.5;
                }
            }

            .status-dot {
                flex: none;
                box-sizing: border-box;
                width: 0.8rem;
                height: 0.8rem;
                border: 2px solid var(--mat-sys-on-surface-variant);
                border-radius: 50%;

                &.status-full {
                    border-color: var(--mat-sys-primary);
                    background: var(--mat-sys-primary);
                }

                &.status-part {
                    border-color: var(--mat-sys-primary);
                    background: linear-gradient(90deg, var(--mat-sys-primary) 50%, transparent 50%);
                }

                &.status-unknown {
                    border-style: dashed;
                }
            }

            // a box like the buttons around it, in the light blue of the data source list
            .date-strip {
                position: relative;
                // a grid, so the bars are evenly spaced whatever their number
                display: grid;
                grid-auto-flow: column;
                grid-auto-columns: 1fr;
                gap: 0.375rem;
                box-sizing: border-box;
                height: 2.75rem;
                padding: 0.5rem;
                border-radius: 0.5rem;
                background: color-mix(in srgb, var(--mat-sys-primary) 7%, var(--mat-sys-surface));
            }

            // the bar of a date: tall with scenes, short without, faint where the layer cannot tell
            .tick {
                position: relative;
                min-width: 0;
                display: flex;
                align-items: flex-end;
                padding: 0;
                border: none;
                border-radius: 0.25rem;
                background: none;
                cursor: pointer;

                &::after {
                    content: '';
                    width: 100%;
                    height: 25%;
                    min-height: 0.25rem;
                    border-radius: 0.25rem;
                    background: color-mix(in srgb, var(--mat-sys-primary) 30%, transparent);
                }

                &.tick-data::after {
                    height: 100%;
                    background: var(--mat-sys-primary);
                }

                &.tick-unknown::after {
                    background: color-mix(in srgb, var(--mat-sys-primary) 12%, transparent);
                }

                // rings around the bar that take no space, so they lie evenly around it
                &:hover {
                    outline: 2px solid color-mix(in srgb, var(--mat-sys-primary) 35%, transparent);
                    outline-offset: 2px;
                }

                // the selected date: a white box with a dark ring, clear also among tall bars
                &.tick-selected {
                    background: var(--mat-sys-surface);
                    outline: 2px solid var(--mat-sys-on-surface);
                    outline-offset: 2px;
                    box-shadow: 0 0 0 2px var(--mat-sys-surface);
                }
            }

            // dates of an earlier view, shown while those of this view load
            .strip-stale .tick::after {
                opacity: 0.4;
            }

            // inside the strip, so loading does not change the height of the panel
            .strip-loading {
                position: absolute;
                left: 0.5rem;
                right: 0.5rem;
                bottom: 0.125rem;
                // the bar is 100 % wide by default, which would reach past the right inset
                width: auto;
            }

            .catalogue-error {
                color: var(--mat-sys-error);
            }

            .catalogue-loading {
                display: flex;
                align-items: center;
                gap: 0.75rem;
                padding: 0.25rem 0;
                font-size: $text2;
                color: var(--mat-sys-on-surface-variant);
            }

            // one row where the panel is wide enough for both, else the button below the select
            .region-row {
                display: flex;
                flex-wrap: wrap;
                gap: 0.5rem;
            }

            .region-select {
                // takes the room of the row, the button only its own
                flex: 100 1 11rem;
                min-width: 0;

                --mat-form-field-container-text-size: #{$text2};
                --mat-select-trigger-text-size: #{$text2};
            }

            .map-center-action {
                flex: 1 0 auto;
                // as tall as the select next to it
                height: auto;
                min-height: 2.75rem;
                padding: 0 0.75rem;
                border-radius: 0.5rem;
                font-size: $text2;
                line-height: 1.4;
                white-space: nowrap;

                &:not(:disabled) {
                    color: var(--mat-sys-primary);
                    border-color: var(--mat-sys-primary);
                    background-color: color-mix(in srgb, var(--mat-sys-primary) 6%, var(--mat-sys-surface));
                }
            }

            .time-selection {
                .time-controls {
                    position: relative;
                    display: flex;
                }

                .cloud-cover {
                    display: flex;
                    align-items: center;
                    gap: 0.5rem;
                    min-width: 0;
                }

                .cloud-cover-label {
                    flex: none;
                    font-size: $text2;
                }

                .cloud-cover-slider {
                    flex: 1 1 auto;
                    min-width: 4rem;
                }

                .cloud-cover-value {
                    flex: none;
                    width: 6.5rem;

                    // the field is narrower than the default width of its input
                    ::ng-deep .mat-mdc-form-field-infix {
                        width: auto;
                    }
                }

                .time-jumps {
                    display: flex;
                    gap: 0.5rem;

                    button {
                        flex: 1;
                        min-width: 0;
                        padding: 0 0.5rem;
                        border-radius: 0.5rem;
                        font-size: $text2;
                        white-space: nowrap;
                    }
                }

                // the date picker opens below its input, so the hidden input sits under the time controls
                .time-controls > input {
                    position: absolute;
                    top: 100%;
                    left: 50%;
                    visibility: hidden;
                    height: 0;
                    width: 0;
                    padding: 0;
                    margin: 0;
                    border: none;
                }

                .calendar-open {
                    flex: 1;
                    min-width: 0;
                    height: 2.75rem;
                    padding: 0 0.5rem;
                    border-radius: 0.5rem;
                    font-size: $text1;
                    font-weight: 600;
                }
            }

            .visualization-presets {
                display: grid;
                grid-template-columns: repeat(3, minmax(0, 1fr));
                gap: 0.75rem;
                padding: 0;
                margin: 0;

                mat-list-item {
                    position: relative;
                    box-sizing: border-box;
                    width: 100%;
                    min-width: 0;
                    text-align: center;
                    padding: 0;
                    cursor: pointer;
                    border: 2px solid transparent;
                    border-radius: 0.5rem;
                    transition:
                        border-color 120ms ease,
                        box-shadow 120ms ease;
                    overflow: hidden;

                    height: auto;
                    aspect-ratio: 1.6 / 1;
                    background-size: cover;
                    background-position: center;
                    background-origin: border-box;

                    ::ng-deep .mdc-list-item__content {
                        align-self: flex-end;
                    }

                    [matListItemTitle] {
                        display: -webkit-box;
                        -webkit-line-clamp: 2;
                        -webkit-box-orient: vertical;
                        width: 100%;
                        color: white;
                        text-shadow: 0 0 0.5rem rgba(0, 0, 0, 0.7);
                        font-size: $text2;
                        line-height: 1.35;
                        white-space: normal;
                        overflow: hidden;
                    }

                    // no image: nothing on the map
                    &.preset-none {
                        border: 1px dashed var(--mat-sys-on-surface-variant);

                        ::ng-deep .mdc-list-item__content {
                            align-self: center;
                        }

                        [matListItemTitle] {
                            color: var(--mat-sys-on-surface);
                            text-shadow: none;
                        }
                    }

                    // the stripes of the overlay on the map
                    &.preset-active {
                        border-style: solid;
                        border-color: white;
                        box-shadow: 0 0 0 3px var(--mat-sys-primary);

                        [matListItemTitle] {
                            font-weight: 600;
                        }
                    }
                }
            }

            .preset-selected-indicator {
                position: absolute;
                top: 0.25rem;
                right: 0.25rem;
                z-index: 1;
                display: grid;
                place-items: center;
                box-sizing: border-box;
                width: 1.5rem;
                height: 1.5rem;
                margin: 0;
                border: 2px solid white;
                border-radius: 50%;
                background-color: var(--mat-sys-primary);
                color: white;
                pointer-events: none;

                mat-icon {
                    width: 1rem;
                    height: 1rem;
                    font-size: 1rem;
                    line-height: 1;
                    color: white;
                }
            }

            .legend {
                .legend-layer-name {
                    display: block;
                    line-height: 1.5;
                    font-size: $text2;
                    color: var(--mat-sys-on-surface-variant);
                    white-space: nowrap;
                    overflow: hidden;
                    text-overflow: ellipsis;
                }

                .legend-error {
                    font-size: $text2;
                    color: var(--mat-sys-error);
                }

                mat-progress-spinner {
                    margin: 0 auto;
                }
            }
        `,
    ],
    imports: [
        A11yModule,
        MatButtonModule,
        MatDatepickerModule,
        MatFormFieldModule,
        MatIconModule,
        MatInputModule,
        MatListModule,
        MatSelectModule,
        MatSliderModule,
        MatProgressBarModule,
        MatProgressSpinnerModule,
        MatSlideToggleModule,
        MatTooltipModule,
        RasterLegendComponent,
        DataSourceNavigationComponent,
    ],
})
export class LayersComponent {
    readonly mapState = inject(MapStateService);
    readonly eodysseyLayerService = inject(EOdysseyLayerService);
    readonly footprintsService = inject(FootprintsService);
    readonly footprintCalendarHeader = FootprintCalendarHeaderComponent;
    private readonly layerService = inject(LayersService);

    readonly noCloudCoverFilter = NO_CLOUD_COVER_FILTER;
    /** Tells below the dates that they are filtered by cloud cover. */
    readonly cloudCoverNote = computed(() => {
        const layer = this.eodysseyLayerService.selectedLayer();
        const maxCloudCover = layer && cloudCoverOf(layer.parameters);
        return maxCloudCover === undefined ? '' : ` with at most ${maxCloudCover} % cloud cover`;
    });

    /** The time the date field shows: the one of the project, which the footprints are for. */
    readonly currentTime = this.footprintsService.time;
    readonly formattedTime = computed<string>(() => {
        const time = this.currentTime();
        return time ? this.formatStep(time.start.valueOf()) : '';
    });
    /** The selected time as the date of the calendar. */
    readonly currentDate = computed<Date | undefined>(() => {
        const time = this.currentTime();
        if (!time) return undefined;
        return time.start.toDate();
    });

    /** The imagery on the map, see `EOdysseyLayerService.shown`. */
    readonly shown = this.eodysseyLayerService.shown;
    readonly availabilityShown = this.eodysseyLayerService.availabilityShown;
    /** The preset on the map. With "None", the default preset is selected, because the dates and the availability need a layer. */
    readonly shownPreset = computed(() => (this.shown() === 'preset' ? this.eodysseyLayerService.selectedPreset() : undefined));

    /** How much of the view the selected date covers, or why that is not known. */
    readonly status = computed<{kind: 'full' | 'part' | 'none' | 'unknown'; text: string} | undefined>(() => {
        const footprints = this.footprintsService;
        // the dates of this view already tell, so zooming in would show nothing
        if (footprints.selectedDateEmpty()) return {kind: 'none', text: 'No scenes in this view on this date'};
        if (footprints.overlayBlocked() || footprints.overlayTooLarge())
            return {kind: 'unknown', text: 'Zoom in to see where the scenes of this date are.'};
        if (footprints.hasError()) return {kind: 'unknown', text: 'Could not load the data availability.'};
        // Footprints and imagery share the same zoom cutoff.
        const zoomIn = this.shownPreset() && this.eodysseyLayerService.zoomRequired() ? '. Zoom in to load the imagery.' : '';
        switch (footprints.viewCoverage()) {
            case 'full':
                return {kind: 'full', text: `Scenes cover this view${zoomIn}`};
            case 'part':
                return {kind: 'part', text: `Scenes cover part of this view${zoomIn}`};
            case 'none':
                return {kind: 'none', text: 'No scenes in this view on this date'};
            case 'unknown':
                return {kind: 'unknown', text: 'Not known for this visualization'};
            case undefined:
                return footprints.overlayLoading() ? {kind: 'unknown', text: 'Checking this view…'} : undefined;
        }
    });

    /**
     * A newly selected data source moves a date outside of its data to its nearest date, once its dates are known, unless
     * the date was changed meanwhile. Holds the time at the selection, undefined once done.
     */
    private readonly moveToDataPending = linkedSignal<string | undefined, {time?: number; silently: boolean} | undefined>({
        source: () => this.eodysseyLayerService.selectedDataSource()?.key,
        computation: (key, previous) =>
            key === undefined
                ? undefined
                : // the first data source moves the start date without a note, since the user chose neither
                  {time: untracked(this.currentTime)?.start.valueOf(), silently: previous?.source === undefined},
    });
    /** The loaded dates around the selected one as bars, so the next date with scenes is seen without the calendar. */
    readonly strip = computed(() => {
        const now = this.currentTime()?.start.valueOf() ?? NaN;
        // read once per change of the strip; a page left open past midnight moves it with the next change
        const today = Date.now();
        return this.footprintsService.stepsAround(STRIP_DATES).map((step) => {
            const date = this.formatStep(step.time.start);
            const scenes = {data: 'scenes', empty: 'no scenes', unknown: 'not known'}[step.status];
            const isToday = step.time.start <= today && today < step.time.end;
            return {
                start: step.time.start,
                date,
                label: `${date}: ${scenes}${isToday ? ', today' : ''}`,
                status: step.status,
                isSelected: stepContains(step, now),
                isToday,
            };
        });
    });

    /** The bar of the strip in the tab order: the selected one, or else the first. */
    readonly stripTabIndex = computed(() =>
        Math.max(
            0,
            this.strip().findIndex((tick) => tick.isSelected),
        ),
    );

    /** Where the buttons below the date go, which their labels say. */
    readonly backwards = computed(() => this.jump(-1));
    readonly forward = computed(() => this.jump(1));

    readonly legendLayer = resource({
        params: () => ({layerId: this.eodysseyLayerService.mapTileLayer()}),
        loader: async ({params: {layerId}}): Promise<{layer: RasterLayer; metadata: RasterLayerMetadata} | undefined> => {
            if (!layerId) return undefined;

            const layer = await this.layerService.getLayer(layerId.dataConnectorId, layerId.layerId);

            const processingGraphId = await this.layerService.registerAndGetLayerProcessingGraphId(
                layerId.dataConnectorId,
                layerId.layerId,
                layerId.parameters,
            );

            if (layer.symbology?.type !== 'raster') return undefined;

            const metadata = await this.layerService.getProcessingGraphIdMetadata(processingGraphId);

            if (!(metadata instanceof RasterLayerMetadata)) return undefined;

            const rasterSymbology = layer.symbology;

            const rasterLayer = new RasterLayer({
                name: layer.name,
                processingGraphId,
                isVisible: true,
                isLegendVisible: true,
                symbology: new RasterSymbology(rasterSymbology.opacity, RasterColorizer.fromDict(rasterSymbology.rasterColorizer)),
            });

            return {layer: rasterLayer, metadata};
        },
    });

    /** `value()` throws when the resource is in error state, so guard it with `hasValue()`. */
    readonly legend = computed(() => (this.legendLayer.hasValue() ? this.legendLayer.value() : undefined));

    /** Only show the legend if there is a map tile layer and the legend is either loading, in error state, or has a value. */
    readonly isLegendVisible = computed(
        () =>
            !!this.eodysseyLayerService.mapTileLayer() &&
            (this.legendLayer.isLoading() || this.legendLayer.status() === 'error' || !!this.legend()),
    );

    constructor() {
        // the panel shows the dates all the time
        this.footprintsService.datesNeeded.set(true);
        inject(DestroyRef).onDestroy(() => this.footprintsService.datesNeeded.set(false));
        // the boxes of the availability lie alone or, drawn lighter, over the imagery
        effect(() => {
            this.footprintsService.overlayVisible.set(this.availabilityShown());
            this.footprintsService.overlayLight.set(this.shown() === 'preset');
        });
        effect(() => {
            const pending = this.moveToDataPending();
            const footprints = this.footprintsService;
            const time = this.currentTime();
            // the dates of the new source: no layer is set while its presets load, see `MainComponent`; without dates,
            // e.g. in a view that needs too many searches, the time of its data tells whether the date lies outside it
            if (!pending || !time || !footprints.layer() || footprints.isLoading()) return;
            const outside = footprints.selectedOutsideData();
            if (!footprints.stepsOfSelection().length && !outside) return;
            untracked(() => {
                this.moveToDataPending.set(undefined);
                if (!outside || (pending.time !== undefined && pending.time !== time.start.valueOf())) return;
                if (!pending.silently) {
                    this.eodysseyLayerService.dateMoved.set({from: time, to: outside.step.time.start, direction: outside.direction});
                }
                this.mapState.setTime(new Time(outside.step.time.start));
            });
        });
    }

    /** A date as precise as the time step of the data. */
    private formatStep(timeMs: number): string {
        return formatDate(timeMs, this.footprintsService.timeStep()?.durationUnit);
    }

    /** Shows a preset, or no imagery. Then the default preset is selected, whose dates and availability the panel names. */
    show(presetKey?: string): void {
        const key = presetKey ?? this.eodysseyLayerService.currentPresets()[0]?.key;
        if (key) this.eodysseyLayerService.setSelectedPreset(key);
        this.shown.set(presetKey ? 'preset' : 'none');
    }

    /** The slider changes the cloud cover while it is dragged; the layers follow once it rests. */
    slideCloudCover(event: Event): void {
        const value = (event.target as HTMLInputElement).valueAsNumber;
        if (Number.isFinite(value)) this.eodysseyLayerService.setMaxCloudCover(value);
    }

    /**
     * A typed cloud cover, also of the arrow keys and the spinner, which change it step by step: the layers follow once it
     * rests, like the slider. A value outside of 0 to 100 % is left until it is entered.
     */
    typeCloudCover(event: Event): void {
        const value = parseCloudCover((event.target as HTMLInputElement).value);
        if (value !== undefined) this.eodysseyLayerService.setMaxCloudCover(value);
    }

    /** Enter or leaving the field applies the cloud cover at once; one outside of 0 to 100 % is replaced by the current one. */
    enterCloudCover(event: Event): void {
        const input = event.target as HTMLInputElement;
        const value = parseCloudCover(input.value);
        if (value === undefined) {
            input.value = String(this.eodysseyLayerService.maxCloudCoverInput());
            return;
        }
        this.eodysseyLayerService.setMaxCloudCover(value, {immediate: true});
    }

    timeForward(): void {
        this.stepTime(1);
    }

    timeBackwards(): void {
        this.stepTime(-1);
    }

    /**
     * The nearest date with scenes. Without one in the loaded dates, the first date beyond them, whose dates load then.
     * One time step where the data source cannot tell its dates.
     */
    private jump(direction: 1 | -1): {time?: Time; label: string} | undefined {
        const time = this.currentTime();
        const timeStep = this.footprintsService.timeStep();
        if (!time || !timeStep) return undefined;
        // the presets, the metadata or the dates of a newly selected source load: until then there is nothing to go to
        const footprints = this.footprintsService;
        const datesPending =
            !!footprints.layer() &&
            (footprints.timeRange() === undefined || (footprints.isLoading() && footprints.stepsOfSelection().length === 0));
        if (this.eodysseyLayerService.variantLoading() || datesPending) return {label: direction === 1 ? 'Later' : 'Earlier'};

        const withData = this.footprintsService.dateWithData(direction);
        if (withData) return {time: withData, label: this.formatStep(withData.start.valueOf())};
        const beyond = this.footprintsService.dateBeyondLoaded(direction);
        // the direction, since the date beyond the loaded ones is not known to have scenes
        if (beyond) return {time: beyond, label: direction === 1 ? 'Later' : 'Earlier'};

        const stepped =
            direction === 1
                ? time.add(timeStep.durationAmount, timeStep.durationUnit)
                : time.subtract(timeStep.durationAmount, timeStep.durationUnit);
        // the data has no dates before its start or after now
        const timeRange = this.footprintsService.timeRange();
        const outside =
            timeRange && (direction === 1 ? stepped.start.valueOf() >= timeRange.end : stepped.start.valueOf() < timeRange.start);
        // loaded steps whose dates the data source cannot tell may have data, so they are stepped through
        const now = time.start.valueOf();
        const unknownBeyond = this.footprintsService
            .stepsOfSelection()
            .some(
                (step) =>
                    step.status === TimeStepFootprintStatus.Unknown && (direction === 1 ? step.time.start > now : step.time.end <= now),
            );
        if ((this.footprintsService.datesReachTimeRange(direction) && !unknownBeyond) || outside) {
            return {label: direction === 1 ? 'No later dates' : 'No earlier dates'};
        }
        const amount = `${timeStep.durationAmount} ${timeStep.durationUnit}`;
        return {time: stepped, label: direction === 1 ? `${amount} on` : `${amount} back`};
    }

    private stepTime(direction: 1 | -1): void {
        const jump = this.jump(direction);
        if (jump?.time) this.mapState.setTime(jump.time);
    }

    /** Moves the focus to the next bar of the strip in `direction`, as in a toolbar. */
    focusTick(event: Event, direction: 1 | -1): void {
        const tick = event.target as HTMLElement;
        const next = direction === 1 ? tick.nextElementSibling : tick.previousElementSibling;
        if (next instanceof HTMLElement && next.classList.contains('tick')) {
            next.focus();
            event.preventDefault();
        }
    }

    selectTime(start: number): void {
        this.mapState.setTime(new Time(start));
    }

    setDate(event: MatDatepickerInputEvent<Date>): void {
        if (!event?.value) return;
        this.setCalendarDate(event.value);
    }

    /** A month (or year) is the time step, so picking one selects it. Else the calendar goes on to the days. */
    selectCoarseUnit(date: Date, view: MatCalendarView, picker: MatDatepicker<Date>): void {
        if (this.footprintsService.calendarStartView() !== view) return;
        picker.close();
        this.setCalendarDate(date);
    }

    private setCalendarDate(date: Date): void {
        const utcDate = new Date(Date.UTC(date.getFullYear(), date.getMonth(), date.getDate()));
        this.mapState.setTime(new Time(utcDate));
    }
}
