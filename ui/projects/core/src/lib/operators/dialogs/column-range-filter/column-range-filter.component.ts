import {Component, ChangeDetectionStrategy, computed, effect, inject, resource, signal, untracked} from '@angular/core';
import {applyEach, form, FormField, FormRoot, required, validate} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatAccordion, MatExpansionPanel, MatExpansionPanelHeader, MatExpansionPanelTitle} from '@angular/material/expansion';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {ProcessingGraph, StringOrNumberRange, VectorOperator} from '@geoengine/api-client';
import {
    Layer,
    NotificationService,
    PlotsService,
    RandomColorService,
    ResultTypes,
    VectorColumnDataTypes,
    VectorLayer,
    VegaChartData,
    VegaViewerComponent,
    createVectorSymbology,
    extentToBboxDict,
    geoengineValidators,
    FxLayoutDirective,
    FxFlexDirective,
    FxLayoutAlignDirective,
    GeoEngineError,
} from '@geoengine/common';
import {DialogSectionHeadingComponent} from '../../../dialogs/dialog-section-heading/dialog-section-heading.component';
import {MapService} from '../../../map/map.service';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource} from '../helpers/layer-metadata';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

interface RangeModel {
    min: string;
    max: string;
}

interface FilterModel {
    attribute: string | null;
    ranges: Array<RangeModel>;
}

interface ColumnRangeFilterModel {
    layer: Layer | null;
    filters: Array<FilterModel>;
    name: string;
}

/** The selection of a range in an interactive histogram */
interface HistogramSelection {
    binStart?: [number, number];
}

const FILTERABLE_COLUMN_TYPES = [VectorColumnDataTypes.Float, VectorColumnDataTypes.Int, VectorColumnDataTypes.Text];

/** The maximum number of buckets of the histograms that guide the range selection */
const MAX_NUMBER_OF_HISTOGRAM_BUCKETS = 100;

const emptyRange = (): RangeModel => ({min: '', max: ''});
const emptyFilter = (): FilterModel => ({attribute: null, ranges: [emptyRange()]});

/**
 * Whether `value` is a number, as the filter sends numbers of a numeric column to the backend.
 */
const isNumber = (value: string): boolean => value.trim() !== '' && Number.isFinite(Number(value));

/**
 * This dialog creates a layer with the features whose attributes lie in the given ranges.
 */
/** The values of the fulfilled results by the key at the same index, leaving out the rejected ones */
export function fulfilledByKey<K, V>(keys: ReadonlyArray<K>, results: ReadonlyArray<PromiseSettledResult<V>>): Map<K, V> {
    const values = new Map<K, V>();
    results.forEach((result, i) => {
        if (result.status === 'fulfilled') {
            values.set(keys[i], result.value);
        }
    });
    return values;
}

@Component({
    selector: 'geoengine-column-range-filter',
    templateUrl: './column-range-filter.component.html',
    styleUrls: ['./column-range-filter.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        FxLayoutDirective,
        DialogSectionHeadingComponent,
        FxFlexDirective,
        FxLayoutAlignDirective,
        MatButton,
        MatAccordion,
        MatExpansionPanel,
        MatExpansionPanelHeader,
        MatExpansionPanelTitle,
        MatFormField,
        MatSelect,
        MatOption,
        MatInput,
        MatHint,
        VegaViewerComponent,
        OperatorOutputNameComponent,
    ],
})
export class ColumnRangeFilterComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);
    private readonly randomColorService = inject(RandomColorService);
    private readonly plotsService = inject(PlotsService);
    private readonly mapService = inject(MapService);

    readonly inputTypes = ResultTypes.VECTOR_TYPES;

    readonly model = signal<ColumnRangeFilterModel>({
        layer: null,
        filters: [emptyFilter()],
        name: 'Filtered Layer',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            applyEach(path.filters, (filter) => {
                required(filter.attribute);
                applyEach(filter.ranges, (range) => {
                    required(range.min, {message: 'Please specify the value.'});
                    required(range.max, {message: 'Please specify the value.'});
                    validate(range.min, (ctx) =>
                        this.isNumericalAttribute(ctx.valueOf(filter.attribute)) && ctx.value() !== '' && !isNumber(ctx.value())
                            ? {kind: 'noFiniteNumber', message: 'Please specify a number.'}
                            : null,
                    );
                    validate(range.max, (ctx) => {
                        const attribute = ctx.valueOf(filter.attribute);
                        const minimum = ctx.valueOf(range.min);
                        const maximum = ctx.value();
                        if (minimum === '' || maximum === '') {
                            return null;
                        }
                        if (!this.isNumericalAttribute(attribute)) {
                            return minimum > maximum
                                ? {kind: 'minOverMaxStr', message: 'The minimum must be alphabetically before the maximum.'}
                                : null;
                        }
                        if (!isNumber(maximum)) {
                            return {kind: 'noFiniteNumber', message: 'Please specify a number.'};
                        }
                        return isNumber(minimum) && Number(minimum) > Number(maximum)
                            ? {kind: 'minOverMax', message: 'The maximum must be greater or equal to the minimum.'}
                            : null;
                    });
                });
            });
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    private readonly layer = computed(() => this.model().layer, {equal: (a, b) => a?.id === b?.id});
    private readonly layerMetadata = layerMetadataResource(this.projectService, () => {
        const layer = this.layer();
        return layer instanceof VectorLayer ? layer : undefined;
    });

    private readonly columnTypes = computed(() =>
        this.layerMetadata.value()?.dataTypes.filter((type) => FILTERABLE_COLUMN_TYPES.includes(type)),
    );
    readonly attributes = computed(() => this.columnTypes()?.keySeq().toArray() ?? []);

    /** The numeric attributes of the filters, which get a histogram to guide the range selection */
    private readonly histogramAttributes = computed(
        () =>
            [...new Set(this.model().filters.map((filter) => filter.attribute))].filter(
                (attribute): attribute is string => attribute !== null && this.isNumericalAttribute(attribute),
            ),
        {equal: (a, b) => a.length === b.length && a.every((attribute, i) => attribute === b[i])},
    );

    private readonly histogramsResource = resource({
        params: () => {
            const layer = this.layer();
            const time = this.projectService.time();
            const spatialReference = this.projectService.spatialReference();
            const attributes = this.histogramAttributes();
            if (!layer || !time || !spatialReference || attributes.length === 0) {
                return undefined;
            }
            return {layer, time, spatialReference, attributes, viewport: this.mapService.viewportSize()};
        },
        loader: async ({
            params: {layer, time, spatialReference, attributes, viewport},
            abortSignal,
        }): Promise<Map<string, VegaChartData>> => {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
            // a histogram only guides the range selection, so the filters of the others keep theirs if one fails
            const histograms = await Promise.allSettled(
                attributes.map(async (attribute): Promise<VegaChartData> => {
                    const workflowId = await this.projectService.registerProcessingGraph(histogramWorkflow(inputWorkflow, attribute));
                    // the histogram only guides the range selection, so a fast approximation suffices
                    const plot = await this.plotsService.getPlot(
                        workflowId,
                        extentToBboxDict(viewport.extent),
                        time,
                        {x: viewport.resolution, y: viewport.resolution},
                        spatialReference,
                        abortSignal,
                    );
                    return plot.data as VegaChartData;
                }),
            );
            abortSignal.throwIfAborted();
            return fulfilledByKey(attributes, histograms);
        },
    });

    readonly nameSuggestion = computed(() => {
        const layer = this.layer();
        return layer ? `Filtered ${layer.name}` : '';
    });

    constructor() {
        // the filters belong to the columns of the layer
        effect(() => {
            this.layer();
            untracked(() => this.form.filters().value.set([emptyFilter()]));
        });
    }

    /** The histogram of the attribute of a filter, if it is numeric and loaded */
    histogram(attribute: string | null): VegaChartData | undefined {
        if (attribute === null || !this.histogramsResource.hasValue()) {
            return undefined;
        }
        return this.histogramsResource.value()?.get(attribute);
    }

    addFilter(): void {
        this.form.filters().value.update((filters) => [...filters, emptyFilter()]);
    }

    removeFilter(filterIndex: number): void {
        this.form.filters().value.update((filters) => filters.filter((_, i) => i !== filterIndex));
    }

    addRange(filterIndex: number): void {
        this.form.filters[filterIndex].ranges().value.update((ranges) => [...ranges, emptyRange()]);
    }

    removeRange(filterIndex: number, rangeIndex: number): void {
        this.form.filters[filterIndex].ranges().value.update((ranges) => ranges.filter((_, i) => i !== rangeIndex));
    }

    /** The ranges of another attribute do not fit the new one */
    resetRanges(filterIndex: number): void {
        this.form.filters[filterIndex].ranges().value.set([emptyRange()]);
    }

    updateBounds(selection: HistogramSelection | null, filterIndex: number, rangeIndex: number): void {
        if (selection?.binStart?.length !== 2) {
            return;
        }

        const [min, max] = selection.binStart;
        this.form.filters[filterIndex].ranges[rangeIndex]().value.set({min: min.toString(), max: max.toString()});
    }

    isNumericalAttribute(attribute: string | null): boolean {
        return attribute !== null && (this.columnTypes()?.get(attribute)?.isNumeric ?? false);
    }

    /**
     * Uses the user input
     * creates a new layer with the filtered values
     */
    async add(): Promise<void> {
        const {layer, filters, name} = this.model();
        const metadata = this.layerMetadata.value();
        if (!layer || !metadata) {
            return;
        }

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
            const processingGraphId = await this.projectService.registerProcessingGraph(
                filters.reduceRight((workflow, filter) => this.filterWorkflow(filter, workflow), inputWorkflow),
            );
            await this.projectService.addLayer(
                new VectorLayer({
                    processingGraphId,
                    name,
                    isVisible: true,
                    isLegendVisible: false,
                    symbology: createVectorSymbology(metadata.dataType.getCode(), this.randomColorService.getRandomColorRgba()),
                }),
            );
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the layer'));
        }
    }

    private filterWorkflow(filter: FilterModel, inputWorkflow: ProcessingGraph): ProcessingGraph {
        const attribute = filter.attribute ?? '';
        const isNumeric = this.isNumericalAttribute(attribute);
        return {
            type: 'Vector',
            operator: {
                type: 'ColumnRangeFilter',
                params: {
                    column: attribute,
                    ranges: filter.ranges.map(({min, max}): StringOrNumberRange => (isNumeric ? [Number(min), Number(max)] : [min, max])),
                    keepNulls: false,
                },
                sources: {
                    vector: inputWorkflow.operator as VectorOperator,
                },
            },
        };
    }
}

function histogramWorkflow(inputWorkflow: ProcessingGraph, attribute: string): ProcessingGraph {
    return {
        type: 'Plot',
        operator: {
            type: 'Histogram',
            params: {
                columnName: attribute,
                bounds: 'data',
                buckets: {
                    type: 'squareRootChoiceRule',
                    maxNumberOfBuckets: MAX_NUMBER_OF_HISTOGRAM_BUCKETS,
                },
                interactive: true,
            },
            sources: {
                source: inputWorkflow.operator as VectorOperator,
            },
        },
    };
}
