import {AsyncPipe} from '@angular/common';
import {Component, ChangeDetectionStrategy, OnDestroy, inject} from '@angular/core';
import {toObservable} from '@angular/core/rxjs-interop';
import {FormArray, FormBuilder, FormControl, FormGroup, Validators, FormsModule, ReactiveFormsModule} from '@angular/forms';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatAccordion, MatExpansionPanel, MatExpansionPanelHeader, MatExpansionPanelTitle} from '@angular/material/expansion';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {combineLatest, from, Observable, of, ReplaySubject, Subscription} from 'rxjs';
import {filter, map, mergeMap} from 'rxjs/operators';
import {ProcessingGraph, StringOrNumberRange, VectorOperator} from '@geoengine/api-client';
import {
    Layer,
    PlotsService,
    RandomColorService,
    ResultTypes,
    VectorColumnDataType,
    VectorColumnDataTypes,
    VectorDataType,
    VectorDataTypes,
    VectorLayer,
    VectorLayerMetadata,
    VegaChartData,
    createVectorSymbology,
    extentToBboxDict,
    geoengineValidators,
    FxLayoutDirective,
    FxFlexDirective,
    FxLayoutAlignDirective,
    CommonModule,
    isDefined,
} from '@geoengine/common';
import {UUID} from '../../../backend/backend.model';
import {DialogSectionHeadingComponent} from '../../../dialogs/dialog-section-heading/dialog-section-heading.component';
import {MapService} from '../../../map/map.service';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {emptyOnError} from '../../../util/observables';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';
interface ColumnRangeFilterForm {
    layer: FormControl<Layer | null>;
    name: FormControl<string>;
    filters: FormArray<FormGroup<FilterForm>>;
}

interface FilterForm {
    attribute: FormControl<string>;
    ranges: FormArray<FormGroup<RangeForm>>;
    histogram: FormControl<ReplaySubject<VegaChartData> | null>;
}

type FilterValue = FormGroup<FilterForm>['value'];
type RangeValue = FormGroup<RangeForm>['value'];

interface RangeForm {
    min: FormControl<string>;
    max: FormControl<string>;
}

@Component({
    selector: 'geoengine-column-range-filter',
    templateUrl: './column-range-filter.component.html',
    styleUrls: ['./column-range-filter.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormsModule,
        ReactiveFormsModule,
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
        CommonModule,
        OperatorOutputNameComponent,
        AsyncPipe,
    ],
})
export class ColumnRangeFilterComponent implements OnDestroy {
    private readonly projectService = inject(ProjectService);
    private readonly time$ = toObservable(this.projectService.time).pipe(filter(isDefined));
    private readonly spatialReference$ = toObservable(this.projectService.spatialReference).pipe(filter(isDefined));
    private readonly formBuilder = inject(FormBuilder);
    private randomColorService = inject(RandomColorService);
    protected readonly plotsService = inject(PlotsService);
    protected readonly mapService = inject(MapService);

    readonly inputTypes = ResultTypes.VECTOR_TYPES;

    attributes$ = new ReplaySubject<Array<string>>(1);

    form: FormGroup<ColumnRangeFilterForm>;

    private subscriptions: Array<Subscription> = [];
    private columnTypes = new Map<string, VectorColumnDataType | undefined>();
    private currentLayerid = '';
    private dataType: VectorDataType = VectorDataTypes.MultiPoint;

    constructor() {
        const layerControl = this.formBuilder.control<Layer | null>(null, Validators.required);
        this.form = this.formBuilder.group({
            layer: layerControl,
            filters: this.formBuilder.array<FormGroup<FilterForm>>([]),
            name: this.formBuilder.nonNullable.control<string>('Filtered Layer', [Validators.required]),
        });
        this.addFilter();
        this.subscriptions.push(
            this.form.controls['layer'].valueChanges
                .pipe(
                    mergeMap((layer: Layer | null) => {
                        if (layer instanceof VectorLayer) {
                            // reset filters and ranges only when a new Layer is selected
                            if (this.currentLayerid !== layer.id) this.resetFiltersAndRanges();
                            this.currentLayerid = layer.id;
                            return emptyOnError(this.projectService.layerMetadata(layer)).pipe(
                                map((metadata: VectorLayerMetadata) => {
                                    this.dataType = metadata.dataType;

                                    const attribs = metadata.dataTypes
                                        .filter(
                                            (columnType: VectorColumnDataType) =>
                                                columnType === VectorColumnDataTypes.Float ||
                                                columnType === VectorColumnDataTypes.Int ||
                                                columnType === VectorColumnDataTypes.Text,
                                        )
                                        .keySeq()
                                        .toArray();
                                    attribs.forEach((a) => this.columnTypes.set(a, metadata.dataTypes.get(a)));
                                    return attribs;
                                }),
                            );
                        } else {
                            return of([]);
                        }
                    }),
                )
                .subscribe((attributes) => this.attributes$.next(attributes)),
        );
    }

    //control over filters
    get filters(): FormArray<FormGroup<FilterForm>> {
        return this.form.get('filters') as FormArray<FormGroup<FilterForm>>;
    }

    newFilter(): FormGroup<FilterForm> {
        return this.formBuilder.group({
            attribute: this.formBuilder.nonNullable.control<string>(''),
            ranges: this.formBuilder.array<FormGroup<RangeForm>>([]),
            histogram: this.formBuilder.control<ReplaySubject<VegaChartData> | null>(null),
        });
    }

    addFilter(): void {
        this.filters.push(this.newFilter());
        this.addRange(this.filters.length - 1, false);
    }

    removeFilter(i: number): void {
        this.filters.removeAt(i);
    }

    //control over the ranges
    ranges(filterIndex: number): FormArray<FormGroup<RangeForm>> {
        return this.filters.at(filterIndex).get('ranges') as FormArray<FormGroup<RangeForm>>;
    }

    // validators: [geoengineValidators.conditionalValidator(geoengineValidators.minAndMaxNumOrStr('min', 'max', {checkBothExist: true}), () => enableMinAndMaxValidator)]});
    newRange(min: string, max: string, enableMinAndMaxValidator: boolean): FormGroup<RangeForm> {
        return this.formBuilder.group(
            {
                min: this.formBuilder.nonNullable.control<string>(min, Validators.required),
                max: this.formBuilder.nonNullable.control<string>(max, Validators.required),
            },
            {
                validators: [
                    geoengineValidators.minAndMaxNumOrStr('min', 'max', {checkBothExist: true, checkIsNumber: enableMinAndMaxValidator}),
                ],
            },
        );
    }

    addRange(filterIndex: number, enableMinAndMaxValidator: boolean | undefined): void {
        let minAndMaxValidator = false;
        // when addRange is called from the template
        if (enableMinAndMaxValidator === undefined) {
            const att = this.filters.at(filterIndex).get('attribute')?.value;
            if (this.isNumericalAttribute(att)) {
                minAndMaxValidator = true;
            }
        } else {
            minAndMaxValidator = enableMinAndMaxValidator;
        }

        this.ranges(filterIndex).push(this.newRange('', '', minAndMaxValidator));
    }

    removeAllRanges(filterIndex: number): void {
        this.ranges(filterIndex).clear();
    }
    removeRange(filterIndex: number, rangeIndex: number): void {
        this.ranges(filterIndex).removeAt(rangeIndex);
    }

    updateRange(filterIndex: number, rangeIndex: number, min: number, max: number): void {
        this.ranges(filterIndex).at(rangeIndex).setValue({min: min.toString(), max: max.toString()});
    }

    resetFiltersAndRanges(): void {
        for (let index = 0; index < this.filters.controls.length; index++) {
            this.removeAllRanges(index);
        }
        this.filters.reset();
    }

    isNumericalAttribute(attribute: string | undefined): boolean {
        if (!attribute || attribute === '') {
            return false;
        } else {
            const isNum = this.columnTypes.has(attribute) ? this.columnTypes.get(attribute)?.isNumeric : false;
            if (!isNum || isNum === undefined) {
                return false;
            } else {
                return isNum;
            }
        }
    }

    ngOnDestroy(): void {
        this.subscriptions.forEach((subscription) => subscription.unsubscribe());
    }

    updateBounds(histogramSignal: {binStart: [number, number]} | null, filterIndex: number, rangeIndex: number): void {
        if (histogramSignal?.binStart?.length !== 2) {
            return;
        }

        const [min, max] = histogramSignal.binStart;
        this.updateRange(filterIndex, rangeIndex, min, max);
    }

    /**
     * Uses the user input
     * creates a new layer with the filtered values
     */
    add(): void {
        const name = this.form.get('name')?.value ?? 'Filtered Layer';
        const inputLayer = this.form.controls['layer'].value!;
        const filterValues = this.filters.value;

        from(this.projectService.getProcessingGraph(inputLayer.workflowId))
            .pipe(
                mergeMap((inputWorkflow: ProcessingGraph) =>
                    from(this.projectService.registerProcessingGraph(this.createWorkflow(filterValues, 0, inputWorkflow))),
                ),
                mergeMap((workflowId) => this.createLayer(workflowId, name)),
            )
            .subscribe();
    }

    changeAttributeValue($event: string, filterIndex: number): void {
        this.removeAllRanges(filterIndex);
        if (this.isNumericalAttribute($event)) {
            this.addRange(filterIndex, true);
            this.addHistogram(filterIndex, $event);
        } else {
            this.addRange(filterIndex, false);
            this.removeHistogram(filterIndex);
        }
    }

    createWorkflow(filterValues: Array<FilterValue>, index: number, inputWorkflow: ProcessingGraph): ProcessingGraph {
        if (index === filterValues.length) return inputWorkflow;
        const attribute = filterValues[index].attribute!;
        const nestedWorkflow = this.createWorkflow(filterValues, index + 1, inputWorkflow);
        return {
            type: 'Vector',
            operator: {
                type: 'ColumnRangeFilter',
                params: {
                    column: attribute,
                    ranges: this.extractRanges(filterValues[index].ranges, attribute),
                    keepNulls: false,
                },
                sources: {
                    vector: nestedWorkflow.operator as VectorOperator,
                },
            },
        };
    }

    extractRanges(formRanges: Array<RangeValue> | undefined, attribute: string): Array<StringOrNumberRange> {
        const filterRanges: Array<StringOrNumberRange> = [];
        (formRanges ?? []).forEach((range) => {
            const minMax: Array<string | number | undefined> = [];
            if (this.isAttributeText(attribute)) {
                minMax.push(range.min);
                minMax.push(range.max);
            } else {
                minMax.push(isNaN(Number(range.min)) ? range.min : Number(range.min));
                minMax.push(isNaN(Number(range.max)) ? range.max : Number(range.max));
            }
            filterRanges.push(minMax as StringOrNumberRange);
        });
        return filterRanges;
    }

    isAttributeText(attribute: string): boolean {
        return this.columnTypes.get(attribute)?.code === 'text';
    }

    async createLayer(workflowId: string, name: string): Promise<void> {
        await this.projectService.addLayer(
            new VectorLayer({
                processingGraphId: workflowId,
                name,
                isVisible: true,
                isLegendVisible: false,
                symbology: createVectorSymbology(this.dataType.getCode(), this.randomColorService.getRandomColorRgba()),
            }),
        );
    }

    addHistogram(filterIndex: number, attribute: string): void {
        const histogramWorkflow = new ReplaySubject<UUID>(1);
        const histogramSubject = new ReplaySubject<VegaChartData>(1);
        this.createHistogramWorkflowId(attribute).subscribe((histogramWorkflowId) => histogramWorkflow.next(histogramWorkflowId));
        this.createHistogramStream(histogramWorkflow).subscribe((histogramData) => histogramSubject.next(histogramData));
        this.filters.at(filterIndex).patchValue({
            histogram: histogramSubject,
        });
    }

    removeHistogram(filterIndex: number): void {
        this.filters.at(filterIndex).patchValue({
            histogram: null,
        });
    }

    private createHistogramStream(histogramWorkflowId: ReplaySubject<UUID>): Observable<VegaChartData> {
        return combineLatest([histogramWorkflowId, this.time$, this.mapService.getViewportSizeStream(), this.spatialReference$]).pipe(
            mergeMap(([workflowId, time, viewport, sref]) =>
                // the histogram only guides the range selection, so a fast approximation suffices
                this.plotsService.getPlot(
                    workflowId,
                    extentToBboxDict(viewport.extent),
                    time,
                    {x: viewport.resolution, y: viewport.resolution},
                    sref,
                ),
            ),
            map((plotData) => plotData.data as VegaChartData),
        );
    }

    private createHistogramWorkflowId(attribute: string): Observable<UUID> {
        const inputLayer = this.form.controls['layer'].value!;
        const attributeName = attribute;
        return from(this.projectService.getProcessingGraph(inputLayer.workflowId)).pipe(
            mergeMap((workflow: ProcessingGraph) =>
                this.projectService.registerProcessingGraph({
                    type: 'Plot',
                    operator: {
                        type: 'Histogram',
                        params: {
                            columnName: attributeName,
                            bounds: 'data',
                            buckets: {
                                type: 'squareRootChoiceRule',
                                maxNumberOfBuckets: 100,
                            },
                            interactive: true,
                        },
                        sources: {
                            source: workflow.operator as VectorOperator,
                        },
                    },
                }),
            ),
        );
    }
}
