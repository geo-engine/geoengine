import {AsyncPipe, KeyValuePipe} from '@angular/common';
import {AfterViewInit, ChangeDetectionStrategy, Component, inject, viewChild} from '@angular/core';
import {FormBuilder, FormControl, FormGroup, Validators, FormsModule, ReactiveFormsModule} from '@angular/forms';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import moment, {Moment} from 'moment';
import {BehaviorSubject, combineLatest, from, Observable, of} from 'rxjs';
import {map, mergeMap} from 'rxjs/operators';
import {ProcessingGraph, RasterDataType as ApiRasterDataType, Aggregation} from '@geoengine/api-client';
import {
    NotificationService,
    RasterDataType,
    RasterDataTypes,
    RasterLayer,
    RasterSymbology,
    ResultTypes,
    geoengineValidators,
    timeStepGranularityOptions,
    CommonModule,
    AsyncValueDefault,
    errorMessage,
} from '@geoengine/common';
import {TimeStepGranularityDict, UUID} from '../../../backend/backend.model';
import {SymbologyCreatorComponent} from '../../../layers/symbology/symbology-creator/symbology-creator.component';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {emptyOnError} from '../../../util/observables';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

interface TemporalRasterAggregationForm {
    name: FormControl<string>;
    layer: FormControl<RasterLayer | undefined>;
    granularity: FormControl<TimeStepGranularityDict>;
    windowSize: FormControl<number>;
    windowReferenceChecked: FormControl<boolean>;
    windowReference: FormControl<Moment>;
    aggregation: FormControl<Aggregation['type']>;
    percentile: FormControl<number>; // only for `percentileEstimate`
    ignoreNoData: FormControl<boolean>;
    dataType: FormControl<RasterDataType | undefined>;
}

@Component({
    selector: 'geoengine-temporal-raster-aggregation',
    templateUrl: './temporal-raster-aggregation.component.html',
    styleUrls: ['./temporal-raster-aggregation.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormsModule,
        ReactiveFormsModule,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        MatFormField,
        MatLabel,
        MatSelect,
        MatOption,
        MatInput,
        MatHint,
        MatCheckbox,
        CommonModule,
        OperatorOutputNameComponent,
        SymbologyCreatorComponent,
        MatButton,
        AsyncPipe,
        KeyValuePipe,
        AsyncValueDefault,
    ],
})
export class TemporalRasterAggregationComponent implements AfterViewInit {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);
    private readonly formBuilder = inject(FormBuilder);

    readonly inputTypes = [ResultTypes.RASTER];
    readonly rasterDataTypes = RasterDataTypes.ALL_DATATYPES;

    readonly timeGranularityOptions: Array<TimeStepGranularityDict> = timeStepGranularityOptions;
    readonly defaultTimeGranularity: TimeStepGranularityDict = 'months';
    readonly aggregations: Record<Aggregation['type'], string> = {
        count: 'Count',
        first: 'First',
        last: 'Last',
        max: 'Maximum',
        percentileEstimate: 'Percentile (estimate)',
        mean: 'Mean',
        min: 'Minimum',
        sum: 'Sum',
    };
    readonly defaultAggregation: Aggregation['type'] = 'mean';

    readonly inputDataTypeDisplay$: Observable<string>;

    readonly loading$ = new BehaviorSubject<boolean>(false);

    readonly symbologyCreator = viewChild.required(SymbologyCreatorComponent);

    form: FormGroup<TemporalRasterAggregationForm>;
    disallowSubmit: Observable<boolean>;

    constructor() {
        this.form = this.formBuilder.nonNullable.group({
            name: ['', [Validators.required, geoengineValidators.notOnlyWhitespace]],
            layer: new FormControl<RasterLayer | undefined>(undefined, {nonNullable: true, validators: [Validators.required]}),
            granularity: [this.defaultTimeGranularity, [Validators.required]],
            windowSize: [1, [Validators.required, Validators.min(1)]],
            windowReferenceChecked: [false, [Validators.required]],
            windowReference: [moment.utc(0), [Validators.required]],
            aggregation: [this.defaultAggregation, [Validators.required]],
            percentile: [0.5, [Validators.required, geoengineValidators.inRange(0, 1, false, false)]],
            ignoreNoData: [false, [Validators.required]],
            dataType: new FormControl<RasterDataType | undefined>(undefined, {nonNullable: true}),
        });
        this.disallowSubmit = this.form.statusChanges.pipe(map((status) => status !== 'VALID'));

        this.inputDataTypeDisplay$ = this.form.controls['layer'].valueChanges.pipe(
            mergeMap((layer) => {
                if (!layer) {
                    return of(undefined);
                }

                return emptyOnError(this.projectService.layerMetadata(layer));
            }),
            map((metadata) => {
                if (!metadata) {
                    return '';
                }

                // eslint-disable-next-line @typescript-eslint/restrict-template-expressions
                return `(${metadata.dataType})`;
            }),
        );
    }

    ngAfterViewInit(): void {
        setTimeout(() => {
            this.form.updateValueAndValidity();
            this.form.controls['layer'].updateValueAndValidity();
        });
    }

    add(): void {
        if (this.loading$.value) {
            return; // don't add while loading
        }

        const inputLayer: RasterLayer | undefined = this.form.controls['layer'].value;

        if (!inputLayer) {
            return;
        }

        const outputName: string = this.form.controls['name'].value;

        const aggregation: Aggregation['type'] = this.form.controls['aggregation'].value;
        const granularity: TimeStepGranularityDict = this.form.controls['granularity'].value;
        const step: number = this.form.controls['windowSize'].value;
        const dataType: RasterDataType | undefined = this.form.controls['dataType'].value;

        let stepReference: undefined | Moment;
        if (this.form.controls['windowReferenceChecked'].value) {
            stepReference = this.form.get('windowReference')?.value;
        }

        const ignoreNoData: boolean = this.form.controls['ignoreNoData'].value;
        const percentile: number | undefined = aggregation === 'percentileEstimate' ? this.form.controls['percentile'].value : undefined;
        const aggregationParams: Aggregation =
            aggregation === 'percentileEstimate'
                ? {type: 'percentileEstimate' as const, ignoreNoData, percentile: percentile ?? 0.5}
                : {type: aggregation, ignoreNoData};

        this.loading$.next(true);

        void from(this.projectService.getProcessingGraph(inputLayer.workflowId))
            .pipe(
                mergeMap((inputWorkflow: ProcessingGraph) => {
                    if (inputWorkflow.type !== 'Raster') {
                        throw new Error('Expected a raster processing graph for temporal raster aggregation.');
                    }

                    return from(
                        this.projectService.registerProcessingGraph({
                            type: 'Raster',
                            operator: {
                                type: 'TemporalRasterAggregation',
                                params: {
                                    aggregation: aggregationParams,
                                    window: {
                                        granularity: granularity,
                                        step,
                                    },
                                    windowReference: stepReference?.valueOf(),
                                    outputType: dataType ? (dataType.getCode() as unknown as ApiRasterDataType) : undefined,
                                },
                                sources: {
                                    raster: inputWorkflow.operator,
                                },
                            },
                        }),
                    );
                }),
                mergeMap((workflowId: UUID) => {
                    const symbology$: Observable<RasterSymbology> = this.symbologyCreator().symbologyForRasterLayer(workflowId, inputLayer);
                    return combineLatest([of(workflowId), symbology$]);
                }),
                mergeMap(([workflowId, symbology]: [UUID, RasterSymbology]) =>
                    this.projectService.addLayer(
                        new RasterLayer({
                            processingGraphId: workflowId,
                            name: outputName,
                            symbology,
                            isLegendVisible: false,
                            isVisible: true,
                        }),
                    ),
                ),
            )
            .subscribe({
                next: () => {
                    this.loading$.next(false);
                },
                error: (error) => {
                    this.notificationService.error(errorMessage(error));
                    this.loading$.next(false);
                },
            });
    }
}
