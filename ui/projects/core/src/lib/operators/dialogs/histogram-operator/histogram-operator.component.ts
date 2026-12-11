import {AsyncPipe} from '@angular/common';
import {AfterViewInit, ChangeDetectionStrategy, Component, OnDestroy, inject} from '@angular/core';
import {UntypedFormBuilder, UntypedFormGroup, Validators, FormsModule, ReactiveFormsModule} from '@angular/forms';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {from, Observable, of, ReplaySubject, Subscription} from 'rxjs';
import {map, mergeMap, tap} from 'rxjs/operators';
import {Histogram, HistogramParameters, ProcessingGraph, RasterOperator, VectorOperator} from '@geoengine/api-client';
import {
    Layer,
    NotificationService,
    Plot,
    RasterLayer,
    RasterLayerMetadata,
    ResultTypes,
    VectorColumnDataTypes,
    VectorLayer,
    VectorLayerMetadata,
    geoengineValidators,
    FxLayoutDirective,
    FxFlexDirective,
    errorMessage,
} from '@geoengine/common';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {emptyOnError} from '../../../util/observables';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

/**
 * Checks whether the layer is a vector layer (points, lines, polygons).
 */
const isVectorLayer = (layer: Layer): boolean => {
    if (!layer) {
        return false;
    }
    return layer.layerType === 'vector';
};

/**
 * This dialog allows creating a histogram plot of a layer's values.
 */
@Component({
    selector: 'geoengine-histogram-operator',
    templateUrl: './histogram-operator.component.html',
    styleUrls: ['./histogram-operator.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormsModule,
        FxLayoutDirective,
        ReactiveFormsModule,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        MatFormField,
        MatSelect,
        MatOption,
        FxFlexDirective,
        MatInput,
        MatHint,
        MatCheckbox,
        OperatorOutputNameComponent,
        MatButton,
        AsyncPipe,
    ],
})
export class HistogramOperatorComponent implements AfterViewInit, OnDestroy {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);
    private readonly formBuilder = inject(UntypedFormBuilder);

    minNumberOfBuckets = 1;
    maxNumberOfBuckets = 100;

    inputTypes = ResultTypes.INPUT_TYPES;

    form: UntypedFormGroup;

    attributes$ = new ReplaySubject<Array<string>>(1);

    isVectorLayer$: Observable<boolean>;

    private subscriptions: Array<Subscription> = [];

    /**
     * DI for services
     */
    constructor() {
        const layerControl = this.formBuilder.control(undefined, Validators.required);
        const rangeTypeControl = this.formBuilder.control('data', Validators.required);
        this.form = this.formBuilder.group({
            name: ['Filtered Values', [Validators.required, geoengineValidators.notOnlyWhitespace]],
            layer: layerControl,
            attribute: [undefined, Validators.required],
            rangeType: rangeTypeControl,
            range: this.formBuilder.group(
                {
                    min: [undefined],
                    max: [undefined],
                },
                {
                    validator: geoengineValidators.conditionalValidator(
                        geoengineValidators.minAndMax('min', 'max', {checkBothExist: true}),
                        () => rangeTypeControl.value === 'custom',
                    ),
                },
            ),
            autoBuckets: [true, Validators.required],
            numberOfBuckets: [20, [Validators.required, Validators.min(this.minNumberOfBuckets), Validators.max(this.maxNumberOfBuckets)]],
        });

        this.subscriptions.push(
            this.form.controls['layer'].valueChanges
                .pipe(
                    tap(() => this.form.controls['attribute'].setValue(undefined)),
                    mergeMap((layer: Layer) => {
                        if (layer instanceof VectorLayer) {
                            return emptyOnError(this.projectService.layerMetadata(layer)).pipe(
                                map((metadata: VectorLayerMetadata) =>
                                    metadata.dataTypes
                                        .filter(
                                            (columnType) =>
                                                columnType === VectorColumnDataTypes.Float || columnType === VectorColumnDataTypes.Int,
                                        )
                                        .keySeq()
                                        .toArray(),
                                ),
                            );
                        } else if (layer instanceof RasterLayer) {
                            return emptyOnError(this.projectService.layerMetadata(layer)).pipe(
                                map((metadata: RasterLayerMetadata) => metadata.bands.map((band) => band.name)),
                            );
                        } else {
                            return of([]);
                        }
                    }),
                )
                .subscribe((attributes) => this.attributes$.next(attributes)),
        );

        this.subscriptions.push(
            this.form.controls['rangeType'].valueChanges.subscribe(() => this.form.controls['range'].updateValueAndValidity()),
        );

        this.isVectorLayer$ = this.form.controls['layer'].valueChanges.pipe(map((layer) => isVectorLayer(layer as Layer)));
    }

    ngAfterViewInit(): void {
        setTimeout(() => {
            this.form.updateValueAndValidity();
            this.form.controls['layer'].updateValueAndValidity();
        });
    }

    ngOnDestroy(): void {
        this.subscriptions.forEach((subscription) => subscription.unsubscribe());
    }

    /**
     * Uses the user input to create a histogram plot.
     * The plot is added to the plot view.
     */
    add(): void {
        const inputLayer = this.form.controls['layer'].value as Layer;

        const attributeName = this.form.controls['attribute'].value as string;

        const rangeType: 'data' | 'custom' = this.form.controls['rangeType'].value as 'data' | 'custom';

        let range: 'data' | {min: number; max: number} = rangeType === 'custom' ? {min: 0, max: 0} : 'data';
        if (rangeType === 'custom') {
            range = this.form.controls['range'].value as {min: number; max: number};
        }

        let buckets:
            | {
                  type: 'number';
                  value: number;
              }
            | {
                  type: 'squareRootChoiceRule';
                  maxNumberOfBuckets: number;
              };
        if (!this.form.controls['autoBuckets'].value) {
            buckets = {
                type: 'number',
                value: this.form.controls['numberOfBuckets'].value as number,
            };
        } else {
            const MAX_NUMBER_OF_AUTO_BUCKETS = 100;
            buckets = {
                type: 'squareRootChoiceRule',
                maxNumberOfBuckets: MAX_NUMBER_OF_AUTO_BUCKETS,
            };
        }

        const outputName = this.form.controls['name'].value as string;

        from(this.projectService.getProcessingGraph(inputLayer.workflowId))
            .pipe(
                mergeMap((inputWorkflow: ProcessingGraph) => {
                    if (inputWorkflow.type !== 'Raster' && inputWorkflow.type !== 'Vector') {
                        throw new Error(`Invalid processing graph type ${inputWorkflow.type}.`);
                    }

                    const sourceOperator: RasterOperator | VectorOperator = inputWorkflow.operator;

                    return this.projectService.registerProcessingGraph({
                        type: 'Plot',
                        operator: {
                            type: 'Histogram',
                            params: {
                                columnName: attributeName,
                                buckets,
                                bounds: range,
                            } satisfies HistogramParameters,
                            sources: {
                                source: sourceOperator,
                            },
                        } as Histogram,
                    });
                }),
                mergeMap((workflowId) =>
                    this.projectService.addPlot(
                        new Plot({
                            workflowId,
                            name: outputName,
                        }),
                    ),
                ),
            )
            .subscribe(
                () => {
                    // success
                },
                (error) => this.notificationService.error(errorMessage(error)),
            );
    }
}
